import { Cause, Context, Effect, Exit, Fiber, Function as Fn, Option, Scope, Stream } from "effect";
import { ZipLimitError, ZipParseError } from "./Diagnostic.js";
import * as Limits from "./Limits.js";

export const DEFAULT_CHUNK_SIZE = 16 * 1024;

const isStream = Stream.isStream;

const concatBytes = (chunks: ReadonlyArray<Uint8Array>, totalBytes?: number): Uint8Array => {
  let total = totalBytes ?? 0;
  if (totalBytes === undefined) {
    for (const chunk of chunks) {
      total += chunk.byteLength;
    }
  }
  const output = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return output;
};

const toReadableStreamWithContext = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  context: Context.Context<R>,
): ReadableStream<Uint8Array<ArrayBuffer>> => {
  const runPromise = Effect.runPromiseWith(context);
  const runFork = Effect.runForkWith(context);
  let scope: Scope.Closeable | undefined = undefined;
  let pullEffect: Effect.Effect<ReadonlyArray<Uint8Array>, E | Cause.Done> | undefined = undefined;
  let activeFiber: Fiber.Fiber<ReadonlyArray<Uint8Array>, E | Cause.Done> | undefined = undefined;
  let buffered: Array<Uint8Array<ArrayBuffer>> = [];
  let bufferedIndex = 0;
  let closed = false;

  const cleanup = async (): Promise<void> => {
    closed = true;
    const fiber = activeFiber;
    activeFiber = undefined;
    const currentScope = scope;
    scope = undefined;
    pullEffect = undefined;
    buffered = [];
    bufferedIndex = 0;

    if (fiber !== undefined) {
      await runPromise(Effect.asVoid(Fiber.interrupt(fiber)));
    }
    if (currentScope !== undefined) {
      await runPromise(Scope.close(currentScope, Exit.void));
    }
  };

  const toOwnedChunk = (chunk: Uint8Array): Uint8Array<ArrayBuffer> => {
    const out = new Uint8Array(chunk.byteLength);
    out.set(chunk);
    return out;
  };

  const nextBuffered = (): Uint8Array<ArrayBuffer> | undefined => {
    while (bufferedIndex < buffered.length) {
      const next = buffered[bufferedIndex]!;
      bufferedIndex += 1;
      if (bufferedIndex >= buffered.length) {
        buffered = [];
        bufferedIndex = 0;
      }
      if (next.byteLength > 0) {
        return next;
      }
    }
    return undefined;
  };

  return new ReadableStream<Uint8Array<ArrayBuffer>>(
    {
      async pull(controller) {
        if (closed) {
          return;
        }

        const cached = nextBuffered();
        if (cached !== undefined) {
          controller.enqueue(cached);
          return;
        }

        try {
          if (scope === undefined || pullEffect === undefined) {
            const createdScope = await runPromise(Scope.make());
            if (closed) {
              await runPromise(Scope.close(createdScope, Exit.void));
              return;
            }
            scope = createdScope;
            pullEffect = await runPromise(Stream.toPull(stream).pipe(Scope.provide(createdScope)));
            if (closed) {
              await cleanup();
              return;
            }
          }

          for (;;) {
            if (closed || pullEffect === undefined) {
              return;
            }

            const fiber = runFork(pullEffect);
            activeFiber = fiber;
            const exit = await runPromise(Fiber.await(fiber));
            if (activeFiber === fiber) {
              activeFiber = undefined;
            }

            if (closed) {
              return;
            }

            if (Exit.isSuccess(exit)) {
              for (const item of exit.value) {
                if (item.byteLength > 0) {
                  buffered.push(toOwnedChunk(item));
                }
              }
              const next = nextBuffered();
              if (next !== undefined) {
                controller.enqueue(next);
                return;
              }
              continue;
            }

            const failure = Cause.findErrorOption(exit.cause);
            await cleanup();
            if (Option.isSome(failure)) {
              if (Cause.isDone(failure.value)) {
                controller.close();
                return;
              }
              controller.error(failure.value);
              return;
            }
            if (Cause.hasInterruptsOnly(exit.cause)) {
              return;
            }
            controller.error(Cause.squash(exit.cause));
            return;
          }
        } catch (err) {
          await cleanup();
          controller.error(err);
        }
      },
      async cancel() {
        await cleanup();
      },
    },
    { highWaterMark: 0 },
  );
};

export const toReadableStream = <E>(
  stream: Stream.Stream<Uint8Array, E>,
): ReadableStream<Uint8Array<ArrayBuffer>> => toReadableStreamWithContext(stream, Context.empty());

export const toReadableStreamEffect = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
): Effect.Effect<ReadableStream<Uint8Array<ArrayBuffer>>, never, R> =>
  Effect.map(Effect.context<R>(), (context) => toReadableStreamWithContext(stream, context));

export const fromReadableStream = (
  readable: ReadableStream<Uint8Array>,
): Stream.Stream<Uint8Array, ZipParseError> =>
  Stream.unwrap(
    Effect.acquireRelease(
      Effect.try({
        try: () => readable.getReader(),
        catch: (cause) =>
          new ZipParseError({
            message: `Failed to acquire ReadableStream reader: ${cause instanceof Error ? cause.message : String(cause)}`,
            cause,
          }),
      }),
      (reader) =>
        Effect.promise(async () => {
          try {
            await reader.cancel();
          } catch {
            // Stream may already be closed or errored.
          } finally {
            try {
              reader.releaseLock();
            } catch {
              // Lock may already be released.
            }
          }
        }),
    ).pipe(
      Effect.map((reader) =>
        Stream.fromEffectRepeat(
          Effect.tryPromise({
            try: () => reader.read(),
            catch: (cause) =>
              new ZipParseError({
                message: `Failed to read from ReadableStream: ${cause instanceof Error ? cause.message : String(cause)}`,
                cause,
              }),
          }).pipe(
            Effect.flatMap((result) =>
              result.done
                ? Effect.fail(Cause.Done())
                : Effect.succeed(
                    result.value instanceof Uint8Array
                      ? new Uint8Array(
                          result.value.buffer,
                          result.value.byteOffset,
                          result.value.byteLength,
                        )
                      : new Uint8Array(result.value),
                  ),
            ),
          ),
        ),
      ),
    ),
  );

const collectBytesImpl = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  maxBytes?: number,
): Effect.Effect<Uint8Array, E | ZipLimitError, R> =>
  Effect.suspend(() => {
    const chunks: Array<Uint8Array> = [];
    let totalBytes = 0;

    return Stream.runForEach(stream, (chunk) => {
      totalBytes += chunk.byteLength;
      if (maxBytes !== undefined && totalBytes > maxBytes) {
        return Limits.checkMaxBytes(totalBytes, maxBytes);
      }
      if (chunk.byteLength > 0) {
        chunks.push(chunk);
      }
      return Effect.void;
    }).pipe(Effect.map(() => concatBytes(chunks, totalBytes)));
  });

export const collectBytes: {
  (
    maxBytes?: number,
  ): <E, R>(
    self: Stream.Stream<Uint8Array, E, R>,
  ) => Effect.Effect<Uint8Array, E | ZipLimitError, R>;
  <E, R>(
    self: Stream.Stream<Uint8Array, E, R>,
    maxBytes?: number,
  ): Effect.Effect<Uint8Array, E | ZipLimitError, R>;
} = Fn.dual((args) => isStream(args[0]), collectBytesImpl);
