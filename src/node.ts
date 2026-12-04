import * as fs from "node:fs/promises";
import * as nodePath from "node:path";
import { Readable } from "node:stream";
import { Cause, Data, Effect, Exit, Fiber, FileSystem, Option, Path, Scope, Stream } from "effect";
import {
  ZipCompressionError,
  ZipLimitError,
  ZipParseError,
  ZipPathError,
  ZipUnsupportedError,
} from "./Diagnostic.js";
import * as Limits from "./Limits.js";
import * as Reader from "./Reader.js";
import * as Writer from "./Writer.js";

const textEncoder = new TextEncoder();

export class ZipNodeFsError extends Data.TaggedError("ZipNodeFsError")<{
  readonly operation: "read" | "write" | "mkdir" | "readdir" | "stat";
  readonly path: string;
  readonly message: string;
  readonly cause?: unknown;
}> {}

export const readZipFile = (filePath: string): Effect.Effect<Uint8Array, ZipNodeFsError> =>
  Effect.serviceOption(FileSystem.FileSystem).pipe(
    Effect.flatMap(
      Option.match({
        onSome: (fsService) =>
          fsService.readFile(filePath).pipe(
            Effect.mapError(
              (cause) =>
                new ZipNodeFsError({
                  operation: "read",
                  path: filePath,
                  message: `Failed to read ZIP file at "${filePath}"`,
                  cause,
                }),
            ),
          ),
        onNone: () =>
          Effect.tryPromise({
            try: async () => {
              const buffer = await fs.readFile(filePath);
              return new Uint8Array(buffer.buffer, buffer.byteOffset, buffer.byteLength);
            },
            catch: (cause) =>
              new ZipNodeFsError({
                operation: "read",
                path: filePath,
                message: `Failed to read ZIP file at "${filePath}"`,
                cause,
              }),
          }),
      }),
    ),
  );

export const writeZipFile = (
  filePath: string,
  bytes: Uint8Array,
): Effect.Effect<void, ZipNodeFsError> =>
  Effect.serviceOption(FileSystem.FileSystem).pipe(
    Effect.flatMap(
      Option.match({
        onSome: (fsService) =>
          fsService.writeFile(filePath, bytes).pipe(
            Effect.mapError(
              (cause) =>
                new ZipNodeFsError({
                  operation: "write",
                  path: filePath,
                  message: `Failed to write ZIP file at "${filePath}"`,
                  cause,
                }),
            ),
          ),
        onNone: () =>
          Effect.tryPromise({
            try: () => fs.writeFile(filePath, bytes),
            catch: (cause) =>
              new ZipNodeFsError({
                operation: "write",
                path: filePath,
                message: `Failed to write ZIP file at "${filePath}"`,
                cause,
              }),
          }),
      }),
    ),
  );

interface PathOps {
  readonly resolve: (...paths: ReadonlyArray<string>) => string;
  readonly dirname: (path: string) => string;
  readonly join: (...paths: ReadonlyArray<string>) => string;
  readonly relative: (from: string, to: string) => string;
  readonly sep: string;
}

const getPathOps: Effect.Effect<PathOps> = Effect.serviceOption(Path.Path).pipe(
  Effect.map(
    Option.match({
      onSome: (pathService): PathOps => ({
        resolve: (...paths) => pathService.resolve(...paths),
        dirname: (p) => pathService.dirname(p),
        join: (...paths) => pathService.join(...paths),
        relative: (from, to) => pathService.relative(from, to),
        sep: pathService.sep,
      }),
      onNone: (): PathOps => ({
        resolve: (...paths) => nodePath.resolve(...paths),
        dirname: (p) => nodePath.dirname(p),
        join: (...paths) => nodePath.join(...paths),
        relative: (from, to) => nodePath.relative(from, to),
        sep: nodePath.sep,
      }),
    }),
  ),
);

const makeDirRecursive = (dirPath: string, message: string): Effect.Effect<void, ZipNodeFsError> =>
  Effect.serviceOption(FileSystem.FileSystem).pipe(
    Effect.flatMap(
      Option.match({
        onSome: (fsService) =>
          fsService.makeDirectory(dirPath, { recursive: true }).pipe(
            Effect.mapError(
              (cause) =>
                new ZipNodeFsError({
                  operation: "mkdir",
                  path: dirPath,
                  message,
                  cause,
                }),
            ),
          ),
        onNone: () =>
          Effect.tryPromise({
            try: () => fs.mkdir(dirPath, { recursive: true }).then(() => undefined),
            catch: (cause) =>
              new ZipNodeFsError({
                operation: "mkdir",
                path: dirPath,
                message,
                cause,
              }),
          }),
      }),
    ),
  );

interface DirEntryInfo {
  readonly name: string;
  readonly kind: "file" | "directory" | "other";
}

const readDirEntries = (
  dirPath: string,
  pathOps: PathOps,
): Effect.Effect<ReadonlyArray<DirEntryInfo>, ZipNodeFsError> =>
  Effect.serviceOption(FileSystem.FileSystem).pipe(
    Effect.flatMap(
      Option.match({
        onSome: (fsService) =>
          Effect.gen(function* () {
            const names = yield* fsService.readDirectory(dirPath).pipe(
              Effect.mapError(
                (cause) =>
                  new ZipNodeFsError({
                    operation: "readdir",
                    path: dirPath,
                    message: `Failed to read directory "${dirPath}"`,
                    cause,
                  }),
              ),
            );
            const entries: Array<DirEntryInfo> = [];
            for (const name of names) {
              const fullPath = pathOps.join(dirPath, name);
              const info = yield* fsService.lstat(fullPath).pipe(
                Effect.mapError(
                  (cause) =>
                    new ZipNodeFsError({
                      operation: "stat",
                      path: fullPath,
                      message: `Failed to stat "${fullPath}"`,
                      cause,
                    }),
                ),
              );
              entries.push({
                name,
                kind:
                  info.type === "Directory" ? "directory" : info.type === "File" ? "file" : "other",
              });
            }
            return entries;
          }),
        onNone: () =>
          Effect.tryPromise({
            try: async () => {
              const dirents = await fs.readdir(dirPath, { withFileTypes: true });
              return dirents.map((d): DirEntryInfo => ({
                name: d.name,
                kind: d.isDirectory() ? "directory" : d.isFile() ? "file" : "other",
              }));
            },
            catch: (cause) =>
              new ZipNodeFsError({
                operation: "readdir",
                path: dirPath,
                message: `Failed to read directory "${dirPath}"`,
                cause,
              }),
          }),
      }),
    ),
  );

interface StatSummary {
  readonly mtime: Date;
  readonly mode: number;
}

const statPath = (
  targetPath: string,
  message: string,
): Effect.Effect<StatSummary, ZipNodeFsError> =>
  Effect.serviceOption(FileSystem.FileSystem).pipe(
    Effect.flatMap(
      Option.match({
        onSome: (fsService) =>
          fsService.stat(targetPath).pipe(
            Effect.map((info): StatSummary => ({
              mtime: Option.getOrElse(info.mtime, () => new Date(0)),
              mode: info.mode,
            })),
            Effect.mapError(
              (cause) =>
                new ZipNodeFsError({
                  operation: "stat",
                  path: targetPath,
                  message,
                  cause,
                }),
            ),
          ),
        onNone: () =>
          Effect.tryPromise({
            try: async (): Promise<StatSummary> => {
              const s = await fs.stat(targetPath);
              return { mtime: s.mtime, mode: s.mode };
            },
            catch: (cause) =>
              new ZipNodeFsError({
                operation: "stat",
                path: targetPath,
                message,
                cause,
              }),
          }),
      }),
    ),
  );

const isZipArchive = (value: unknown): value is Reader.ZipArchive =>
  typeof value === "object" &&
  value !== null &&
  "entries" in value &&
  "readEntry" in value &&
  "extractAll" in value;

const ensureConfinedPath = (
  resolvedRoot: string,
  entryName: string,
  limits: Limits.ZipLimits,
  pathOps: PathOps,
): Effect.Effect<string, ZipPathError> =>
  Effect.gen(function* () {
    const strictLimits: Limits.ZipLimits = {
      ...limits,
      allowAbsolutePaths: false,
      allowParentTraversal: false,
    };
    const clean = yield* Limits.sanitizeZipPath(entryName, strictLimits);
    const relative = clean.replace(/\/+$/, "");
    const resolvedTarget = pathOps.resolve(resolvedRoot, relative);
    const rootPrefix = resolvedRoot.endsWith(pathOps.sep)
      ? resolvedRoot
      : `${resolvedRoot}${pathOps.sep}`;

    if (resolvedTarget !== resolvedRoot && !resolvedTarget.startsWith(rootPrefix)) {
      return yield* Effect.fail(
        new ZipPathError({
          message: `ZIP entry "${entryName}" escapes target directory "${resolvedRoot}"`,
          path: entryName,
          reason: "path-escape",
        }),
      );
    }

    return resolvedTarget;
  });

export interface ExtractZipToDirOptions {
  readonly limits?: Partial<Limits.ZipLimits> | undefined;
}

export const extractZipToDir = (
  input: Uint8Array | ArrayBuffer | Reader.ZipArchive,
  targetDir: string,
  options?: ExtractZipToDirOptions,
): Effect.Effect<
  ReadonlyArray<string>,
  | ZipParseError
  | ZipCompressionError
  | ZipLimitError
  | ZipPathError
  | ZipUnsupportedError
  | ZipNodeFsError
> =>
  Effect.gen(function* () {
    const pathOps = yield* getPathOps;
    const limits = yield* Limits.getLimits(options?.limits);
    const archive = isZipArchive(input)
      ? input
      : yield* Reader.openZip(input, {
          limits: {
            ...limits,
            allowAbsolutePaths: false,
            allowParentTraversal: false,
          },
        });

    const resolvedRoot = pathOps.resolve(targetDir);
    yield* makeDirRecursive(
      resolvedRoot,
      `Failed to create extraction directory "${resolvedRoot}"`,
    );

    const extracted: Array<string> = [];
    const fileData = yield* archive.extractAll();

    for (const entry of archive.entries) {
      const destPath = yield* ensureConfinedPath(resolvedRoot, entry.rawName, limits, pathOps);
      if (entry.isDirectory) {
        yield* makeDirRecursive(destPath, `Failed to create directory "${destPath}"`);
        extracted.push(entry.name);
        continue;
      }

      const parentDir = pathOps.dirname(destPath);
      yield* makeDirRecursive(parentDir, `Failed to create parent directory "${parentDir}"`);

      const bytes = fileData.get(entry.name) ?? new Uint8Array(0);
      yield* writeZipFile(destPath, bytes);
      extracted.push(entry.name);
    }

    return extracted;
  });

export interface ZipDirOptions extends Writer.CreateZipOptions {
  readonly includeEmptyDirs?: boolean | undefined;
}

const collectDirEntries = (
  rootDir: string,
  currentDir: string,
  includeEmptyDirs: boolean,
  out: Array<Writer.ZipEntryInput>,
  pathOps: PathOps,
): Effect.Effect<void, ZipNodeFsError> =>
  Effect.gen(function* () {
    const dirEntries = yield* readDirEntries(currentDir, pathOps);
    const sorted = [...dirEntries].sort((a, b) => a.name.localeCompare(b.name));

    for (const dirent of sorted) {
      const fullPath = pathOps.join(currentDir, dirent.name);
      const relPath = pathOps.relative(rootDir, fullPath).split(pathOps.sep).join("/");

      if (dirent.kind === "directory") {
        const beforeCount = out.length;
        yield* collectDirEntries(rootDir, fullPath, includeEmptyDirs, out, pathOps);
        if (includeEmptyDirs && out.length === beforeCount) {
          const stat = yield* statPath(fullPath, `Failed to stat directory "${fullPath}"`);
          out.push({
            name: `${relPath}/`,
            isDirectory: true,
            lastModified: stat.mtime,
            unixMode: stat.mode,
          });
        }
      } else if (dirent.kind === "file") {
        const [stat, data] = yield* Effect.all([
          statPath(fullPath, `Failed to stat file "${fullPath}"`),
          readZipFile(fullPath),
        ]);
        out.push({
          name: relPath,
          data,
          lastModified: stat.mtime,
          unixMode: stat.mode,
        });
      }
    }
  });

export const zipDir = (
  sourceDir: string,
  options?: ZipDirOptions,
): Effect.Effect<Uint8Array, ZipCompressionError | ZipLimitError | ZipPathError | ZipNodeFsError> =>
  Effect.gen(function* () {
    const pathOps = yield* getPathOps;
    const resolvedRoot = pathOps.resolve(sourceDir);
    const entries: Array<Writer.ZipEntryInput> = [];
    yield* collectDirEntries(
      resolvedRoot,
      resolvedRoot,
      options?.includeEmptyDirs ?? true,
      entries,
      pathOps,
    );
    return yield* Writer.createZip(entries, options);
  });

export interface NodeReadableOptions {
  readonly highWaterMark?: number | undefined;
}

export const toNodeReadable = <E>(
  stream: Stream.Stream<Uint8Array, E>,
  options?: NodeReadableOptions,
): Readable => {
  let scope: Scope.Closeable | undefined = undefined;
  let pullEffect: Effect.Effect<ReadonlyArray<Uint8Array>, E | Cause.Done> | undefined = undefined;
  let activeFiber: Fiber.Fiber<ReadonlyArray<Uint8Array>, E | Cause.Done> | undefined = undefined;
  let buffered: Array<Uint8Array> = [];
  let bufferedIndex = 0;
  let pulling = false;
  let closed = false;
  let cleanupPromise: Promise<void> | undefined = undefined;

  const cleanup = (): Promise<void> => {
    if (cleanupPromise !== undefined) {
      return cleanupPromise;
    }
    closed = true;
    const fiber = activeFiber;
    activeFiber = undefined;
    const currentScope = scope;
    scope = undefined;
    pullEffect = undefined;
    buffered = [];
    bufferedIndex = 0;

    cleanupPromise = (async () => {
      if (fiber !== undefined) {
        await Effect.runPromise(Effect.asVoid(Fiber.interrupt(fiber)));
      }
      if (currentScope !== undefined) {
        await Effect.runPromise(Scope.close(currentScope, Exit.void));
      }
    })();

    return cleanupPromise;
  };

  const nextBuffered = (): Uint8Array | undefined => {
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

  const readable = new Readable({
    ...(options?.highWaterMark !== undefined ? { highWaterMark: options.highWaterMark } : {}),
    read() {
      if (closed || pulling) {
        return;
      }

      const cached = nextBuffered();
      if (cached !== undefined) {
        readable.push(cached);
        return;
      }

      pulling = true;
      void (async () => {
        try {
          if (scope === undefined || pullEffect === undefined) {
            const createdScope = await Effect.runPromise(Scope.make());
            if (closed) {
              await Effect.runPromise(Scope.close(createdScope, Exit.void));
              return;
            }
            scope = createdScope;
            pullEffect = await Effect.runPromise(
              Stream.toPull(stream).pipe(Scope.provide(createdScope)),
            );
            if (closed) {
              await cleanup();
              return;
            }
          }

          for (;;) {
            if (closed || pullEffect === undefined) {
              return;
            }

            const fiber = Effect.runFork(pullEffect);
            activeFiber = fiber;
            const exit = await Effect.runPromise(Fiber.await(fiber));
            if (activeFiber === fiber) {
              activeFiber = undefined;
            }

            if (closed) {
              return;
            }

            if (Exit.isSuccess(exit)) {
              for (const item of exit.value) {
                if (item.byteLength > 0) {
                  buffered.push(item);
                }
              }
              const next = nextBuffered();
              if (next !== undefined) {
                pulling = false;
                readable.push(next);
                return;
              }
              continue;
            }

            const failure = Cause.findErrorOption(exit.cause);
            await cleanup();
            pulling = false;
            if (Option.isSome(failure)) {
              if (Cause.isDone(failure.value)) {
                readable.push(null);
                return;
              }
              const err = failure.value;
              readable.destroy(err instanceof Error ? err : new Error(String(err)));
              return;
            }
            if (Cause.hasInterruptsOnly(exit.cause)) {
              return;
            }
            const squashed = Cause.squash(exit.cause);
            readable.destroy(squashed instanceof Error ? squashed : new Error(String(squashed)));
            return;
          }
        } catch (err) {
          await cleanup();
          pulling = false;
          readable.destroy(err instanceof Error ? err : new Error(String(err)));
        } finally {
          if (closed) {
            pulling = false;
          }
        }
      })();
    },
    destroy(error, callback) {
      void cleanup().then(
        () => callback(error),
        (cleanupErr) =>
          callback(
            error ?? (cleanupErr instanceof Error ? cleanupErr : new Error(String(cleanupErr))),
          ),
      );
    },
  });

  return readable;
};

export const fromNodeReadable = (readable: Readable): Stream.Stream<Uint8Array, ZipParseError> =>
  Stream.unwrap(
    Effect.acquireRelease(
      Effect.sync(() => ({
        iterator: readable[Symbol.asyncIterator](),
        finished: false,
      })),
      (state) =>
        Effect.promise(async () => {
          if (!state.finished) {
            if (!readable.destroyed) {
              readable.destroy();
            }
            try {
              await state.iterator.return?.();
            } catch {
              // Iterator may already be closed or errored.
            }
          }
        }),
    ).pipe(
      Effect.map((state) =>
        Stream.fromEffectRepeat(
          Effect.tryPromise({
            try: () => state.iterator.next(),
            catch: (cause) =>
              new ZipParseError({
                message: `Failed to read from Node Readable stream: ${cause instanceof Error ? cause.message : String(cause)}`,
                cause,
              }),
          }).pipe(
            Effect.flatMap((result): Effect.Effect<Uint8Array, ZipParseError | Cause.Done> => {
              if (result.done) {
                state.finished = true;
                return Effect.fail(Cause.Done());
              }
              const value: unknown = result.value;
              if (value instanceof Uint8Array) {
                return Effect.succeed(
                  new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
                );
              }
              if (typeof value === "string") {
                return Effect.succeed(textEncoder.encode(value));
              }
              return Effect.fail(
                new ZipParseError({
                  message: "Unsupported chunk type from Node Readable stream",
                  cause: value,
                }),
              );
            }),
          ),
        ),
      ),
    ),
  );
