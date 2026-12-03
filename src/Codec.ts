import { Effect } from "effect";
import { ZipCompressionError, ZipLimitError, ZipUnsupportedError } from "./Diagnostic.js";
import { DEFAULT_ZIP_LIMITS, type ZipLimits } from "./Limits.js";

export const COMPRESSION_STORE = 0 as const;
export const COMPRESSION_DEFLATE = 8 as const;

export type CompressionMethod = typeof COMPRESSION_STORE | typeof COMPRESSION_DEFLATE;

const STREAM_CHUNK_SIZE = 65_536;

export interface InflateOptions {
  readonly limits?: ZipLimits | undefined;
  readonly previouslyDecompressedBytes?: number | undefined;
  readonly entryName?: string | undefined;
}

const concatChunks = (chunks: ReadonlyArray<Uint8Array>, totalLength: number): Uint8Array => {
  const out = new Uint8Array(totalLength);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
};

const createChunkedSource = (data: Uint8Array): ReadableStream<Uint8Array<ArrayBuffer>> => {
  let offset = 0;
  return new ReadableStream<Uint8Array<ArrayBuffer>>({
    pull(controller) {
      if (offset >= data.byteLength) {
        controller.close();
        return;
      }
      const end = Math.min(offset + STREAM_CHUNK_SIZE, data.byteLength);
      const slice = new Uint8Array(end - offset);
      slice.set(data.subarray(offset, end));
      offset = end;
      controller.enqueue(slice);
    },
  });
};

const checkStreamLimits = (
  entryBytes: number,
  compressedBytes: number,
  previouslyDecompressedBytes: number,
  limits: ZipLimits,
  entryName?: string,
): ZipLimitError | undefined => {
  if (entryBytes > limits.maxEntryBytes) {
    return new ZipLimitError({
      message: `ZIP maxEntryBytes limit exceeded: ${entryBytes} > ${limits.maxEntryBytes}${entryName !== undefined ? ` (${entryName})` : ""}`,
      limit: "maxEntryBytes",
      actual: entryBytes,
      max: limits.maxEntryBytes,
      entryName,
    });
  }

  const totalDecompressed = previouslyDecompressedBytes + entryBytes;
  if (totalDecompressed > limits.maxTotalDecompressedBytes) {
    return new ZipLimitError({
      message: `ZIP maxTotalDecompressedBytes limit exceeded: ${totalDecompressed} > ${limits.maxTotalDecompressedBytes}${entryName !== undefined ? ` (${entryName})` : ""}`,
      limit: "maxTotalDecompressedBytes",
      actual: totalDecompressed,
      max: limits.maxTotalDecompressedBytes,
      entryName,
    });
  }

  if (entryBytes > 0) {
    const ratio = compressedBytes > 0 ? entryBytes / compressedBytes : Number.POSITIVE_INFINITY;
    if (ratio > limits.maxInflationRatio) {
      return new ZipLimitError({
        message: `ZIP maxInflationRatio limit exceeded: ${ratio.toFixed(2)} > ${limits.maxInflationRatio}${entryName !== undefined ? ` (${entryName})` : ""}`,
        limit: "maxInflationRatio",
        actual: ratio,
        max: limits.maxInflationRatio,
        entryName,
      });
    }
  }

  return undefined;
};

export const deflateRaw = (
  data: Uint8Array,
  entryName?: string,
): Effect.Effect<Uint8Array, ZipCompressionError> =>
  Effect.tryPromise({
    try: async () => {
      const source = createChunkedSource(data);
      const stream = source.pipeThrough(new CompressionStream("deflate-raw"));
      const reader = stream.getReader();
      const chunks: Array<Uint8Array> = [];
      let totalBytes = 0;

      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) {
            break;
          }
          if (value.byteLength > 0) {
            chunks.push(value);
            totalBytes += value.byteLength;
          }
        }
      } finally {
        reader.releaseLock();
      }

      return concatChunks(chunks, totalBytes);
    },
    catch: (cause) =>
      new ZipCompressionError({
        message: `Deflate compression failed: ${cause instanceof Error ? cause.message : String(cause)}`,
        method: COMPRESSION_DEFLATE,
        entryName,
        cause,
      }),
  });

export const inflateRaw = (
  data: Uint8Array,
  options?: InflateOptions,
): Effect.Effect<Uint8Array, ZipCompressionError | ZipLimitError> => {
  const limits = options?.limits ?? DEFAULT_ZIP_LIMITS;
  const previouslyDecompressedBytes = options?.previouslyDecompressedBytes ?? 0;
  const entryName = options?.entryName;

  return Effect.tryPromise({
    try: async () => {
      const source = createChunkedSource(data);
      const stream = source.pipeThrough(new DecompressionStream("deflate-raw"));
      const reader = stream.getReader();
      const chunks: Array<Uint8Array> = [];
      let entryBytes = 0;

      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) {
            break;
          }
          if (value.byteLength > 0) {
            entryBytes += value.byteLength;
            const limitError = checkStreamLimits(
              entryBytes,
              data.byteLength,
              previouslyDecompressedBytes,
              limits,
              entryName,
            );
            if (limitError !== undefined) {
              try {
                await reader.cancel();
              } catch {
                // Ignore cancel errors on already-closing streams.
              }
              throw limitError;
            }
            chunks.push(value);
          }
        }
      } finally {
        try {
          reader.releaseLock();
        } catch {
          // Lock may already be released.
        }
      }

      return concatChunks(chunks, entryBytes);
    },
    catch: (cause) => {
      if (cause instanceof ZipLimitError) {
        return cause;
      }
      return new ZipCompressionError({
        message: `Deflate decompression failed: ${cause instanceof Error ? cause.message : String(cause)}`,
        method: COMPRESSION_DEFLATE,
        entryName,
        cause,
      });
    },
  });
};

export const compressData = (
  data: Uint8Array,
  method: CompressionMethod,
  entryName?: string,
): Effect.Effect<Uint8Array, ZipCompressionError> =>
  method === COMPRESSION_STORE ? Effect.succeed(data) : deflateRaw(data, entryName);

export const decompressData = (
  data: Uint8Array,
  method: number,
  options?: InflateOptions,
): Effect.Effect<Uint8Array, ZipCompressionError | ZipLimitError | ZipUnsupportedError> => {
  const limits = options?.limits ?? DEFAULT_ZIP_LIMITS;
  const previouslyDecompressedBytes = options?.previouslyDecompressedBytes ?? 0;
  const entryName = options?.entryName;

  if (method === COMPRESSION_STORE) {
    const limitError = checkStreamLimits(
      data.byteLength,
      data.byteLength,
      previouslyDecompressedBytes,
      limits,
      entryName,
    );
    if (limitError !== undefined) {
      return Effect.fail(limitError);
    }
    return Effect.succeed(data.slice());
  }

  if (method === COMPRESSION_DEFLATE) {
    return inflateRaw(data, options);
  }

  return Effect.fail(
    new ZipUnsupportedError({
      message: `Unsupported ZIP compression method: ${method}${entryName !== undefined ? ` (${entryName})` : ""}`,
      feature: `compression-method-${method}`,
      entryName,
      method,
    }),
  );
};
