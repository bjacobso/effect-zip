import { Effect, Stream } from "effect";
import { Zip } from "effect/encoding";
import * as Codec from "./Codec.js";
import { crc32, createCrc32 } from "./Crc32.js";
import { ZipCompressionError, ZipLimitError, ZipParseError, ZipPathError } from "./Diagnostic.js";
import * as Limits from "./Limits.js";
import * as StreamAdapter from "./StreamAdapter.js";

const SIG_LOCAL_FILE_HEADER = 0x04034b50;
const SIG_DATA_DESCRIPTOR = 0x08074b50;
const SIG_CENTRAL_DIRECTORY = 0x02014b50;
const SIG_EOCD = 0x06054b50;
const SIG_ZIP64_EOCD = 0x06064b50;
const SIG_ZIP64_EOCD_LOCATOR = 0x07064b50;

const ZIP64_EXTRA_HEADER_ID = 0x0001;
const UINT16_MAX = 0xffff;
const UINT32_MAX = 0xffffffff;

const FLAG_DATA_DESCRIPTOR = 0x0008;
const FLAG_UTF8 = 0x0800;

const DEFAULT_FILE_UNIX_MODE = 0o100644;
const DEFAULT_DIR_UNIX_MODE = 0o040755;

const textEncoder = new TextEncoder();

export type ZipCompressionOption = "store" | "deflate";

export interface ZipEntryInput {
  readonly name: string;
  readonly data?: Uint8Array | ArrayBuffer | string | undefined;
  readonly compression?: ZipCompressionOption | undefined;
  readonly lastModified?: Date | undefined;
  readonly comment?: string | undefined;
  readonly unixMode?: number | undefined;
  readonly isDirectory?: boolean | undefined;
}

export interface ZipStreamEntryInput {
  readonly name: string;
  readonly data?:
    | Uint8Array
    | ArrayBuffer
    | string
    | Stream.Stream<Uint8Array, ZipCompressionError | ZipLimitError | ZipParseError>
    | undefined;
  readonly compression?: ZipCompressionOption | undefined;
  readonly lastModified?: Date | undefined;
  readonly comment?: string | undefined;
  readonly unixMode?: number | undefined;
  readonly isDirectory?: boolean | undefined;
}

export interface CreateZipOptions {
  readonly comment?: string | undefined;
  readonly compression?: ZipCompressionOption | undefined;
  readonly forceZip64?: boolean | undefined;
  readonly limits?: Partial<Limits.ZipLimits> | undefined;
}

export interface CreateZipStreamOptions extends CreateZipOptions {
  readonly chunkSize?: number | undefined;
}

interface CentralDirRecord {
  readonly nameBytes: Uint8Array;
  readonly commentBytes: Uint8Array;
  readonly flags: number;
  readonly method: Codec.CompressionMethod;
  readonly dosTime: number;
  readonly dosDate: number;
  readonly crc: number;
  readonly compressedSize: number;
  readonly uncompressedSize: number;
  readonly localHeaderOffset: number;
  readonly externalFileAttributes: number;
  readonly forceZip64: boolean;
}

const encodeDosDateTime = (date: Date): { readonly dosTime: number; readonly dosDate: number } => {
  const year = Math.min(2107, Math.max(1980, date.getUTCFullYear()));
  const month = date.getUTCMonth() + 1;
  const day = date.getUTCDate();
  const hours = date.getUTCHours();
  const minutes = date.getUTCMinutes();
  const seconds = Math.floor(date.getUTCSeconds() / 2);

  const dosTime = ((hours & 0x1f) << 11) | ((minutes & 0x3f) << 5) | (seconds & 0x1f);
  const dosDate = (((year - 1980) & 0x7f) << 9) | ((month & 0x0f) << 5) | (day & 0x1f);
  return { dosTime, dosDate };
};

const toBytes = (data: Uint8Array | ArrayBuffer | string | undefined): Uint8Array => {
  if (data === undefined) {
    return new Uint8Array(0);
  }
  if (typeof data === "string") {
    return textEncoder.encode(data);
  }
  if (data instanceof Uint8Array) {
    return data;
  }
  return new Uint8Array(data);
};

const resolveChunkSize = (chunkSize: number | undefined): number => {
  if (chunkSize === undefined || !Number.isFinite(chunkSize)) {
    return StreamAdapter.DEFAULT_CHUNK_SIZE;
  }
  return Math.max(1, Math.floor(chunkSize));
};

const concatBytes = (parts: ReadonlyArray<Uint8Array>): Uint8Array => {
  let total = 0;
  for (const part of parts) {
    total += part.byteLength;
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.byteLength;
  }
  return out;
};

const buildZip64ExtraField = (fields: ReadonlyArray<number>): Uint8Array => {
  if (fields.length === 0) {
    return new Uint8Array(0);
  }
  const dataSize = fields.length * 8;
  const out = new Uint8Array(4 + dataSize);
  const view = new DataView(out.buffer);
  view.setUint16(0, ZIP64_EXTRA_HEADER_ID, true);
  view.setUint16(2, dataSize, true);
  for (let i = 0; i < fields.length; i++) {
    view.setBigUint64(4 + i * 8, BigInt(fields[i]!), true);
  }
  return out;
};

const buildLocalFileHeader = (params: {
  readonly nameBytes: Uint8Array;
  readonly flags: number;
  readonly method: Codec.CompressionMethod;
  readonly dosTime: number;
  readonly dosDate: number;
  readonly crc: number;
  readonly compressedSize: number;
  readonly uncompressedSize: number;
  readonly useZip64: boolean;
  readonly dataDescriptor: boolean;
}): Uint8Array => {
  const needsZip64Sizes =
    !params.dataDescriptor &&
    (params.useZip64 ||
      params.compressedSize >= UINT32_MAX ||
      params.uncompressedSize >= UINT32_MAX);

  const extra = needsZip64Sizes
    ? buildZip64ExtraField([params.uncompressedSize, params.compressedSize])
    : new Uint8Array(0);

  const header = new Uint8Array(30 + params.nameBytes.byteLength + extra.byteLength);
  const view = new DataView(header.buffer);
  const versionNeeded = params.useZip64 || needsZip64Sizes ? 45 : 20;

  view.setUint32(0, SIG_LOCAL_FILE_HEADER, true);
  view.setUint16(4, versionNeeded, true);
  view.setUint16(6, params.flags, true);
  view.setUint16(8, params.method, true);
  view.setUint16(10, params.dosTime, true);
  view.setUint16(12, params.dosDate, true);
  view.setUint32(14, params.dataDescriptor ? 0 : params.crc >>> 0, true);
  view.setUint32(
    18,
    params.dataDescriptor ? 0 : needsZip64Sizes ? UINT32_MAX : params.compressedSize,
    true,
  );
  view.setUint32(
    22,
    params.dataDescriptor ? 0 : needsZip64Sizes ? UINT32_MAX : params.uncompressedSize,
    true,
  );
  view.setUint16(26, params.nameBytes.byteLength, true);
  view.setUint16(28, extra.byteLength, true);
  header.set(params.nameBytes, 30);
  if (extra.byteLength > 0) {
    header.set(extra, 30 + params.nameBytes.byteLength);
  }
  return header;
};

const buildDataDescriptor = (params: {
  readonly crc: number;
  readonly compressedSize: number;
  readonly uncompressedSize: number;
  readonly useZip64: boolean;
}): Uint8Array => {
  const zip64 =
    params.useZip64 || params.compressedSize >= UINT32_MAX || params.uncompressedSize >= UINT32_MAX;
  if (zip64) {
    const out = new Uint8Array(24);
    const view = new DataView(out.buffer);
    view.setUint32(0, SIG_DATA_DESCRIPTOR, true);
    view.setUint32(4, params.crc >>> 0, true);
    view.setBigUint64(8, BigInt(params.compressedSize), true);
    view.setBigUint64(16, BigInt(params.uncompressedSize), true);
    return out;
  }

  const out = new Uint8Array(16);
  const view = new DataView(out.buffer);
  view.setUint32(0, SIG_DATA_DESCRIPTOR, true);
  view.setUint32(4, params.crc >>> 0, true);
  view.setUint32(8, params.compressedSize, true);
  view.setUint32(12, params.uncompressedSize, true);
  return out;
};

const buildCentralDirectoryHeader = (record: CentralDirRecord): Uint8Array => {
  const needsUncompressed64 = record.forceZip64 || record.uncompressedSize >= UINT32_MAX;
  const needsCompressed64 = record.forceZip64 || record.compressedSize >= UINT32_MAX;
  const needsOffset64 = record.forceZip64 || record.localHeaderOffset >= UINT32_MAX;

  const extraFields: Array<number> = [];
  if (needsUncompressed64) {
    extraFields.push(record.uncompressedSize);
  }
  if (needsCompressed64) {
    extraFields.push(record.compressedSize);
  }
  if (needsOffset64) {
    extraFields.push(record.localHeaderOffset);
  }

  const extra = buildZip64ExtraField(extraFields);
  const isZip64 = extra.byteLength > 0;
  const version = isZip64 ? 45 : 20;
  const versionMadeBy = (3 << 8) | version; // Unix + ZIP version

  const header = new Uint8Array(
    46 + record.nameBytes.byteLength + extra.byteLength + record.commentBytes.byteLength,
  );
  const view = new DataView(header.buffer);

  view.setUint32(0, SIG_CENTRAL_DIRECTORY, true);
  view.setUint16(4, versionMadeBy, true);
  view.setUint16(6, version, true);
  view.setUint16(8, record.flags, true);
  view.setUint16(10, record.method, true);
  view.setUint16(12, record.dosTime, true);
  view.setUint16(14, record.dosDate, true);
  view.setUint32(16, record.crc >>> 0, true);
  view.setUint32(20, needsCompressed64 ? UINT32_MAX : record.compressedSize, true);
  view.setUint32(24, needsUncompressed64 ? UINT32_MAX : record.uncompressedSize, true);
  view.setUint16(28, record.nameBytes.byteLength, true);
  view.setUint16(30, extra.byteLength, true);
  view.setUint16(32, record.commentBytes.byteLength, true);
  view.setUint16(34, 0, true); // disk number start
  view.setUint16(36, 0, true); // internal file attributes
  view.setUint32(38, record.externalFileAttributes >>> 0, true);
  view.setUint32(42, needsOffset64 ? UINT32_MAX : record.localHeaderOffset, true);

  let pos = 46;
  header.set(record.nameBytes, pos);
  pos += record.nameBytes.byteLength;
  if (extra.byteLength > 0) {
    header.set(extra, pos);
    pos += extra.byteLength;
  }
  if (record.commentBytes.byteLength > 0) {
    header.set(record.commentBytes, pos);
  }
  return header;
};

const buildEndRecords = (params: {
  readonly entryCount: number;
  readonly cdSize: number;
  readonly cdOffset: number;
  readonly commentBytes: Uint8Array;
  readonly forceZip64: boolean;
}): Uint8Array => {
  const needsZip64 =
    params.forceZip64 ||
    params.entryCount >= UINT16_MAX ||
    params.cdSize >= UINT32_MAX ||
    params.cdOffset >= UINT32_MAX;

  const parts: Array<Uint8Array> = [];

  if (needsZip64) {
    const zip64EocdOffset = params.cdOffset + params.cdSize;
    const zip64Eocd = new Uint8Array(56);
    const z64View = new DataView(zip64Eocd.buffer);
    z64View.setUint32(0, SIG_ZIP64_EOCD, true);
    z64View.setBigUint64(4, 44n, true); // size of remaining record
    z64View.setUint16(12, (3 << 8) | 45, true); // version made by
    z64View.setUint16(14, 45, true); // version needed
    z64View.setUint32(16, 0, true); // disk number
    z64View.setUint32(20, 0, true); // disk with CD
    z64View.setBigUint64(24, BigInt(params.entryCount), true);
    z64View.setBigUint64(32, BigInt(params.entryCount), true);
    z64View.setBigUint64(40, BigInt(params.cdSize), true);
    z64View.setBigUint64(48, BigInt(params.cdOffset), true);
    parts.push(zip64Eocd);

    const locator = new Uint8Array(20);
    const locView = new DataView(locator.buffer);
    locView.setUint32(0, SIG_ZIP64_EOCD_LOCATOR, true);
    locView.setUint32(4, 0, true); // disk with ZIP64 EOCD
    locView.setBigUint64(8, BigInt(zip64EocdOffset), true);
    locView.setUint32(16, 1, true); // total disks
    parts.push(locator);
  }

  const eocd = new Uint8Array(22 + params.commentBytes.byteLength);
  const eocdView = new DataView(eocd.buffer);
  eocdView.setUint32(0, SIG_EOCD, true);
  eocdView.setUint16(4, 0, true); // disk number
  eocdView.setUint16(6, 0, true); // disk with CD
  eocdView.setUint16(8, needsZip64 ? UINT16_MAX : params.entryCount, true);
  eocdView.setUint16(10, needsZip64 ? UINT16_MAX : params.entryCount, true);
  eocdView.setUint32(12, needsZip64 ? UINT32_MAX : params.cdSize, true);
  eocdView.setUint32(16, needsZip64 ? UINT32_MAX : params.cdOffset, true);
  eocdView.setUint16(20, params.commentBytes.byteLength, true);
  if (params.commentBytes.byteLength > 0) {
    eocd.set(params.commentBytes, 22);
  }
  parts.push(eocd);

  return concatBytes(parts);
};

const normalizeEntryName = (
  rawName: string,
  isDirectory: boolean,
  limits: Limits.ZipLimits,
): Effect.Effect<string, ZipPathError> =>
  Limits.sanitizeZipPath(rawName, limits).pipe(
    Effect.map((clean) => (isDirectory && !clean.endsWith("/") ? `${clean}/` : clean)),
  );

const computeExternalAttributes = (unixMode: number | undefined, isDirectory: boolean): number => {
  const mode = unixMode ?? (isDirectory ? DEFAULT_DIR_UNIX_MODE : DEFAULT_FILE_UNIX_MODE);
  const dosAttr = isDirectory ? 0x10 : 0x00;
  return (((mode & 0xffff) << 16) | dosAttr) >>> 0;
};

export const createZip = (
  entries: ReadonlyArray<ZipEntryInput>,
  options?: CreateZipOptions,
): Effect.Effect<Uint8Array, ZipCompressionError | ZipLimitError | ZipPathError> =>
  Effect.gen(function* () {
    const limits = yield* Limits.getLimits(options?.limits);
    yield* Limits.checkMaxEntries(entries.length, limits);

    const forceZip64 = options?.forceZip64 ?? false;
    const defaultCompression = options?.compression;
    const hasComments =
      options?.comment !== undefined || entries.some((entry) => entry.comment !== undefined);

    // Delegate to effect/encoding Zip.encode() when no archive/entry comments or forced ZIP64 are requested
    if (!forceZip64 && !hasComments) {
      const effectEntries: Array<Zip.ContentEntry> = [];
      for (const input of entries) {
        const isDirectory = input.isDirectory === true || input.name.endsWith("/");
        const cleanName = yield* normalizeEntryName(input.name, isDirectory, limits);
        const rawData = isDirectory ? new Uint8Array(0) : toBytes(input.data);
        yield* Limits.checkMaxEntryBytes(rawData.byteLength, limits, cleanName);

        const requestedCompression = input.compression ?? defaultCompression;
        const method: Zip.Method =
          isDirectory || rawData.byteLength === 0 || requestedCompression === "store"
            ? "Store"
            : "Deflate";

        const mode = input.unixMode !== undefined ? input.unixMode & 0o7777 : undefined;
        const entryOpts: Zip.FileOptions = {
          method,
          ...(input.lastModified !== undefined ? { mtime: input.lastModified } : {}),
          ...(mode !== undefined ? { mode } : {}),
        };

        effectEntries.push(
          isDirectory
            ? Zip.directory(cleanName, entryOpts)
            : Zip.file(cleanName, rawData, entryOpts),
        );
      }

      const encodedStream = Stream.fromIterable(effectEntries).pipe(
        Stream.pipeThroughChannel(Zip.encode()),
        Stream.mapError(
          (err) =>
            new ZipCompressionError({
              message: err.message,
              cause: err,
            }),
        ),
      );
      return yield* StreamAdapter.collectBytes(encodedStream, limits.maxBytes);
    }

    const archiveCommentBytes =
      options?.comment !== undefined ? textEncoder.encode(options.comment) : new Uint8Array(0);

    const parts: Array<Uint8Array> = [];
    const cdRecords: Array<CentralDirRecord> = [];
    let offset = 0;

    for (const input of entries) {
      const isDirectory = input.isDirectory === true || input.name.endsWith("/");
      const cleanName = yield* normalizeEntryName(input.name, isDirectory, limits);
      const rawData = isDirectory ? new Uint8Array(0) : toBytes(input.data);

      yield* Limits.checkMaxEntryBytes(rawData.byteLength, limits, cleanName);

      const requestedCompression = input.compression ?? defaultCompression;
      const method: Codec.CompressionMethod =
        isDirectory || rawData.byteLength === 0
          ? Codec.COMPRESSION_STORE
          : requestedCompression === "store"
            ? Codec.COMPRESSION_STORE
            : Codec.COMPRESSION_DEFLATE;

      const entryCrc = crc32(rawData);
      const compressed = yield* Codec.compressData(rawData, method, cleanName);

      const nameBytes = textEncoder.encode(cleanName);
      const commentBytes =
        input.comment !== undefined ? textEncoder.encode(input.comment) : new Uint8Array(0);
      const { dosTime, dosDate } = encodeDosDateTime(input.lastModified ?? new Date());
      const flags = FLAG_UTF8;
      const localHeaderOffset = offset;

      const lfh = buildLocalFileHeader({
        nameBytes,
        flags,
        method,
        dosTime,
        dosDate,
        crc: entryCrc,
        compressedSize: compressed.byteLength,
        uncompressedSize: rawData.byteLength,
        useZip64: forceZip64,
        dataDescriptor: false,
      });

      parts.push(lfh);
      offset += lfh.byteLength;
      if (compressed.byteLength > 0) {
        parts.push(compressed);
        offset += compressed.byteLength;
      }

      yield* Limits.checkMaxBytes(offset, limits);

      cdRecords.push({
        nameBytes,
        commentBytes,
        flags,
        method,
        dosTime,
        dosDate,
        crc: entryCrc,
        compressedSize: compressed.byteLength,
        uncompressedSize: rawData.byteLength,
        localHeaderOffset,
        externalFileAttributes: computeExternalAttributes(input.unixMode, isDirectory),
        forceZip64,
      });
    }

    const cdOffset = offset;
    let cdSize = 0;
    for (const record of cdRecords) {
      const cdHeader = buildCentralDirectoryHeader(record);
      parts.push(cdHeader);
      cdSize += cdHeader.byteLength;
      offset += cdHeader.byteLength;
    }

    const endRecords = buildEndRecords({
      entryCount: cdRecords.length,
      cdSize,
      cdOffset,
      commentBytes: archiveCommentBytes,
      forceZip64,
    });
    parts.push(endRecords);
    offset += endRecords.byteLength;

    yield* Limits.checkMaxBytes(offset, limits);
    return concatBytes(parts);
  });

const sliceBytesStream = (bytes: Uint8Array, chunkSize: number): Stream.Stream<Uint8Array> =>
  Stream.unfold(0, (offset) =>
    Effect.sync((): readonly [Uint8Array, number] | undefined => {
      if (offset >= bytes.byteLength) {
        return undefined;
      }
      const next = Math.min(offset + chunkSize, bytes.byteLength);
      return [bytes.subarray(offset, next), next] as const;
    }),
  );

const entryDataToStream = (
  data: ZipStreamEntryInput["data"],
  chunkSize: number,
): Stream.Stream<Uint8Array, ZipCompressionError | ZipLimitError | ZipParseError> => {
  if (data === undefined) {
    return Stream.empty;
  }
  if (Stream.isStream(data)) {
    return data;
  }
  const bytes = toBytes(data);
  if (bytes.byteLength === 0) {
    return Stream.empty;
  }
  return sliceBytesStream(bytes, chunkSize);
};

export const createZipStream = (
  entries: Iterable<ZipStreamEntryInput>,
  options?: CreateZipStreamOptions,
): Stream.Stream<Uint8Array, ZipCompressionError | ZipLimitError | ZipPathError | ZipParseError> =>
  Stream.unwrap(
    Effect.map(Limits.getLimits(options?.limits), (limits) => {
      const chunkSize = resolveChunkSize(options?.chunkSize);
      const forceZip64 = options?.forceZip64 ?? false;
      const defaultCompression = options?.compression;
      const archiveCommentBytes =
        options?.comment !== undefined ? textEncoder.encode(options.comment) : new Uint8Array(0);

      let offset = 0;
      let entryCount = 0;
      const cdRecords: Array<CentralDirRecord> = [];

      const trackOutput = (chunk: Uint8Array): Effect.Effect<Uint8Array, ZipLimitError> => {
        offset += chunk.byteLength;
        if (offset > limits.maxBytes) {
          return Limits.checkMaxBytes(offset, limits).pipe(Effect.as(chunk));
        }
        return Effect.succeed(chunk);
      };

      const streamSingleEntry = (
        input: ZipStreamEntryInput,
      ): Stream.Stream<
        Uint8Array,
        ZipCompressionError | ZipLimitError | ZipPathError | ZipParseError
      > =>
        Stream.unwrap(
          Effect.gen(function* () {
            entryCount += 1;
            yield* Limits.checkMaxEntries(entryCount, limits);

            const isDirectory = input.isDirectory === true || input.name.endsWith("/");
            const cleanName = yield* normalizeEntryName(input.name, isDirectory, limits);
            const nameBytes = textEncoder.encode(cleanName);
            const commentBytes =
              input.comment !== undefined ? textEncoder.encode(input.comment) : new Uint8Array(0);
            const { dosTime, dosDate } = encodeDosDateTime(input.lastModified ?? new Date());

            const requestedCompression = input.compression ?? defaultCompression;
            const method: Codec.CompressionMethod = isDirectory
              ? Codec.COMPRESSION_STORE
              : requestedCompression === "store"
                ? Codec.COMPRESSION_STORE
                : Codec.COMPRESSION_DEFLATE;

            const flags = FLAG_UTF8 | FLAG_DATA_DESCRIPTOR;
            const localHeaderOffset = offset;

            const lfh = buildLocalFileHeader({
              nameBytes,
              flags,
              method,
              dosTime,
              dosDate,
              crc: 0,
              compressedSize: 0,
              uncompressedSize: 0,
              useZip64: forceZip64,
              dataDescriptor: true,
            });

            const hasher = createCrc32();
            let uncompressedSize = 0;
            let compressedSize = 0;

            const lfhStream = Stream.fromEffect(trackOutput(lfh));

            const sourceStream = isDirectory
              ? Stream.empty
              : entryDataToStream(input.data, chunkSize).pipe(
                  Stream.mapEffect((chunk) => {
                    uncompressedSize += chunk.byteLength;
                    if (uncompressedSize > limits.maxEntryBytes) {
                      return Limits.checkMaxEntryBytes(uncompressedSize, limits, cleanName).pipe(
                        Effect.as(chunk),
                      );
                    }
                    hasher.update(chunk);
                    return Effect.succeed(chunk);
                  }),
                );

            const payloadStream: Stream.Stream<
              Uint8Array,
              ZipCompressionError | ZipLimitError | ZipParseError
            > =
              method === Codec.COMPRESSION_STORE
                ? sourceStream.pipe(
                    Stream.mapEffect((chunk) => {
                      compressedSize += chunk.byteLength;
                      return trackOutput(chunk);
                    }),
                  )
                : Stream.suspend(() => {
                    const readable = StreamAdapter.toReadableStream(sourceStream);
                    const compressedReadable = readable.pipeThrough(
                      new CompressionStream("deflate-raw"),
                    );
                    return StreamAdapter.fromReadableStream(compressedReadable).pipe(
                      Stream.mapError((err) => {
                        if (err.cause instanceof ZipLimitError) {
                          return err.cause;
                        }
                        if (err.cause instanceof ZipCompressionError) {
                          return err.cause;
                        }
                        return new ZipCompressionError({
                          message: `Streaming deflate failed for "${cleanName}": ${err.message}`,
                          method: Codec.COMPRESSION_DEFLATE,
                          entryName: cleanName,
                          cause: err.cause ?? err,
                        });
                      }),
                      Stream.mapEffect((chunk) => {
                        compressedSize += chunk.byteLength;
                        return trackOutput(chunk);
                      }),
                    );
                  });

            const descriptorStream = Stream.fromEffect(
              Effect.suspend(() => {
                const entryCrc = hasher.digest();
                const descriptor = buildDataDescriptor({
                  crc: entryCrc,
                  compressedSize,
                  uncompressedSize,
                  useZip64: forceZip64,
                });

                cdRecords.push({
                  nameBytes,
                  commentBytes,
                  flags,
                  method,
                  dosTime,
                  dosDate,
                  crc: entryCrc,
                  compressedSize,
                  uncompressedSize,
                  localHeaderOffset,
                  externalFileAttributes: computeExternalAttributes(input.unixMode, isDirectory),
                  forceZip64,
                });

                return trackOutput(descriptor);
              }),
            );

            return Stream.concat(Stream.concat(lfhStream, payloadStream), descriptorStream);
          }),
        );

      const entryStreams = Stream.suspend(() => {
        const iterator = entries[Symbol.iterator]();
        return Stream.unfold(undefined as undefined, () =>
          Effect.sync((): readonly [ZipStreamEntryInput, undefined] | undefined => {
            const next = iterator.next();
            return next.done ? undefined : ([next.value, undefined] as const);
          }),
        );
      }).pipe(Stream.flatMap(streamSingleEntry, { concurrency: 1 }));

      const trailerStream = Stream.unwrap(
        Effect.sync(() => {
          const cdOffset = offset;
          const parts: Array<Uint8Array> = [];
          let cdSize = 0;

          for (const record of cdRecords) {
            const cdHeader = buildCentralDirectoryHeader(record);
            parts.push(cdHeader);
            cdSize += cdHeader.byteLength;
          }

          const endRecords = buildEndRecords({
            entryCount: cdRecords.length,
            cdSize,
            cdOffset,
            commentBytes: archiveCommentBytes,
            forceZip64,
          });
          parts.push(endRecords);

          const trailerBytes = concatBytes(parts);
          return sliceBytesStream(trailerBytes, chunkSize).pipe(Stream.mapEffect(trackOutput));
        }),
      );

      return Stream.concat(entryStreams, trailerStream);
    }),
  );
