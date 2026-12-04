import { Effect, Function as Fn, Stream } from "effect";
import { Zip } from "effect/encoding";
import * as Codec from "./Codec.js";
import { crc32 } from "./Crc32.js";
import {
  ZipCompressionError,
  ZipLimitError,
  ZipParseError,
  ZipPathError,
  ZipUnsupportedError,
} from "./Diagnostic.js";
import * as Limits from "./Limits.js";
import * as StreamAdapter from "./StreamAdapter.js";

const SIG_LOCAL_FILE_HEADER = 0x04034b50;
const SIG_CENTRAL_DIRECTORY = 0x02014b50;
const SIG_EOCD = 0x06054b50;
const SIG_ZIP64_EOCD = 0x06064b50;
const SIG_ZIP64_EOCD_LOCATOR = 0x07064b50;

const ZIP64_EXTRA_HEADER_ID = 0x0001;
const UINT16_MAX = 0xffff;
const UINT32_MAX = 0xffffffff;
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);

const FLAG_ENCRYPTED = 0x0001;
const FLAG_UTF8 = 0x0800;

const utf8Decoder = new TextDecoder("utf-8", { fatal: false });

export interface ZipEntry {
  readonly name: string;
  readonly rawName: string;
  readonly comment: string;
  readonly compressionMethod: number;
  readonly compressedSize: number;
  readonly uncompressedSize: number;
  readonly crc32: number;
  readonly flags: number;
  readonly lastModified: Date;
  readonly isDirectory: boolean;
  readonly isEncrypted: boolean;
  readonly isUtf8: boolean;
  readonly isZip64: boolean;
  readonly localHeaderOffset: number;
  readonly externalFileAttributes: number;
  readonly unixMode: number | undefined;
}

export interface OpenZipOptions {
  readonly limits?: Partial<Limits.ZipLimits> | undefined;
}

export interface ZipArchive {
  readonly entries: ReadonlyArray<ZipEntry>;
  readonly comment: string;
  readonly isZip64: boolean;
  readonly getEntry: (name: string) => ZipEntry | undefined;
  readonly readEntry: (
    name: string,
  ) => Effect.Effect<
    Uint8Array,
    ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError
  >;
  readonly readEntryText: (
    name: string,
    encoding?: string,
  ) => Effect.Effect<
    string,
    ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError
  >;
  readonly extractAll: () => Effect.Effect<
    ReadonlyMap<string, Uint8Array>,
    ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError
  >;
}

const toUint8Array = (input: Uint8Array | ArrayBuffer): Uint8Array =>
  input instanceof Uint8Array ? input : new Uint8Array(input);

const decodeDosDateTime = (dosTime: number, dosDate: number): Date => {
  const seconds = (dosTime & 0x1f) * 2;
  const minutes = (dosTime >>> 5) & 0x3f;
  const hours = (dosTime >>> 11) & 0x1f;
  const day = Math.max(1, dosDate & 0x1f);
  const month = Math.max(1, (dosDate >>> 5) & 0x0f) - 1;
  const year = ((dosDate >>> 9) & 0x7f) + 1980;
  return new Date(Date.UTC(year, month, day, hours, minutes, seconds));
};

const readSafeUint64 = (
  view: DataView,
  offset: number,
  fieldName: string,
): Effect.Effect<number, ZipParseError> => {
  if (offset < 0 || offset + 8 > view.byteLength) {
    return Effect.fail(
      new ZipParseError({
        message: `Unexpected end of archive while reading ${fieldName}`,
        offset,
      }),
    );
  }
  const value = view.getBigUint64(offset, true);
  if (value > MAX_SAFE_BIGINT) {
    return Effect.fail(
      new ZipParseError({
        message: `ZIP64 ${fieldName} exceeds Number.MAX_SAFE_INTEGER (${value.toString()})`,
        offset,
      }),
    );
  }
  return Effect.succeed(Number(value));
};

const decodeZipString = (bytes: Uint8Array, isUtf8: boolean): string => {
  if (bytes.byteLength === 0) {
    return "";
  }
  if (isUtf8) {
    return utf8Decoder.decode(bytes);
  }
  // CP437 / Latin-1 fallback for non-UTF8 entries
  let out = "";
  for (let i = 0; i < bytes.byteLength; i++) {
    out += String.fromCharCode(bytes[i]!);
  }
  return out;
};

interface EocdInfo {
  readonly totalEntries: number;
  readonly cdSize: number;
  readonly cdOffset: number;
  readonly comment: string;
  readonly isZip64: boolean;
}

const findAndParseEocd = (
  bytes: Uint8Array,
  view: DataView,
): Effect.Effect<EocdInfo, ZipParseError> =>
  Effect.gen(function* () {
    const len = bytes.byteLength;
    if (len < 22) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `ZIP archive is too short (${len} bytes, minimum 22)`,
          offset: 0,
        }),
      );
    }

    const minOffset = Math.max(0, len - 22 - UINT16_MAX);
    let eocdOffset = -1;
    for (let pos = len - 22; pos >= minOffset; pos--) {
      if (view.getUint32(pos, true) === SIG_EOCD) {
        const commentLen = view.getUint16(pos + 20, true);
        if (pos + 22 + commentLen === len) {
          eocdOffset = pos;
          break;
        }
      }
    }

    if (eocdOffset < 0) {
      return yield* Effect.fail(
        new ZipParseError({
          message: "End of Central Directory (EOCD) record not found",
          offset: len,
        }),
      );
    }

    let totalEntries = view.getUint16(eocdOffset + 10, true);
    let cdSize = view.getUint32(eocdOffset + 12, true);
    let cdOffset = view.getUint32(eocdOffset + 16, true);
    const commentLen = view.getUint16(eocdOffset + 20, true);
    const comment = decodeZipString(
      bytes.subarray(eocdOffset + 22, eocdOffset + 22 + commentLen),
      true,
    );

    const hasZip64Sentinel =
      totalEntries === UINT16_MAX || cdSize === UINT32_MAX || cdOffset === UINT32_MAX;
    const locatorOffset = eocdOffset - 20;
    const hasZip64Locator =
      locatorOffset >= 0 && view.getUint32(locatorOffset, true) === SIG_ZIP64_EOCD_LOCATOR;

    if (!hasZip64Locator && !hasZip64Sentinel) {
      return {
        totalEntries,
        cdSize,
        cdOffset,
        comment,
        isZip64: false,
      };
    }

    if (!hasZip64Locator) {
      return yield* Effect.fail(
        new ZipParseError({
          message: "EOCD contains ZIP64 sentinel values but ZIP64 EOCD Locator is missing",
          offset: eocdOffset,
        }),
      );
    }

    const zip64EocdOffset = yield* readSafeUint64(view, locatorOffset + 8, "zip64EocdOffset");
    if (zip64EocdOffset + 56 > len) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `ZIP64 EOCD offset ${zip64EocdOffset} is out of bounds`,
          offset: zip64EocdOffset,
        }),
      );
    }

    if (view.getUint32(zip64EocdOffset, true) !== SIG_ZIP64_EOCD) {
      return yield* Effect.fail(
        new ZipParseError({
          message: "Invalid ZIP64 EOCD signature",
          offset: zip64EocdOffset,
        }),
      );
    }

    const recordSize = yield* readSafeUint64(view, zip64EocdOffset + 4, "zip64EocdRecordSize");
    if (recordSize < 44) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `Invalid ZIP64 EOCD record size: ${recordSize}`,
          offset: zip64EocdOffset,
        }),
      );
    }

    totalEntries = yield* readSafeUint64(view, zip64EocdOffset + 32, "zip64TotalEntries");
    cdSize = yield* readSafeUint64(view, zip64EocdOffset + 40, "zip64CdSize");
    cdOffset = yield* readSafeUint64(view, zip64EocdOffset + 48, "zip64CdOffset");

    return {
      totalEntries,
      cdSize,
      cdOffset,
      comment,
      isZip64: true,
    };
  });

const parseZip64ExtraField = (
  extra: Uint8Array,
  needsUncompressed: boolean,
  needsCompressed: boolean,
  needsLocalHeaderOffset: boolean,
  offset: number,
  entryName: string,
): Effect.Effect<
  {
    readonly uncompressedSize?: number | undefined;
    readonly compressedSize?: number | undefined;
    readonly localHeaderOffset?: number | undefined;
    readonly found: boolean;
  },
  ZipParseError
> =>
  Effect.gen(function* () {
    const extraView = new DataView(extra.buffer, extra.byteOffset, extra.byteLength);
    let pos = 0;

    while (pos + 4 <= extra.byteLength) {
      const headerId = extraView.getUint16(pos, true);
      const dataSize = extraView.getUint16(pos + 2, true);
      pos += 4;
      if (pos + dataSize > extra.byteLength) {
        return yield* Effect.fail(
          new ZipParseError({
            message: `Truncated extra field in Central Directory entry "${entryName}"`,
            offset,
            entryName,
          }),
        );
      }

      if (headerId === ZIP64_EXTRA_HEADER_ID) {
        const blockView = new DataView(extra.buffer, extra.byteOffset + pos, dataSize);
        let fieldPos = 0;
        let uncompressedSize: number | undefined;
        let compressedSize: number | undefined;
        let localHeaderOffset: number | undefined;

        if (needsUncompressed) {
          uncompressedSize = yield* readSafeUint64(blockView, fieldPos, "uncompressedSize");
          fieldPos += 8;
        }
        if (needsCompressed) {
          compressedSize = yield* readSafeUint64(blockView, fieldPos, "compressedSize");
          fieldPos += 8;
        }
        if (needsLocalHeaderOffset) {
          localHeaderOffset = yield* readSafeUint64(blockView, fieldPos, "localHeaderOffset");
        }

        return {
          uncompressedSize,
          compressedSize,
          localHeaderOffset,
          found: true,
        };
      }

      pos += dataSize;
    }

    return { found: false };
  });

const readEntryData = (
  bytes: Uint8Array,
  view: DataView,
  entry: ZipEntry,
  limits: Limits.ZipLimits,
  previouslyDecompressedBytes: number,
): Effect.Effect<
  Uint8Array,
  ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError
> =>
  Effect.gen(function* () {
    if (entry.isEncrypted) {
      return yield* Effect.fail(
        new ZipUnsupportedError({
          message: `Encrypted ZIP entries are not supported (${entry.name})`,
          feature: "encryption",
          entryName: entry.name,
        }),
      );
    }

    const lfhOffset = entry.localHeaderOffset;
    if (lfhOffset < 0 || lfhOffset + 30 > bytes.byteLength) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `Local File Header offset ${lfhOffset} out of bounds for "${entry.name}"`,
          offset: lfhOffset,
          entryName: entry.name,
        }),
      );
    }

    if (view.getUint32(lfhOffset, true) !== SIG_LOCAL_FILE_HEADER) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `Invalid Local File Header signature for "${entry.name}"`,
          offset: lfhOffset,
          entryName: entry.name,
        }),
      );
    }

    const lfhFlags = view.getUint16(lfhOffset + 6, true);
    if ((lfhFlags & FLAG_ENCRYPTED) !== 0) {
      return yield* Effect.fail(
        new ZipUnsupportedError({
          message: `Encrypted ZIP entries are not supported (${entry.name})`,
          feature: "encryption",
          entryName: entry.name,
        }),
      );
    }

    const lfhNameLen = view.getUint16(lfhOffset + 26, true);
    const lfhExtraLen = view.getUint16(lfhOffset + 28, true);
    const dataStart = lfhOffset + 30 + lfhNameLen + lfhExtraLen;
    const dataEnd = dataStart + entry.compressedSize;

    if (dataEnd > bytes.byteLength) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `Compressed data for "${entry.name}" extends past end of archive`,
          offset: dataStart,
          entryName: entry.name,
        }),
      );
    }

    // Pre-check declared sizes before decompressing (streaming limits are also enforced during inflate)
    yield* Limits.checkMaxEntryBytes(entry.uncompressedSize, limits, entry.name);
    yield* Limits.checkMaxTotalDecompressedBytes(
      previouslyDecompressedBytes + entry.uncompressedSize,
      limits,
      entry.name,
    );

    const compressedSlice = bytes.subarray(dataStart, dataEnd);
    const decompressed = yield* Codec.decompressData(compressedSlice, entry.compressionMethod, {
      limits,
      previouslyDecompressedBytes,
      entryName: entry.name,
    });

    if (decompressed.byteLength !== entry.uncompressedSize) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `Decompressed size mismatch for "${entry.name}": expected ${entry.uncompressedSize}, got ${decompressed.byteLength}`,
          offset: dataStart,
          entryName: entry.name,
        }),
      );
    }

    const actualCrc = crc32(decompressed);
    if (actualCrc !== entry.crc32) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `CRC-32 mismatch for "${entry.name}": expected 0x${entry.crc32.toString(16).padStart(8, "0")}, got 0x${actualCrc.toString(16).padStart(8, "0")}`,
          offset: dataStart,
          entryName: entry.name,
        }),
      );
    }

    return decompressed;
  });

export const openZip = (
  input: Uint8Array | ArrayBuffer,
  options?: OpenZipOptions,
): Effect.Effect<ZipArchive, ZipParseError | ZipLimitError | ZipPathError | ZipUnsupportedError> =>
  Effect.gen(function* () {
    const bytes = toUint8Array(input);
    const limits = yield* Limits.getLimits(options?.limits);

    yield* Limits.checkMaxBytes(bytes.byteLength, limits);

    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const eocd = yield* findAndParseEocd(bytes, view);

    yield* Limits.checkMaxEntries(eocd.totalEntries, limits);

    if (eocd.cdOffset < 0 || eocd.cdOffset + eocd.cdSize > bytes.byteLength) {
      return yield* Effect.fail(
        new ZipParseError({
          message: `Central Directory range [${eocd.cdOffset}, ${eocd.cdOffset + eocd.cdSize}) is out of bounds (${bytes.byteLength} bytes)`,
          offset: eocd.cdOffset,
        }),
      );
    }

    const entries: Array<ZipEntry> = [];
    const entryMap = new Map<string, ZipEntry>();
    let pos = eocd.cdOffset;
    const cdEnd = eocd.cdOffset + eocd.cdSize;

    for (let i = 0; i < eocd.totalEntries; i++) {
      if (pos + 46 > cdEnd) {
        return yield* Effect.fail(
          new ZipParseError({
            message: `Truncated Central Directory entry #${i}`,
            offset: pos,
          }),
        );
      }

      if (view.getUint32(pos, true) !== SIG_CENTRAL_DIRECTORY) {
        return yield* Effect.fail(
          new ZipParseError({
            message: `Invalid Central Directory signature at entry #${i}`,
            offset: pos,
          }),
        );
      }

      const versionMadeBy = view.getUint16(pos + 4, true);
      const flags = view.getUint16(pos + 8, true);
      const compressionMethod = view.getUint16(pos + 10, true);
      const dosTime = view.getUint16(pos + 12, true);
      const dosDate = view.getUint16(pos + 14, true);
      const entryCrc = view.getUint32(pos + 16, true);
      let compressedSize = view.getUint32(pos + 20, true);
      let uncompressedSize = view.getUint32(pos + 24, true);
      const nameLen = view.getUint16(pos + 28, true);
      const extraLen = view.getUint16(pos + 30, true);
      const commentLen = view.getUint16(pos + 32, true);
      const externalFileAttributes = view.getUint32(pos + 38, true);
      let localHeaderOffset = view.getUint32(pos + 42, true);

      const headerEnd = pos + 46 + nameLen + extraLen + commentLen;
      if (headerEnd > cdEnd) {
        return yield* Effect.fail(
          new ZipParseError({
            message: `Central Directory entry #${i} variable fields extend past Central Directory`,
            offset: pos,
          }),
        );
      }

      const isUtf8 = (flags & FLAG_UTF8) !== 0;
      const isEncrypted = (flags & FLAG_ENCRYPTED) !== 0;

      const nameBytes = bytes.subarray(pos + 46, pos + 46 + nameLen);
      const extraBytes = bytes.subarray(pos + 46 + nameLen, pos + 46 + nameLen + extraLen);
      const commentBytes = bytes.subarray(pos + 46 + nameLen + extraLen, headerEnd);

      const rawName = decodeZipString(nameBytes, isUtf8);
      const name = yield* Limits.sanitizeZipPath(rawName, limits);
      const comment = decodeZipString(commentBytes, isUtf8);

      const needsUncompressed = uncompressedSize === UINT32_MAX;
      const needsCompressed = compressedSize === UINT32_MAX;
      const needsLocalHeaderOffset = localHeaderOffset === UINT32_MAX;
      let entryIsZip64 = false;

      if (needsUncompressed || needsCompressed || needsLocalHeaderOffset) {
        const z64 = yield* parseZip64ExtraField(
          extraBytes,
          needsUncompressed,
          needsCompressed,
          needsLocalHeaderOffset,
          pos,
          name,
        );
        if (!z64.found) {
          return yield* Effect.fail(
            new ZipParseError({
              message: `Missing ZIP64 extra field for entry "${name}"`,
              offset: pos,
              entryName: name,
            }),
          );
        }
        if (z64.uncompressedSize !== undefined) {
          uncompressedSize = z64.uncompressedSize;
        }
        if (z64.compressedSize !== undefined) {
          compressedSize = z64.compressedSize;
        }
        if (z64.localHeaderOffset !== undefined) {
          localHeaderOffset = z64.localHeaderOffset;
        }
        entryIsZip64 = true;
      }

      const hostOs = versionMadeBy >>> 8;
      const unixMode = hostOs === 3 ? (externalFileAttributes >>> 16) & 0xffff : undefined;
      const isDirectory =
        name.endsWith("/") || (unixMode !== undefined && (unixMode & 0o170000) === 0o040000);

      const entry: ZipEntry = {
        name,
        rawName,
        comment,
        compressionMethod,
        compressedSize,
        uncompressedSize,
        crc32: entryCrc,
        flags,
        lastModified: decodeDosDateTime(dosTime, dosDate),
        isDirectory,
        isEncrypted,
        isUtf8,
        isZip64: entryIsZip64,
        localHeaderOffset,
        externalFileAttributes,
        unixMode,
      };

      entries.push(entry);
      entryMap.set(name, entry);
      pos = headerEnd;
    }

    const getEntry = (name: string): ZipEntry | undefined => entryMap.get(name);

    const readEntry = (
      name: string,
    ): Effect.Effect<
      Uint8Array,
      ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError
    > => {
      const entry = entryMap.get(name);
      if (entry === undefined) {
        return Effect.fail(
          new ZipParseError({
            message: `ZIP entry not found: "${name}"`,
            entryName: name,
          }),
        );
      }
      return readEntryData(bytes, view, entry, limits, 0);
    };

    const readEntryText = (
      name: string,
      encoding = "utf-8",
    ): Effect.Effect<
      string,
      ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError
    > =>
      readEntry(name).pipe(
        Effect.flatMap((data) =>
          Effect.try({
            try: () => new TextDecoder(encoding).decode(data),
            catch: (cause) =>
              new ZipParseError({
                message: `Failed to decode entry "${name}" as ${encoding}: ${cause instanceof Error ? cause.message : String(cause)}`,
                entryName: name,
                cause,
              }),
          }),
        ),
      );

    const extractAll = (): Effect.Effect<
      ReadonlyMap<string, Uint8Array>,
      ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError
    > =>
      Effect.gen(function* () {
        const result = new Map<string, Uint8Array>();
        let totalDecompressed = 0;

        for (const entry of entries) {
          if (entry.isDirectory) {
            continue;
          }
          const data = yield* readEntryData(bytes, view, entry, limits, totalDecompressed);
          totalDecompressed += data.byteLength;
          result.set(entry.name, data);
        }

        return result;
      });

    return {
      entries,
      comment: eocd.comment,
      isZip64: eocd.isZip64,
      getEntry,
      readEntry,
      readEntryText,
      extractAll,
    };
  });

export interface ZipStreamEntry {
  readonly name: string;
  readonly rawName: string;
  readonly isDirectory: boolean;
  readonly method: Zip.Method;
  readonly lastModified: Date;
  readonly size: number;
  readonly data: Uint8Array;
}

const mapZipError = (
  err: Zip.ZipError,
): ZipParseError | ZipCompressionError | ZipUnsupportedError => {
  if (err.kind === "Unsupported") {
    return new ZipUnsupportedError({ message: err.message, feature: "zip-feature" });
  }
  if (err.kind === "InvalidData") {
    return new ZipCompressionError({ message: err.message, cause: err });
  }
  return new ZipParseError({ message: err.message, cause: err });
};

const parseZipStreamImpl = <E, R>(
  stream: Stream.Stream<Uint8Array, E, R>,
  options?: OpenZipOptions,
): Stream.Stream<
  ZipStreamEntry,
  E | ZipParseError | ZipCompressionError | ZipLimitError | ZipPathError | ZipUnsupportedError,
  R
> =>
  Stream.unwrap(
    Effect.map(Limits.getLimits(options?.limits), (limits) => {
      let totalInputBytes = 0;
      let entryCount = 0;
      let totalDecompressedBytes = 0;

      const boundedInput = stream.pipe(
        Stream.mapEffect((chunk) => {
          totalInputBytes += chunk.byteLength;
          return Limits.checkMaxBytes(totalInputBytes, limits).pipe(Effect.as(chunk));
        }),
      );

      return boundedInput.pipe(
        Stream.pipeThroughChannel(Zip.decode()),
        Stream.mapError(
          (err): E | ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError =>
            Zip.isZipError(err) ? mapZipError(err) : err,
        ),
        Stream.mapEffect((entry) =>
          Effect.gen(function* () {
            entryCount += 1;
            yield* Limits.checkMaxEntries(entryCount, limits);

            const rawName = entry.header.path;
            const isDirectory = entry.header.type === "Directory" || rawName.endsWith("/");
            const sanitized = yield* Limits.sanitizeZipPath(rawName, limits);
            const name = isDirectory && !sanitized.endsWith("/") ? `${sanitized}/` : sanitized;

            if (entry.header.size !== undefined) {
              yield* Limits.checkMaxEntryBytes(entry.header.size, limits, name);
            }

            const data = yield* StreamAdapter.collectBytes(entry.body, limits.maxEntryBytes).pipe(
              Effect.mapError(
                (
                  err,
                ): E | ZipParseError | ZipCompressionError | ZipLimitError | ZipUnsupportedError =>
                  Zip.isZipError(err) ? mapZipError(err) : err,
              ),
            );

            totalDecompressedBytes += data.byteLength;
            yield* Limits.checkMaxTotalDecompressedBytes(totalDecompressedBytes, limits, name);

            return {
              name,
              rawName,
              isDirectory,
              method: entry.header.method,
              lastModified: entry.header.mtime,
              size: data.byteLength,
              data,
            } satisfies ZipStreamEntry;
          }),
        ),
      );
    }),
  );

export const parseZipStream: {
  (
    options?: OpenZipOptions,
  ): <E, R>(
    self: Stream.Stream<Uint8Array, E, R>,
  ) => Stream.Stream<
    ZipStreamEntry,
    E | ZipParseError | ZipCompressionError | ZipLimitError | ZipPathError | ZipUnsupportedError,
    R
  >;
  <E, R>(
    self: Stream.Stream<Uint8Array, E, R>,
    options?: OpenZipOptions,
  ): Stream.Stream<
    ZipStreamEntry,
    E | ZipParseError | ZipCompressionError | ZipLimitError | ZipPathError | ZipUnsupportedError,
    R
  >;
} = Fn.dual((args) => Stream.isStream(args[0]), parseZipStreamImpl);
