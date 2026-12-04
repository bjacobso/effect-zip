import { Effect, Result } from "effect";
import { describe, expect, it } from "vitest";
import { Crc32, Diagnostic, Limits, createZip, openZip } from "../src/index.js";

const textEncoder = new TextEncoder();

const forgeZipWithRawPath = (rawPath: string, payload: Uint8Array): Uint8Array => {
  const nameBytes = textEncoder.encode(rawPath);
  const crc = Crc32.crc32(payload);
  const lfh = new Uint8Array(30 + nameBytes.byteLength);
  const lfhView = new DataView(lfh.buffer);
  lfhView.setUint32(0, 0x04034b50, true);
  lfhView.setUint16(4, 20, true);
  lfhView.setUint16(6, 0x0800, true);
  lfhView.setUint16(8, 0, true); // store
  lfhView.setUint32(14, crc, true);
  lfhView.setUint32(18, payload.byteLength, true);
  lfhView.setUint32(22, payload.byteLength, true);
  lfhView.setUint16(26, nameBytes.byteLength, true);
  lfh.set(nameBytes, 30);

  const cdOffset = lfh.byteLength + payload.byteLength;
  const cdh = new Uint8Array(46 + nameBytes.byteLength);
  const cdhView = new DataView(cdh.buffer);
  cdhView.setUint32(0, 0x02014b50, true);
  cdhView.setUint16(4, (3 << 8) | 20, true);
  cdhView.setUint16(6, 20, true);
  cdhView.setUint16(8, 0x0800, true);
  cdhView.setUint16(10, 0, true);
  cdhView.setUint32(16, crc, true);
  cdhView.setUint32(20, payload.byteLength, true);
  cdhView.setUint32(24, payload.byteLength, true);
  cdhView.setUint16(28, nameBytes.byteLength, true);
  cdhView.setUint32(42, 0, true);
  cdh.set(nameBytes, 46);

  const eocd = new Uint8Array(22);
  const eocdView = new DataView(eocd.buffer);
  eocdView.setUint32(0, 0x06054b50, true);
  eocdView.setUint16(8, 1, true);
  eocdView.setUint16(10, 1, true);
  eocdView.setUint32(12, cdh.byteLength, true);
  eocdView.setUint32(16, cdOffset, true);

  const out = new Uint8Array(cdOffset + cdh.byteLength + eocd.byteLength);
  out.set(lfh, 0);
  out.set(payload, lfh.byteLength);
  out.set(cdh, cdOffset);
  out.set(eocd, cdOffset + cdh.byteLength);
  return out;
};

describe("Crc32", () => {
  it("computes IEEE 802.3 CRC-32 for standard check vector both single-shot and incremental", () => {
    const input = textEncoder.encode("123456789");
    expect(Crc32.crc32(input)).toBe(0xcbf43926);

    const hasher = Crc32.createCrc32();
    hasher.update(input.subarray(0, 4)).update(input.subarray(4));
    expect(hasher.digest()).toBe(0xcbf43926);

    hasher.reset();
    expect(hasher.digest()).toBe(0);
  });
});

describe("ZIP round-trips", () => {
  it("round-trips Store, Deflate, UTF-8 paths, nested dirs, empty files, comments, and Unix modes", async () => {
    const fixedDate = new Date(Date.UTC(2026, 5, 15, 14, 30, 12));
    const zipBytes = await Effect.runPromise(
      createZip(
        [
          {
            name: "hello.txt",
            data: "Hello, effect-zip!",
            compression: "store",
            comment: "stored greeting",
            lastModified: fixedDate,
            unixMode: 0o100644,
          },
          {
            name: "nested/dir/",
            isDirectory: true,
            lastModified: fixedDate,
            unixMode: 0o040755,
          },
          {
            name: "nested/dir/script.sh",
            data: "#!/bin/sh\necho 'hello world'\n".repeat(50),
            compression: "deflate",
            comment: "executable script",
            lastModified: fixedDate,
            unixMode: 0o100755,
          },
          {
            name: "unicode/日本語-🚀.txt",
            data: "UTF-8 content: こんにちは 🎉",
            compression: "deflate",
            lastModified: fixedDate,
          },
          {
            name: "empty.txt",
            data: new Uint8Array(0),
            lastModified: fixedDate,
          },
        ],
        { comment: "Archive level comment ✨" },
      ),
    );

    const archive = await Effect.runPromise(openZip(zipBytes));
    expect(archive.comment).toBe("Archive level comment ✨");
    expect(archive.isZip64).toBe(false);
    expect(archive.entries).toHaveLength(5);

    const helloEntry = archive.getEntry("hello.txt");
    expect(helloEntry).toBeDefined();
    expect(helloEntry!.compressionMethod).toBe(0);
    expect(helloEntry!.comment).toBe("stored greeting");
    expect(helloEntry!.unixMode).toBe(0o100644);
    expect(helloEntry!.lastModified.toISOString()).toBe(fixedDate.toISOString());

    const dirEntry = archive.getEntry("nested/dir/");
    expect(dirEntry).toBeDefined();
    expect(dirEntry!.isDirectory).toBe(true);
    expect(dirEntry!.unixMode).toBe(0o040755);

    const scriptEntry = archive.getEntry("nested/dir/script.sh");
    expect(scriptEntry).toBeDefined();
    expect(scriptEntry!.compressionMethod).toBe(8);
    expect(scriptEntry!.compressedSize).toBeLessThan(scriptEntry!.uncompressedSize);
    expect(scriptEntry!.unixMode).toBe(0o100755);

    expect(await Effect.runPromise(archive.readEntryText("hello.txt"))).toBe("Hello, effect-zip!");
    expect(await Effect.runPromise(archive.readEntryText("nested/dir/script.sh"))).toBe(
      "#!/bin/sh\necho 'hello world'\n".repeat(50),
    );
    expect(await Effect.runPromise(archive.readEntryText("unicode/日本語-🚀.txt"))).toBe(
      "UTF-8 content: こんにちは 🎉",
    );
    expect((await Effect.runPromise(archive.readEntry("empty.txt"))).byteLength).toBe(0);

    const all = await Effect.runPromise(archive.extractAll());
    expect(all.size).toBe(4); // directories excluded from file map
    expect(new TextDecoder().decode(all.get("hello.txt")!)).toBe("Hello, effect-zip!");

    // Also verify ArrayBuffer input works identically
    const bufferCopy: ArrayBuffer = zipBytes.slice().buffer;
    const fromBuf = await Effect.runPromise(openZip(bufferCopy));
    expect(fromBuf.entries).toHaveLength(5);
  });

  it("writes and parses ZIP64 EOCD, Locator, and extra fields", async () => {
    const zipBytes = await Effect.runPromise(
      createZip(
        [
          { name: "z64-store.bin", data: new Uint8Array([1, 2, 3, 4, 5]), compression: "store" },
          { name: "z64-deflate.txt", data: "ZIP64 payload ".repeat(100), compression: "deflate" },
        ],
        { forceZip64: true, comment: "ZIP64 archive" },
      ),
    );

    const archive = await Effect.runPromise(openZip(zipBytes));
    expect(archive.isZip64).toBe(true);
    expect(archive.comment).toBe("ZIP64 archive");
    expect(archive.entries).toHaveLength(2);
    expect(archive.getEntry("z64-store.bin")!.isZip64).toBe(true);
    expect(archive.getEntry("z64-deflate.txt")!.isZip64).toBe(true);

    expect(Array.from(await Effect.runPromise(archive.readEntry("z64-store.bin")))).toEqual([
      1, 2, 3, 4, 5,
    ]);
    expect(await Effect.runPromise(archive.readEntryText("z64-deflate.txt"))).toBe(
      "ZIP64 payload ".repeat(100),
    );
  });
});

describe("ZIP error handling and security", () => {
  it("fails with ZipParseError on CRC-32 corruption", async () => {
    const zipBytes = await Effect.runPromise(
      createZip([{ name: "data.txt", data: "integrity check", compression: "store" }]),
    );
    const corrupted = zipBytes.slice();
    const view = new DataView(corrupted.buffer, corrupted.byteOffset, corrupted.byteLength);
    // Flip a byte inside the stored payload right after LFH (30 + nameLen + extraLen)
    const payloadOffset = 30 + view.getUint16(26, true) + view.getUint16(28, true);
    corrupted[payloadOffset] = corrupted[payloadOffset]! ^ 0xff;

    const result = await Effect.runPromise(
      Effect.result(
        openZip(corrupted).pipe(Effect.flatMap((archive) => archive.readEntry("data.txt"))),
      ),
    );
    expect(Result.isFailure(result)).toBe(true);
    if (Result.isFailure(result)) {
      expect(result.failure).toBeInstanceOf(Diagnostic.ZipParseError);
      expect(result.failure._tag).toBe("ZipParseError");
      expect(result.failure.message).toContain("CRC-32 mismatch");
    }
  });

  it("fails with ZipUnsupportedError on encrypted entries", async () => {
    const zipBytes = await Effect.runPromise(
      createZip([{ name: "secret.txt", data: "top secret", compression: "store" }]),
    );
    const encrypted = zipBytes.slice();
    const view = new DataView(encrypted.buffer);
    // Set bit 0 (encrypted) in LFH flags (offset 6) and CDH flags
    view.setUint16(6, view.getUint16(6, true) | 0x0001, true);
    const cdOffset = view.getUint32(encrypted.byteLength - 6, true);
    view.setUint16(cdOffset + 8, view.getUint16(cdOffset + 8, true) | 0x0001, true);

    const result = await Effect.runPromise(
      Effect.result(
        openZip(encrypted).pipe(Effect.flatMap((archive) => archive.readEntry("secret.txt"))),
      ),
    );
    expect(Result.isFailure(result)).toBe(true);
    if (Result.isFailure(result)) {
      expect(result.failure).toBeInstanceOf(Diagnostic.ZipUnsupportedError);
      expect(result.failure._tag).toBe("ZipUnsupportedError");
    }
  });

  it("fails with ZipUnsupportedError on unsupported compression methods", async () => {
    const zipBytes = await Effect.runPromise(
      createZip([{ name: "bzip.bin", data: "data", compression: "store" }]),
    );
    const modified = zipBytes.slice();
    const view = new DataView(modified.buffer);
    const cdOffset = view.getUint32(modified.byteLength - 6, true);
    view.setUint16(cdOffset + 10, 12, true); // bzip2

    const result = await Effect.runPromise(
      Effect.result(
        openZip(modified).pipe(Effect.flatMap((archive) => archive.readEntry("bzip.bin"))),
      ),
    );
    expect(Result.isFailure(result)).toBe(true);
    if (Result.isFailure(result)) {
      expect(result.failure).toBeInstanceOf(Diagnostic.ZipUnsupportedError);
      expect(result.failure._tag).toBe("ZipUnsupportedError");
    }
  });

  it("rejects Zip Slip paths with ZipPathError", async () => {
    const badPaths = ["../evil.txt", "/etc/passwd", "a/../../b", "C:\\evil.txt", "bad\0name.txt"];
    for (const badPath of badPaths) {
      const forged = forgeZipWithRawPath(badPath, textEncoder.encode("pwned"));
      const result = await Effect.runPromise(Effect.result(openZip(forged)));
      expect(Result.isFailure(result), `expected failure for ${badPath}`).toBe(true);
      if (Result.isFailure(result)) {
        expect(result.failure).toBeInstanceOf(Diagnostic.ZipPathError);
        expect(result.failure._tag).toBe("ZipPathError");
      }
    }
  });

  it("aborts zip-bomb decompression on maxEntryBytes and maxInflationRatio", async () => {
    // 1 MiB of zeroes compresses to ~1 KiB (~1000x inflation ratio)
    const bombPayload = new Uint8Array(1024 * 1024);
    const zipBytes = await Effect.runPromise(
      createZip([{ name: "bomb.bin", data: bombPayload, compression: "deflate" }]),
    );

    // 1. Default maxInflationRatio (100) should reject ~1000x bomb
    const ratioResult = await Effect.runPromise(
      Effect.result(
        openZip(zipBytes).pipe(Effect.flatMap((archive) => archive.readEntry("bomb.bin"))),
      ),
    );
    expect(Result.isFailure(ratioResult)).toBe(true);
    if (Result.isFailure(ratioResult)) {
      expect(ratioResult.failure).toBeInstanceOf(Diagnostic.ZipLimitError);
      expect(ratioResult.failure._tag).toBe("ZipLimitError");
      if (ratioResult.failure._tag === "ZipLimitError") {
        expect(ratioResult.failure.limit).toBe("maxInflationRatio");
      }
    }

    // 2. maxEntryBytes override via ZipLimitsService layer
    const entryBytesResult = await Effect.runPromise(
      Effect.result(
        openZip(zipBytes).pipe(
          Effect.flatMap((archive) => archive.readEntry("bomb.bin")),
          Effect.provide(
            Limits.ZipLimitsService.layer({
              maxEntryBytes: 64 * 1024,
              maxInflationRatio: 10_000,
            }),
          ),
        ),
      ),
    );
    expect(Result.isFailure(entryBytesResult)).toBe(true);
    if (Result.isFailure(entryBytesResult)) {
      expect(entryBytesResult.failure).toBeInstanceOf(Diagnostic.ZipLimitError);
      if (entryBytesResult.failure._tag === "ZipLimitError") {
        expect(entryBytesResult.failure.limit).toBe("maxEntryBytes");
      }
    }

    // 3. Relaxed limits via withLimits succeed
    const ok = await Effect.runPromise(
      openZip(zipBytes).pipe(
        Effect.flatMap((archive) => archive.readEntry("bomb.bin")),
        Limits.withLimits({ maxInflationRatio: 5_000 }),
      ),
    );
    expect(ok.byteLength).toBe(1024 * 1024);
  });

  it("enforces maxEntries via ZipLimitsService", async () => {
    const zipBytes = await Effect.runPromise(
      createZip([
        { name: "a.txt", data: "a" },
        { name: "b.txt", data: "b" },
        { name: "c.txt", data: "c" },
      ]),
    );

    const result = await Effect.runPromise(
      Effect.result(openZip(zipBytes).pipe(Limits.withLimits({ maxEntries: 2 }))),
    );
    expect(Result.isFailure(result)).toBe(true);
    if (Result.isFailure(result)) {
      expect(result.failure).toBeInstanceOf(Diagnostic.ZipLimitError);
      if (result.failure._tag === "ZipLimitError") {
        expect(result.failure.limit).toBe("maxEntries");
      }
    }
  });
});
