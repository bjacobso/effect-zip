import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { Effect, Result, Stream } from "effect";
import { describe, expect, it } from "vitest";
import {
  Crc32,
  Diagnostic,
  StreamAdapter,
  createZip,
  createZipStream,
  openZip,
  parseZipStream,
} from "../src/index.js";
import {
  extractZipToDir,
  fromNodeReadable,
  readZipFile,
  toNodeReadable,
  writeZipFile,
  zipDir,
} from "../src/node.js";

const textEncoder = new TextEncoder();

describe("createZipStream and stream adapters", () => {
  it("streams a byte-valid ZIP (Store + Deflate + Stream data + dirs) readable by openZip", async () => {
    const streamedPayload = Stream.make(
      textEncoder.encode("chunk-1-"),
      textEncoder.encode("chunk-2-"),
      textEncoder.encode("chunk-3-".repeat(20)),
    );

    const zipBytes = await Effect.runPromise(
      StreamAdapter.collectBytes(
        createZipStream(
          [
            { name: "dir/", isDirectory: true },
            { name: "dir/stored.txt", data: "stored stream entry", compression: "store" },
            { name: "dir/deflated.txt", data: streamedPayload, compression: "deflate" },
          ],
          { comment: "streamed archive", chunkSize: 32 },
        ),
      ),
    );

    const archive = await Effect.runPromise(openZip(zipBytes));
    expect(archive.comment).toBe("streamed archive");
    expect(archive.entries).toHaveLength(3);
    expect(archive.getEntry("dir/")!.isDirectory).toBe(true);
    expect(await Effect.runPromise(archive.readEntryText("dir/stored.txt"))).toBe(
      "stored stream entry",
    );
    expect(await Effect.runPromise(archive.readEntryText("dir/deflated.txt"))).toBe(
      `chunk-1-chunk-2-${"chunk-3-".repeat(20)}`,
    );
  });

  it("supports lazy backpressure and early interruption without consuming remaining entries", async () => {
    let entriesYielded = 0;
    function* lazyEntries() {
      for (let i = 0; i < 100; i++) {
        entriesYielded += 1;
        yield {
          name: `file-${i}.bin`,
          data: new Uint8Array(1024).fill(i & 0xff),
          compression: "store" as const,
        };
      }
    }

    const firstTwoChunks = await Effect.runPromise(
      createZipStream(lazyEntries(), { chunkSize: 128 }).pipe(Stream.take(2), Stream.runCollect),
    );

    expect(Array.from(firstTwoChunks).length).toBe(2);
    expect(entriesYielded).toBeLessThan(5);
  });

  it("round-trips through Web ReadableStream and Node Readable adapters", async () => {
    const zipStream = createZipStream(
      [
        { name: "web.txt", data: "via web readable stream", compression: "deflate" },
        { name: "node.txt", data: "via node readable stream", compression: "store" },
      ],
      { chunkSize: 16 },
    );

    // Web ReadableStream round-trip
    const webReadable = StreamAdapter.toReadableStream(zipStream);
    const fromWeb = await Effect.runPromise(
      StreamAdapter.collectBytes(StreamAdapter.fromReadableStream(webReadable)),
    );
    const webArchive = await Effect.runPromise(openZip(fromWeb));
    expect(await Effect.runPromise(webArchive.readEntryText("web.txt"))).toBe(
      "via web readable stream",
    );

    // Node Readable round-trip
    const nodeReadable = toNodeReadable(
      createZipStream(
        [
          { name: "web.txt", data: "via web readable stream", compression: "deflate" },
          { name: "node.txt", data: "via node readable stream", compression: "store" },
        ],
        { chunkSize: 16 },
      ),
    );
    const fromNode = await Effect.runPromise(
      StreamAdapter.collectBytes(fromNodeReadable(nodeReadable)),
    );
    const nodeArchive = await Effect.runPromise(openZip(fromNode));
    expect(await Effect.runPromise(nodeArchive.readEntryText("node.txt"))).toBe(
      "via node readable stream",
    );
  });
});

describe("Node filesystem helpers", () => {
  it("round-trips zipDir, writeZipFile, readZipFile, and extractZipToDir", async () => {
    const tmpBase = await fs.mkdtemp(path.join(os.tmpdir(), "effect-zip-test-"));
    try {
      const srcDir = path.join(tmpBase, "src");
      const outDir = path.join(tmpBase, "out");
      const archivePath = path.join(tmpBase, "bundle.zip");

      await fs.mkdir(path.join(srcDir, "nested", "empty-dir"), { recursive: true });
      await fs.writeFile(path.join(srcDir, "root.txt"), "root content", "utf8");
      await fs.writeFile(
        path.join(srcDir, "nested", "data.json"),
        JSON.stringify({ hello: "world" }),
        "utf8",
      );

      const zipBytes = await Effect.runPromise(zipDir(srcDir));
      await Effect.runPromise(writeZipFile(archivePath, zipBytes));
      const readBack = await Effect.runPromise(readZipFile(archivePath));
      const extracted = await Effect.runPromise(extractZipToDir(readBack, outDir));

      expect(extracted).toContain("root.txt");
      expect(extracted).toContain("nested/data.json");
      expect(extracted).toContain("nested/empty-dir/");

      expect(await fs.readFile(path.join(outDir, "root.txt"), "utf8")).toBe("root content");
      expect(await fs.readFile(path.join(outDir, "nested", "data.json"), "utf8")).toBe(
        JSON.stringify({ hello: "world" }),
      );
      const emptyDirStat = await fs.stat(path.join(outDir, "nested", "empty-dir"));
      expect(emptyDirStat.isDirectory()).toBe(true);
    } finally {
      await fs.rm(tmpBase, { recursive: true, force: true });
    }
  });

  it("blocks Zip Slip escapes in extractZipToDir and writes nothing outside targetDir", async () => {
    const tmpBase = await fs.mkdtemp(path.join(os.tmpdir(), "effect-zip-slip-"));
    try {
      const targetDir = path.join(tmpBase, "safe-target");
      const escapedFile = path.join(tmpBase, "escaped.txt");

      const rawPath = "../escaped.txt";
      const nameBytes = textEncoder.encode(rawPath);
      const payload = textEncoder.encode("should not be written");
      const crc = Crc32.crc32(payload);

      const lfh = new Uint8Array(30 + nameBytes.byteLength);
      const lfhView = new DataView(lfh.buffer);
      lfhView.setUint32(0, 0x04034b50, true);
      lfhView.setUint16(4, 20, true);
      lfhView.setUint16(6, 0x0800, true);
      lfhView.setUint32(14, crc, true);
      lfhView.setUint32(18, payload.byteLength, true);
      lfhView.setUint32(22, payload.byteLength, true);
      lfhView.setUint16(26, nameBytes.byteLength, true);
      lfh.set(nameBytes, 30);

      const cdOffset = lfh.byteLength + payload.byteLength;
      const cdh = new Uint8Array(46 + nameBytes.byteLength);
      const cdhView = new DataView(cdh.buffer);
      cdhView.setUint32(0, 0x02014b50, true);
      cdhView.setUint16(4, 20, true);
      cdhView.setUint16(6, 20, true);
      cdhView.setUint16(8, 0x0800, true);
      cdhView.setUint32(16, crc, true);
      cdhView.setUint32(20, payload.byteLength, true);
      cdhView.setUint32(24, payload.byteLength, true);
      cdhView.setUint16(28, nameBytes.byteLength, true);
      cdh.set(nameBytes, 46);

      const eocd = new Uint8Array(22);
      const eocdView = new DataView(eocd.buffer);
      eocdView.setUint32(0, 0x06054b50, true);
      eocdView.setUint16(8, 1, true);
      eocdView.setUint16(10, 1, true);
      eocdView.setUint32(12, cdh.byteLength, true);
      eocdView.setUint32(16, cdOffset, true);

      const maliciousZip = new Uint8Array(cdOffset + cdh.byteLength + eocd.byteLength);
      maliciousZip.set(lfh, 0);
      maliciousZip.set(payload, lfh.byteLength);
      maliciousZip.set(cdh, cdOffset);
      maliciousZip.set(eocd, cdOffset + cdh.byteLength);

      const result = await Effect.runPromise(
        Effect.result(extractZipToDir(maliciousZip, targetDir)),
      );
      expect(Result.isFailure(result)).toBe(true);
      if (Result.isFailure(result)) {
        expect(result.failure).toBeInstanceOf(Diagnostic.ZipPathError);
        expect(result.failure._tag).toBe("ZipPathError");
      }

      await expect(fs.stat(escapedFile)).rejects.toThrow();
    } finally {
      await fs.rm(tmpBase, { recursive: true, force: true });
    }
  });

  it("streams createZip -> parseZipStream via effect/encoding Zip with limits enforced", async () => {
    const zipBytes = await Effect.runPromise(
      createZip([
        { name: "docs/", isDirectory: true },
        { name: "docs/readme.txt", data: "Hello streaming zip!", compression: "deflate" },
        { name: "raw.txt", data: "stored bytes", compression: "store" },
      ]),
    );

    const chunks: Array<Uint8Array> = [];
    for (let i = 0; i < zipBytes.byteLength; i += 17) {
      chunks.push(zipBytes.subarray(i, Math.min(i + 17, zipBytes.byteLength)));
    }

    const decoded = await Effect.runPromise(
      Stream.fromIterable(chunks).pipe(parseZipStream(), Stream.runCollect),
    );
    const list = Array.from(decoded);
    expect(list.map((e) => e.name)).toEqual(["docs/", "docs/readme.txt", "raw.txt"]);
    expect(new TextDecoder().decode(list[1]!.data)).toBe("Hello streaming zip!");
    expect(new TextDecoder().decode(list[2]!.data)).toBe("stored bytes");

    const limitResult = await Effect.runPromise(
      Stream.make(zipBytes).pipe(
        parseZipStream({ limits: { maxEntryBytes: 5 } }),
        Stream.runCollect,
        Effect.result,
      ),
    );
    expect(Result.isFailure(limitResult)).toBe(true);
    if (Result.isFailure(limitResult)) {
      expect(limitResult.failure).toBeInstanceOf(Diagnostic.ZipLimitError);
    }
  });
});
