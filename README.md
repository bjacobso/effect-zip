# effect-zip

Effect-native ZIP and ZIP64 archive reader, writer, and pull-driven streaming engine with built-in Zip Slip protection and streaming zip-bomb limits.

## Features

- **Effect v4 native**: Typed `Data.TaggedError` failures (`ZipParseError`, `ZipCompressionError`, `ZipLimitError`, `ZipPathError`, `ZipUnsupportedError`), `Context.Service` resource limits, and `Stream.Stream<Uint8Array>` streaming APIs.
- **100% browser-safe core**: Zero runtime dependencies and zero Node built-ins or `Buffer` usage outside `effect-zip/node`. Uses standard Web `CompressionStream("deflate-raw")` / `DecompressionStream("deflate-raw")` and `Uint8Array` / `DataView`.
- **ZIP & ZIP64**: Full support for EOCD, ZIP64 EOCD & Locator, Central Directory, Local File Headers, Data Descriptors (bit 3), UTF-8 filenames (bit 11), DOS timestamps, Unix modes, and archive/entry comments.
- **Security by default**:
  - **Zip Slip protection** rejects parent traversal (`../`), absolute paths, drive letters, and NUL bytes with `ZipPathError`, plus path-confinement checks on filesystem extraction.
  - **Streaming zip-bomb protection** aborts decompression immediately when `maxEntryBytes`, `maxTotalDecompressedBytes`, or `maxInflationRatio` is exceeded.
- **Pull-driven streaming**: `createZipStream` emits valid ZIP archives incrementally with backpressure and Data Descriptors, with adapters for Web `ReadableStream` and Node `Readable`.

## Installation

```bash
pnpm add effect-zip effect
```

## Quickstart

```ts
import { Effect } from "effect";
import { createZip, openZip } from "effect-zip";

const program = Effect.gen(function* () {
  const archiveBytes = yield* createZip(
    [
      { name: "hello.txt", data: "Hello, effect-zip!" },
      { name: "nested/data.json", data: JSON.stringify({ ok: true }), compression: "deflate" },
    ],
    { comment: "Created with effect-zip" },
  );

  const archive = yield* openZip(archiveBytes);
  const text = yield* archive.readEntryText("hello.txt");
  return { text, comment: archive.comment, count: archive.entries.length };
});

const result = await Effect.runPromise(program);
```

## Resource Limits

Configure security limits per call or via `ZipLimitsService` / `withLimits`:

```ts
import { Effect } from "effect";
import { Limits, openZip } from "effect-zip";

const safeRead = (bytes: Uint8Array) =>
  openZip(bytes).pipe(
    Limits.withLimits({
      maxEntries: 1_000,
      maxEntryBytes: 10 * 1024 * 1024,
      maxTotalDecompressedBytes: 50 * 1024 * 1024,
      maxInflationRatio: 50,
    }),
  );
```

## Streaming

```ts
import { Effect, Stream } from "effect";
import { StreamAdapter, createZipStream } from "effect-zip";

const zipStream = createZipStream([
  { name: "a.txt", data: "alpha" },
  { name: "b.txt", data: Stream.make(new TextEncoder().encode("beta")) },
]);

const webReadable = StreamAdapter.toReadableStream(zipStream);
```

## Node.js Helpers (`effect-zip/node`)

```ts
import { Effect } from "effect";
import { extractZipToDir, readZipFile, writeZipFile, zipDir } from "effect-zip/node";
```

## License

MIT
