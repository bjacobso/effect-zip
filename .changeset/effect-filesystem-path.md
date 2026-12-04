---
"effect-zip": minor
---

Wrap `effect/encoding`'s `Zip` (`Zip.encode` / `Zip.decode`) underneath `effect-zip`'s DSL, add streaming `parseZipStream` with full `ZipLimits` (Zip Slip, max entries, max entry/total bytes), and honor Effect's built-in `FileSystem` and `Path` services across all `effect-zip/node` helpers.
