---
"effect-zip": patch
---

Honor Effect's built-in `FileSystem` and `Path` services across all `effect-zip/node` helpers (`extractZipToDir`, `zipDir`, `readZipFile`, `writeZipFile`) when provided in context, with zero-requirement fallback to Node `fs`/`path`.
