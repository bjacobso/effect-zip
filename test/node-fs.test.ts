import { ByteSize, Effect, FileSystem, Layer, Option, Path } from "effect";
import { describe, expect, it } from "vitest";
import { createZip, openZip } from "../src/index.js";
import { extractZipToDir, zipDir } from "../src/node.js";

const makeInMemoryFs = () => {
  const dirs = new Set<string>(["/"]);
  const files = new Map<string, Uint8Array>();

  const layer = FileSystem.layerNoop({
    makeDirectory: (dirPath) =>
      Effect.sync(() => {
        const parts = dirPath.split("/").filter(Boolean);
        let cur = "";
        for (const p of parts) {
          cur += `/${p}`;
          dirs.add(cur);
        }
      }),
    writeFile: (filePath, data) =>
      Effect.sync(() => {
        files.set(filePath, new Uint8Array(data));
      }),
    readFile: (filePath) =>
      Effect.sync(() => {
        const data = files.get(filePath);
        if (!data) throw new Error(`ENOENT: ${filePath}`);
        return data;
      }),
    readDirectory: (dirPath) =>
      Effect.sync(() => {
        const prefix = dirPath === "/" ? "/" : `${dirPath}/`;
        const names = new Set<string>();
        for (const d of dirs) {
          if (d.startsWith(prefix)) {
            const rest = d.slice(prefix.length);
            if (rest && !rest.includes("/")) names.add(rest);
          }
        }
        for (const f of files.keys()) {
          if (f.startsWith(prefix)) {
            const rest = f.slice(prefix.length);
            if (rest && !rest.includes("/")) names.add(rest);
          }
        }
        return [...names];
      }),
    stat: (targetPath) =>
      Effect.sync(() => {
        const isDir = dirs.has(targetPath);
        const isFile = files.has(targetPath);
        if (!isDir && !isFile) throw new Error(`ENOENT: ${targetPath}`);
        return {
          type: isDir ? "Directory" : "File",
          mtime: Option.some(new Date("2026-01-01T00:00:00Z")),
          atime: Option.none(),
          birthtime: Option.none(),
          dev: 0n,
          ino: Option.none(),
          mode: isDir ? 0o755 : 0o644,
          nlink: Option.none(),
          uid: Option.none(),
          gid: Option.none(),
          rdev: Option.none(),
          size: ByteSize.bytes(isFile ? files.get(targetPath)!.byteLength : 0),
          blksize: Option.none(),
          blocks: Option.none(),
        };
      }),
    lstat: (targetPath) =>
      Effect.sync(() => {
        const isDir = dirs.has(targetPath);
        const isFile = files.has(targetPath);
        if (!isDir && !isFile) throw new Error(`ENOENT: ${targetPath}`);
        return {
          type: isDir ? "Directory" : "File",
          mtime: Option.some(new Date("2026-01-01T00:00:00Z")),
          atime: Option.none(),
          birthtime: Option.none(),
          dev: 0n,
          ino: Option.none(),
          mode: isDir ? 0o755 : 0o644,
          nlink: Option.none(),
          uid: Option.none(),
          gid: Option.none(),
          rdev: Option.none(),
          size: ByteSize.bytes(isFile ? files.get(targetPath)!.byteLength : 0),
          blksize: Option.none(),
          blocks: Option.none(),
        };
      }),
  });

  return { dirs, files, layer: Layer.merge(layer, Path.layer) };
};

describe("effect-zip/node Effect FileSystem & Path integration", () => {
  it("extractZipToDir and zipDir honor injected FileSystem and Path services without disk I/O", async () => {
    const mem = makeInMemoryFs();
    const archiveBytes = await Effect.runPromise(
      createZip([
        { name: "hello.txt", data: new TextEncoder().encode("hello effect") },
        { name: "nested/data.txt", data: new TextEncoder().encode("nested") },
        { name: "empty/", isDirectory: true },
      ]),
    );

    const extracted = await Effect.runPromise(
      extractZipToDir(archiveBytes, "/virtual/out").pipe(Effect.provide(mem.layer)),
    );
    expect(extracted).toEqual(["hello.txt", "nested/data.txt", "empty/"]);
    expect(new TextDecoder().decode(mem.files.get("/virtual/out/hello.txt"))).toBe("hello effect");
    expect(mem.dirs.has("/virtual/out/empty")).toBe(true);

    const repacked = await Effect.runPromise(
      zipDir("/virtual/out").pipe(Effect.provide(mem.layer)),
    );
    const opened = await Effect.runPromise(openZip(repacked));
    expect(opened.entries.map((e) => e.name)).toEqual(["empty/", "hello.txt", "nested/data.txt"]);
  });
});
