import { defineConfig } from "tsdown";

export default defineConfig({
  entry: ["src/*.ts"],
  format: "esm",
  unbundle: true,
  dts: true,
  clean: true,
  fixedExtension: false,
  target: "es2022",
  tsconfig: "tsconfig.build.json",
});
