import { Context, Effect, Function as Fn, Layer, Option } from "effect";
import { ZipLimitError, ZipPathError } from "./Diagnostic.js";

export interface ZipLimits {
  readonly maxBytes: number;
  readonly maxEntries: number;
  readonly maxEntryBytes: number;
  readonly maxTotalDecompressedBytes: number;
  readonly maxInflationRatio: number;
  readonly maxPathLength: number;
  readonly allowAbsolutePaths: boolean;
  readonly allowParentTraversal: boolean;
}

export type ZipNumericLimitName =
  | "maxBytes"
  | "maxEntries"
  | "maxEntryBytes"
  | "maxTotalDecompressedBytes"
  | "maxInflationRatio"
  | "maxPathLength";

export const DEFAULT_ZIP_LIMITS: ZipLimits = {
  maxBytes: 100 * 1024 * 1024,
  maxEntries: 100_000,
  maxEntryBytes: 100 * 1024 * 1024,
  maxTotalDecompressedBytes: 256 * 1024 * 1024,
  maxInflationRatio: 100,
  maxPathLength: 4096,
  allowAbsolutePaths: false,
  allowParentTraversal: false,
};

export const resolveLimits = (overrides?: Partial<ZipLimits>): ZipLimits => ({
  maxBytes: overrides?.maxBytes ?? DEFAULT_ZIP_LIMITS.maxBytes,
  maxEntries: overrides?.maxEntries ?? DEFAULT_ZIP_LIMITS.maxEntries,
  maxEntryBytes: overrides?.maxEntryBytes ?? DEFAULT_ZIP_LIMITS.maxEntryBytes,
  maxTotalDecompressedBytes:
    overrides?.maxTotalDecompressedBytes ?? DEFAULT_ZIP_LIMITS.maxTotalDecompressedBytes,
  maxInflationRatio: overrides?.maxInflationRatio ?? DEFAULT_ZIP_LIMITS.maxInflationRatio,
  maxPathLength: overrides?.maxPathLength ?? DEFAULT_ZIP_LIMITS.maxPathLength,
  allowAbsolutePaths: overrides?.allowAbsolutePaths ?? DEFAULT_ZIP_LIMITS.allowAbsolutePaths,
  allowParentTraversal: overrides?.allowParentTraversal ?? DEFAULT_ZIP_LIMITS.allowParentTraversal,
});

export class ZipLimitsService extends Context.Service<ZipLimitsService, ZipLimits>()(
  "effect-zip/ZipLimitsService",
) {
  static readonly Default: Layer.Layer<ZipLimitsService> = Layer.succeed(
    ZipLimitsService,
    DEFAULT_ZIP_LIMITS,
  );

  static readonly layer = (overrides: Partial<ZipLimits>): Layer.Layer<ZipLimitsService> =>
    Layer.succeed(ZipLimitsService, resolveLimits(overrides));
}

export const getLimits = (overrides?: Partial<ZipLimits>): Effect.Effect<ZipLimits> =>
  Effect.serviceOption(ZipLimitsService).pipe(
    Effect.map((option) => {
      const base = Option.getOrElse(option, () => DEFAULT_ZIP_LIMITS);
      if (overrides === undefined) {
        return base;
      }
      return {
        maxBytes: overrides.maxBytes ?? base.maxBytes,
        maxEntries: overrides.maxEntries ?? base.maxEntries,
        maxEntryBytes: overrides.maxEntryBytes ?? base.maxEntryBytes,
        maxTotalDecompressedBytes:
          overrides.maxTotalDecompressedBytes ?? base.maxTotalDecompressedBytes,
        maxInflationRatio: overrides.maxInflationRatio ?? base.maxInflationRatio,
        maxPathLength: overrides.maxPathLength ?? base.maxPathLength,
        allowAbsolutePaths: overrides.allowAbsolutePaths ?? base.allowAbsolutePaths,
        allowParentTraversal: overrides.allowParentTraversal ?? base.allowParentTraversal,
      };
    }),
  );

export const withLimits: {
  (
    overrides: Partial<ZipLimits>,
  ): <A, E, R>(self: Effect.Effect<A, E, R>) => Effect.Effect<A, E, Exclude<R, ZipLimitsService>>;
  <A, E, R>(
    self: Effect.Effect<A, E, R>,
    overrides: Partial<ZipLimits>,
  ): Effect.Effect<A, E, Exclude<R, ZipLimitsService>>;
} = Fn.dual(
  2,
  <A, E, R>(
    self: Effect.Effect<A, E, R>,
    overrides: Partial<ZipLimits>,
  ): Effect.Effect<A, E, Exclude<R, ZipLimitsService>> =>
    Effect.flatMap(getLimits(overrides), (limits) =>
      Effect.provideService(self, ZipLimitsService, limits),
    ),
);

const checkNumericLimit = (
  limit: ZipNumericLimitName,
  actual: number,
  max: number,
  entryName?: string,
): Effect.Effect<void, ZipLimitError> =>
  actual > max
    ? Effect.fail(
        new ZipLimitError({
          message: `ZIP ${limit} limit exceeded: ${actual} > ${max}${entryName !== undefined ? ` (${entryName})` : ""}`,
          limit,
          actual,
          max,
          entryName,
        }),
      )
    : Effect.void;

export const checkMaxBytes = (
  actual: number,
  limits: ZipLimits | number = DEFAULT_ZIP_LIMITS,
): Effect.Effect<void, ZipLimitError> =>
  checkNumericLimit("maxBytes", actual, typeof limits === "number" ? limits : limits.maxBytes);

export const checkMaxEntries = (
  actual: number,
  limits: ZipLimits | number = DEFAULT_ZIP_LIMITS,
): Effect.Effect<void, ZipLimitError> =>
  checkNumericLimit("maxEntries", actual, typeof limits === "number" ? limits : limits.maxEntries);

export const checkMaxEntryBytes = (
  actual: number,
  limits: ZipLimits | number = DEFAULT_ZIP_LIMITS,
  entryName?: string,
): Effect.Effect<void, ZipLimitError> =>
  checkNumericLimit(
    "maxEntryBytes",
    actual,
    typeof limits === "number" ? limits : limits.maxEntryBytes,
    entryName,
  );

export const checkMaxTotalDecompressedBytes = (
  actual: number,
  limits: ZipLimits | number = DEFAULT_ZIP_LIMITS,
  entryName?: string,
): Effect.Effect<void, ZipLimitError> =>
  checkNumericLimit(
    "maxTotalDecompressedBytes",
    actual,
    typeof limits === "number" ? limits : limits.maxTotalDecompressedBytes,
    entryName,
  );

export const checkInflationRatio = (
  compressedSize: number,
  decompressedSize: number,
  limits: ZipLimits | number = DEFAULT_ZIP_LIMITS,
  entryName?: string,
): Effect.Effect<void, ZipLimitError> => {
  const max = typeof limits === "number" ? limits : limits.maxInflationRatio;
  if (compressedSize <= 0) {
    if (decompressedSize <= 0) {
      return Effect.void;
    }
    return checkNumericLimit("maxInflationRatio", Number.POSITIVE_INFINITY, max, entryName);
  }
  const ratio = decompressedSize / compressedSize;
  return checkNumericLimit("maxInflationRatio", ratio, max, entryName);
};

const WINDOWS_DRIVE_PATTERN = /^[a-zA-Z]:/;

export const sanitizeZipPath = (
  rawPath: string,
  limits: ZipLimits = DEFAULT_ZIP_LIMITS,
): Effect.Effect<string, ZipPathError> => {
  if (rawPath.length === 0) {
    return Effect.fail(
      new ZipPathError({
        message: "ZIP entry path must not be empty",
        path: rawPath,
        reason: "empty",
      }),
    );
  }

  if (rawPath.includes("\0")) {
    return Effect.fail(
      new ZipPathError({
        message: `ZIP entry path contains NUL byte: "${rawPath}"`,
        path: rawPath,
        reason: "nul-byte",
      }),
    );
  }

  if (rawPath.length > limits.maxPathLength) {
    return Effect.fail(
      new ZipPathError({
        message: `ZIP entry path length ${rawPath.length} exceeds limit of ${limits.maxPathLength}`,
        path: rawPath,
        reason: "path-too-long",
      }),
    );
  }

  const normalized = rawPath.replace(/\\/g, "/");

  if (!limits.allowAbsolutePaths && WINDOWS_DRIVE_PATTERN.test(normalized)) {
    return Effect.fail(
      new ZipPathError({
        message: `ZIP entry path contains drive letter: "${rawPath}"`,
        path: rawPath,
        reason: "drive-letter",
      }),
    );
  }

  if (!limits.allowAbsolutePaths && normalized.startsWith("/")) {
    return Effect.fail(
      new ZipPathError({
        message: `ZIP entry path must not be absolute: "${rawPath}"`,
        path: rawPath,
        reason: "absolute-path",
      }),
    );
  }

  const isDirectory = normalized.endsWith("/");
  const leadingSlash = normalized.startsWith("/");
  const rawSegments = normalized.split("/");
  const cleanSegments: Array<string> = [];

  for (const segment of rawSegments) {
    if (segment === "" || segment === ".") {
      continue;
    }
    if (segment === "..") {
      if (!limits.allowParentTraversal) {
        return Effect.fail(
          new ZipPathError({
            message: `ZIP entry path contains parent traversal: "${rawPath}"`,
            path: rawPath,
            reason: "parent-traversal",
          }),
        );
      }
      cleanSegments.push("..");
      continue;
    }
    cleanSegments.push(segment);
  }

  if (cleanSegments.length === 0) {
    return Effect.fail(
      new ZipPathError({
        message: `ZIP entry path resolves to empty path: "${rawPath}"`,
        path: rawPath,
        reason: "empty",
      }),
    );
  }

  const prefix = leadingSlash ? "/" : "";
  const suffix = isDirectory ? "/" : "";
  return Effect.succeed(`${prefix}${cleanSegments.join("/")}${suffix}`);
};
