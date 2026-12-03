import { Data } from "effect";

export class ZipParseError extends Data.TaggedError("ZipParseError")<{
  readonly message: string;
  readonly offset?: number | undefined;
  readonly entryName?: string | undefined;
  readonly cause?: unknown;
}> {}

export class ZipCompressionError extends Data.TaggedError("ZipCompressionError")<{
  readonly message: string;
  readonly method?: number | undefined;
  readonly entryName?: string | undefined;
  readonly cause?: unknown;
}> {}

export class ZipLimitError extends Data.TaggedError("ZipLimitError")<{
  readonly message: string;
  readonly limit: string;
  readonly actual: number;
  readonly max: number;
  readonly entryName?: string | undefined;
}> {}

export class ZipPathError extends Data.TaggedError("ZipPathError")<{
  readonly message: string;
  readonly path: string;
  readonly reason:
    | "empty"
    | "nul-byte"
    | "path-too-long"
    | "absolute-path"
    | "drive-letter"
    | "parent-traversal"
    | "path-escape";
}> {}

export class ZipUnsupportedError extends Data.TaggedError("ZipUnsupportedError")<{
  readonly message: string;
  readonly feature: string;
  readonly entryName?: string | undefined;
  readonly method?: number | undefined;
}> {}

export type ZipError =
  | ZipParseError
  | ZipCompressionError
  | ZipLimitError
  | ZipPathError
  | ZipUnsupportedError;
