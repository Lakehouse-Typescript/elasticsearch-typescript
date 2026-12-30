import { ApiError, conflict, badRequest } from "../errors.js";
import { isJsonNumberTokens } from "../json-number-tokens.js";
import type { DocumentSource, StoredDocument } from "../types.js";
import type { WriteOptions } from "../engine.js";

export function assertSource(source: unknown): asserts source is DocumentSource {
  if (!source || typeof source !== "object" || Array.isArray(source)) {
    throw badRequest("Document source must be a JSON object.");
  }
}

const MAX_DOCUMENT_ID_BYTES = 512;

/** Elasticsearch caps document IDs at 512 UTF-8 bytes. */
export function assertDocumentIdLength(id: string | undefined): void {
  if (id === undefined) return;
  const bytes = Buffer.byteLength(id, "utf8");
  if (bytes > MAX_DOCUMENT_ID_BYTES) {
    throw new ApiError(400, "action_request_validation_exception",
      `Validation Failed: 1: id [${id}] is too long, must be no longer than ${MAX_DOCUMENT_ID_BYTES} bytes but was: ${bytes};`);
  }
}

function internalVersionValidationError(): ApiError {
  return new ApiError(400, "action_request_validation_exception",
    "Validation Failed: 1: internal versioning can not be used for optimistic concurrency control. Please use `if_seq_no` and `if_primary_term` instead;");
}

export function validateWriteOptions(options: WriteOptions, operation: "index" | "delete" | "update" = "index"): void {
  if (options.sourceNumberTokens !== undefined && !isJsonNumberTokens(options.sourceNumberTokens)) {
    throw badRequest("[sourceNumberTokens] must contain JSON number tokens by field path");
  }
  const hasSeqNo = options.ifSeqNo !== undefined;
  const hasPrimaryTerm = options.ifPrimaryTerm !== undefined;
  if (hasSeqNo !== hasPrimaryTerm) {
    throw badRequest("[if_seq_no] and [if_primary_term] must be specified together");
  }
  if (hasSeqNo && options.version !== undefined) {
    throw badRequest("[version] cannot be used with [if_seq_no] and [if_primary_term]");
  }
  if (hasSeqNo && (!Number.isSafeInteger(options.ifSeqNo) || options.ifSeqNo! < 0
    || !Number.isSafeInteger(options.ifPrimaryTerm) || options.ifPrimaryTerm! < 1)) {
    throw badRequest("[if_seq_no] must be a non-negative integer and [if_primary_term] must be a positive integer");
  }
  if (options.version !== undefined && (!Number.isSafeInteger(options.version) || options.version < 0)) {
    throw badRequest("[version] must be a non-negative integer");
  }
  if (options.versionType !== undefined && !["internal", "external", "external_gte", "force"].includes(options.versionType)) {
    throw badRequest("[version_type] must be [internal], [external], [external_gte], or [force]");
  }
  if (operation === "update" && (options.version !== undefined || options.versionType !== undefined)) {
    throw internalVersionValidationError();
  }
  if (options.versionType === "force") throw badRequest("No version type match [force]");
  if (options.version === undefined && (options.versionType === "external" || options.versionType === "external_gte")) {
    throw new ApiError(400, "action_request_validation_exception",
      `Validation Failed: 1: illegal version value [-3] for version type [${options.versionType.toUpperCase()}];`);
  }
  if (options.version !== undefined && (options.versionType === undefined || options.versionType === "internal")) {
    throw internalVersionValidationError();
  }
}

type DocumentVersion = Pick<StoredDocument, "version" | "seqNo" | "primaryTerm">;

export function assertWriteConditions(previous: DocumentVersion | undefined, options: WriteOptions): void {
  if (options.ifSeqNo !== undefined
    && (!previous || previous.seqNo !== options.ifSeqNo || previous.primaryTerm !== options.ifPrimaryTerm)) {
    throw conflict("version_conflict_engine_exception", "document has changed since it was last read");
  }
  if (options.version === undefined) return;
  const currentVersion = previous?.version ?? -1;
  const versionType = options.versionType ?? "internal";
  const valid = versionType === "internal" ? options.version === (previous?.version ?? 0)
    : versionType === "external" ? options.version > currentVersion
      : versionType === "external_gte" ? options.version >= currentVersion
        : true;
  if (!valid) {
    throw conflict("version_conflict_engine_exception", `version conflict, current version [${currentVersion}] is not compatible with requested version [${options.version}]`);
  }
}

export function nextDocumentVersion(previous: DocumentVersion | undefined, options: WriteOptions): number {
  if (options.version === undefined) return (previous?.version ?? 0) + 1;
  if (options.versionType === undefined || options.versionType === "internal") return (previous?.version ?? 0) + 1;
  return options.version;
}
