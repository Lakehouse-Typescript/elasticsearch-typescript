import { ApiError, badRequest } from "../../errors.js";
import type { DocumentSource } from "../../types.js";
import { getFieldValue } from "../fields.js";

export interface ProcessorInput {
  source: DocumentSource;
  config: Record<string, unknown>;
  name: string;
  field: string | undefined;
  value: unknown;
  requiredField(): string;
}

export type DocumentProcessor = (input: ProcessorInput) => void;

export function processorInput(source: DocumentSource, name: string, config: Record<string, unknown>): ProcessorInput {
  const field = typeof config.field === "string" ? config.field : undefined;
  return {
    source, name, config, field,
    value: field ? getFieldValue(source, field) : undefined,
    requiredField() {
      if (!field) throw badRequest(`processor [${name}] requires a field`);
      return field;
    },
  };
}

export function fail(reason: string): never {
  throw new ApiError(400, "ingest_processor_exception", reason);
}
