import type { DocumentSource } from "../types.js";
import { asAliasOptions } from "./fields.js";

type IngestFailureMetadata = {
  on_failure_message: string;
  on_failure_processor_type: string;
  on_failure_processor_tag: string | null;
  on_failure_pipeline: string | null;
};

export const ingestFailureMetadataByError = new WeakMap<object, IngestFailureMetadata>();

function ingestFailureCauseMessage(error: unknown): string {
  let current = error;
  const seen = new Set<Error>();
  while (current instanceof Error && current.cause !== undefined && !seen.has(current)) {
    seen.add(current);
    current = current.cause;
  }
  return current instanceof Error ? current.message : String(current);
}

export function withIngestFailureMetadata<T>(source: DocumentSource, metadata: IngestFailureMetadata, run: () => T): T {
  const hadIngestMetadata = Object.hasOwn(source, "_ingest");
  const originalIngestMetadata = source._ingest;
  const ingestMetadata = asAliasOptions(source._ingest) ?? {};
  source._ingest = ingestMetadata;
  const keys = Object.keys(metadata) as Array<keyof IngestFailureMetadata>;
  const previous = new Map(keys.map((key) => [key, {
    present: Object.hasOwn(ingestMetadata, key),
    value: ingestMetadata[key],
  }] as const));
  for (const key of keys) ingestMetadata[key] = metadata[key];
  try {
    return run();
  } finally {
    for (const key of keys) {
      const prior = previous.get(key)!;
      if (prior.present) ingestMetadata[key] = prior.value;
      else delete ingestMetadata[key];
    }
    if (!asAliasOptions(originalIngestMetadata)) {
      if (hadIngestMetadata) source._ingest = originalIngestMetadata;
      else delete source._ingest;
    }
  }
}

export function ingestFailureMetadata(
  error: unknown,
  processorType: string,
  processorTag: unknown,
  pipelineStack: string[],
): IngestFailureMetadata {
  return {
    on_failure_message: ingestFailureCauseMessage(error),
    on_failure_processor_type: processorType,
    on_failure_processor_tag: typeof processorTag === "string" ? processorTag : null,
    on_failure_pipeline: pipelineStack.at(-1) ?? null,
  };
}
