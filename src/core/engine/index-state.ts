import { openStoredMapping } from "../dynamic-mapping.js";
import { createInvertedIndex } from "../inverted-index.js";
import { primaryShardCount, shardForDocument, shardsForRouting } from "../routing.js";
import type { IndexDocuments, SearchIndexAnalysisContext } from "../analysis.js";
import type {
  IndexMetadata, IndexState, IndexShardState, SynonymRuleDefinition, SearchIndexState,
  StoredDocument,
} from "../types.js";

/** The names that a query on the `_index` field can use for an index. */
export function indexIdentity(metadata: IndexMetadata): { indexName: string; indexAliases: string[] } {
  return { indexName: metadata.name, indexAliases: Object.keys(metadata.aliases ?? {}) };
}

export function createIndexState(metadata: IndexMetadata): IndexState {
  const versionedMetadata: IndexMetadata = {
    ...metadata,
    mappings: openStoredMapping(metadata.mappings),
    metadataVersion: metadata.metadataVersion ?? 1,
    mappingVersion: metadata.mappingVersion ?? 1,
    settingsVersion: metadata.settingsVersion ?? 1,
    aliasesVersion: metadata.aliasesVersion ?? 1,
  };
  return {
    metadata: versionedMetadata,
    shards: Array.from({ length: primaryShardCount(versionedMetadata) }, (_, id): IndexShardState => ({
      id,
      documents: new Map(),
      deletedDocumentVersions: new Map(),
      invertedIndex: createInvertedIndex(),
      luceneSegments: [],
      nextLuceneSegmentGeneration: 0,
      activeLuceneSegmentGeneration: undefined,
      nextSeqNo: 0,
      primaryTerm: 1,
      retentionLeases: new Map(),
      retentionLeasesVersion: 0,
    })),
  };
}

export function updateIndexMetadataVersions(previous: IndexMetadata, next: IndexMetadata): IndexMetadata {
  const previousContent = { ...previous };
  const nextContent = { ...next };
  delete previousContent.metadataVersion;
  delete previousContent.mappingVersion;
  delete previousContent.settingsVersion;
  delete previousContent.aliasesVersion;
  delete nextContent.metadataVersion;
  delete nextContent.mappingVersion;
  delete nextContent.settingsVersion;
  delete nextContent.aliasesVersion;
  const metadataChanged = JSON.stringify(previousContent) !== JSON.stringify(nextContent);
  const mappingChanged = JSON.stringify(previous.mappings) !== JSON.stringify(next.mappings);
  const settingsChanged = JSON.stringify(previous.settings) !== JSON.stringify(next.settings);
  const aliasesChanged = JSON.stringify(previous.aliases) !== JSON.stringify(next.aliases);
  const nextVersion = (previousVersion: number | undefined, incomingVersion: number | undefined, changed: boolean): number => {
    const current = Math.max(previousVersion ?? 1, incomingVersion ?? 1);
    const result = current + (changed ? 1 : 0);
    if (!Number.isSafeInteger(result)) throw new RangeError("index metadata version exceeds the safe integer range");
    return result;
  };
  return {
    ...next,
    metadataVersion: nextVersion(previous.metadataVersion, next.metadataVersion, metadataChanged),
    mappingVersion: nextVersion(previous.mappingVersion, next.mappingVersion, mappingChanged),
    settingsVersion: nextVersion(previous.settingsVersion, next.settingsVersion, settingsChanged),
    aliasesVersion: nextVersion(previous.aliasesVersion, next.aliasesVersion, aliasesChanged),
  };
}

export function shardCopyKey(metadata: IndexMetadata, shardId: number): string {
  return `${metadata.uuid ?? metadata.name}:${shardId}`;
}

export function documentsForIndex(state: IndexState): StoredDocument[] {
  return state.shards.flatMap((shard) => [...shard.documents.values()]);
}

export function queryContextsForIndices(
  preferredIndices: IndexState[],
  availableIndices: IndexState[],
  loadedSynonymSets?: ReadonlyMap<string, ReadonlyMap<string, SynonymRuleDefinition[]>>,
  referencedIndices: ReadonlySet<string> = new Set(),
): {
  documentsByIndex: IndexDocuments;
  indexAnalysisContextsByName: Map<string, SearchIndexAnalysisContext>;
} {
  const selectedNames = new Set([...preferredIndices.map((state) => state.metadata.name), ...referencedIndices]);
  const indicesByName = new Map(availableIndices
    .filter((state) => selectedNames.has(state.metadata.name))
    .map((state) => [state.metadata.name, state]));
  for (const state of preferredIndices) indicesByName.set(state.metadata.name, state);
  const selectedIndices = [...indicesByName.values()];
  const documentsByIndex = new Map<string, StoredDocument[]>();
  return {
    documentsByIndex: {
      has: (name) => indicesByName.has(name),
      get: (name) => {
        const state = indicesByName.get(name);
        let documents = documentsByIndex.get(name);
        if (state && !documents) documentsByIndex.set(name, documents = documentsForIndex(state));
        return documents;
      },
    },
    indexAnalysisContextsByName: new Map(selectedIndices.map((state) => {
      const synonymSets = loadedSynonymSets?.get(state.metadata.name);
      return [state.metadata.name, {
        mappings: state.metadata.mappings,
        settings: state.metadata.settings,
        ...(synonymSets ? { synonymSets } : {}),
      }];
    })),
  };
}

export function searchStatesForIndex(
  state: IndexState,
  routing?: string,
  loadedSynonymSets?: ReadonlyMap<string, ReadonlyMap<string, SynonymRuleDefinition[]>>,
): SearchIndexState[] {
  const shardIds = routing === undefined
    ? state.shards.map((shard) => shard.id)
    : [...new Set(routing.split(",").flatMap((value) => shardsForRouting(state.metadata, value)))];
  return shardIds.flatMap((shardId) => {
    const shard = state.shards[shardId];
    const synonymSets = loadedSynonymSets?.get(state.metadata.name);
    return shard ? [{
      metadata: state.metadata,
      shardId,
      documents: shard.documents,
      invertedIndex: shard.invertedIndex,
      ...(synonymSets ? { synonymSets } : {}),
    }] : [];
  });
}

export function searchStatesForIndices(
  indices: IndexState[],
  routing?: string,
  loadedSynonymSets?: ReadonlyMap<string, ReadonlyMap<string, SynonymRuleDefinition[]>>,
): SearchIndexState[] {
  return indices.flatMap((state) => searchStatesForIndex(state, routing, loadedSynonymSets));
}

export function shardsForIndex(state: IndexState, routing?: string): IndexShardState[] {
  return searchStatesForIndex(state, routing).flatMap(({ shardId }) => state.shards[shardId] ? [state.shards[shardId]!] : []);
}

export function shardFor(state: IndexState, id: string, routing?: string): IndexShardState {
  const shardId = shardForDocument(state.metadata, id, routing);
  const shard = state.shards[shardId];
  if (!shard) throw new Error(`Index [${state.metadata.name}] is missing primary shard [${shardId}]`);
  return shard;
}

export function shardContainingDocument(state: IndexState, id: string, routing?: string): IndexShardState | undefined {
  return shardFor(state, id, routing);
}
