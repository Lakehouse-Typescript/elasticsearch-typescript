import { decodeTransportVInt, type ElasticsearchTransportPacket } from "./transport-wire.js";
import type { ResolveIndexOptions } from "./resolve-index.js";
import type { SearchHit, SearchRequest, SearchResult } from "./types.js";
import { decodeElasticsearchQueryBuilder, encodeElasticsearchQueryBuilder } from "./eql-transport.js";
import { decodeSearchSortFieldMetadata, decodeSearchSortValues, decodeSearchSorts, encodeSearchSortValues, encodeSearchSorts } from "./search-sort-transport.js";
import { decodeSearchAggregationBuilders, decodeSearchAggregationResults, encodeSearchAggregationBuilders, encodeSearchAggregationResults } from "./search-aggregation-transport.js";
export const SEARCH_ACTION = "indices:data/read/search";
export const SEARCH_SCROLL_ACTION = "indices:data/read/scroll";
export const SEARCH_CLEAR_SCROLL_ACTION = "indices:data/read/scroll/clear";
const SEARCH_PROJECT_ROUTING = 9_219_000;
const INDICES_OPTIONS_RESOLUTION_MODE = 9_192_000;
const REMOVE_MIN_COMPATIBLE_SHARD_NODE = 9_021_000;
const SEARCH_SLICE_ROUTING_STATE = 9_370_000;
const SLICE_ROUTING_STATE_DERIVED = 9_537_000;
const SEARCH_SOURCE_EMBEDDINGS_FIELDS = 9_505_000;
const SEARCH_DIRECTORY_METRICS = 9_440_000;
const MAX_SEARCH_COLLECTION_SIZE = 1_000_000;
export interface RemoteSearchHitShardTarget {
  nodeId: string;
  indexUuid: string;
  shard: number;
  version: number;
  sequenceNumber: number;
  primaryTerm: number;
}

function encodeVInt(value: number): Buffer {
    if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
        throw new RangeError("Elasticsearch search transport integer must be a non-negative signed 32-bit integer");
    }
    const bytes = [];
    let remaining = value;
    while (remaining >= 0x80) {
        bytes.push((remaining % 0x80) | 0x80);
        remaining = Math.floor(remaining / 0x80);
    }
    bytes.push(remaining);
    return Buffer.from(bytes);
}
function encodeVLong(value: bigint): Buffer {
    if (value < 0n || value > 0x7fffffffffffffffn) {
        throw new RangeError("Elasticsearch search transport long must be a non-negative signed 64-bit integer");
    }
    const bytes = [];
    let remaining = value;
    while (remaining >= 0x80n) {
        bytes.push(Number(remaining & 0x7fn) | 0x80);
        remaining >>= 7n;
    }
    return Buffer.from([...bytes, Number(remaining)]);
}
function encodeString(value: string): Buffer {
    const bytes = Buffer.from(value, "utf8");
    return Buffer.concat([encodeVInt(bytes.length), bytes]);
}
function encodeStringArray(values: string[]): Buffer {
    return Buffer.concat([encodeVInt(values.length), ...values.map(encodeString)]);
}
function encodeOptionalString(value?: string): Buffer {
    return value === undefined ? Buffer.from([0]) : Buffer.concat([Buffer.from([1]), encodeString(value)]);
}
function encodeOptionalBoolean(value?: boolean): Buffer {
    return Buffer.from([value === undefined ? 2 : value ? 1 : 0]);
}
function encodeOptionalInt(value?: number): Buffer {
    if (value === undefined)
        return Buffer.from([0]);
    if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
        throw new RangeError("Elasticsearch search transport optional integer must fit in a signed 32-bit value");
    }
    const bytes = Buffer.allocUnsafe(5);
    bytes[0] = 1;
    bytes.writeInt32BE(value, 1);
    return bytes;
}
function encodeOptionalFloat(value?: number): Buffer {
    if (value === undefined)
        return Buffer.from([0]);
    if (!Number.isFinite(value))
        throw new RangeError("Elasticsearch search transport optional float must be finite");
    const bytes = Buffer.allocUnsafe(5);
    bytes[0] = 1;
    bytes.writeFloatBE(value, 1);
    return bytes;
}
function encodeZLong(value: bigint): Buffer {
    return encodeVLong(value >= 0n ? value * 2n : -value * 2n - 1n);
}
function encodeTimeValue(duration: bigint, timeUnitOrdinal: number): Buffer {
    return Buffer.concat([encodeZLong(duration), Buffer.from([timeUnitOrdinal])]);
}
function encodeOptionalTimeValue(durationMs?: number): Buffer {
    if (durationMs === undefined)
        return Buffer.from([0]);
    if (!Number.isSafeInteger(durationMs) || durationMs <= 0)
        throw new RangeError("scroll keep-alive must be a positive integer");
    if (durationMs % 60_000 === 0)
        return Buffer.concat([Buffer.from([1]), encodeTimeValue(BigInt(durationMs / 60_000), 4)]);
    if (durationMs % 1_000 === 0)
        return Buffer.concat([Buffer.from([1]), encodeTimeValue(BigInt(durationMs / 1_000), 3)]);
    return Buffer.concat([Buffer.from([1]), encodeTimeValue(BigInt(durationMs), 2)]);
}
function emptySearchSource(pageSize: number, transportVersion: number, request: SearchRequest = {}): Buffer {
    const unsupported = [
        ["collapse", request.collapse],
        ["docvalue_fields", request.docvalue_fields],
        ["fields", request.fields],
        ["highlight", request.highlight],
        ["knn", request.knn],
        ["pit", request.pit],
        ["retriever", request.retriever],
        ["rescore", request.rescore],
        ["runtime_mappings", request.runtime_mappings],
        ["scroll", request.scroll],
        ["search_after", request.search_after],
        ["suggest", request.suggest],
        ["timeout", request.timeout],
    ].find(([, value]) => value !== undefined);
    if (unsupported)
        throw new TypeError(`cross-cluster Search does not yet support [${unsupported[0]}]`);
    if (request._source !== undefined && request._source !== true) {
        throw new TypeError("cross-cluster Search currently supports the default [_source] setting only");
    }
    if (request.min_score !== undefined && (typeof request.min_score !== "number" || !Number.isFinite(request.min_score))) {
        throw new TypeError("cross-cluster Search [min_score] must be a finite number");
    }
    let totalHitsLimit: number | undefined;
    if (request.track_total_hits === true)
        totalHitsLimit = 0x7fff_ffff;
    else if (request.track_total_hits === false)
        totalHitsLimit = -1;
    else if (request.track_total_hits !== undefined) {
        if (!Number.isSafeInteger(request.track_total_hits) || request.track_total_hits < 0 || request.track_total_hits > 0x7fff_ffff) {
            throw new TypeError("cross-cluster Search [track_total_hits] must be a non-negative integer or boolean");
        }
        totalHitsLimit = request.track_total_hits;
    }
    return Buffer.concat([
        encodeSearchAggregationBuilders(request.aggs ?? request.aggregations, transportVersion),
        Buffer.from([2]), // explain
        Buffer.from([0]), // fetch source context, with Elasticsearch's default source fetching
        Buffer.from([0]), // doc-value fields
        Buffer.from([0]), // stored fields
        encodeVInt(request.from ?? 0), // from
        Buffer.from([0]), // highlight
        encodeVInt(0), // index boosts
        encodeOptionalFloat(request.min_score), // minimum score
        request.post_filter === undefined
            ? Buffer.from([0])
            : Buffer.concat([Buffer.from([1]), encodeElasticsearchQueryBuilder(request.post_filter, transportVersion)]),
        request.query === undefined
            ? encodeVInt(0)
            : Buffer.concat([encodeVInt(1), encodeElasticsearchQueryBuilder(request.query, transportVersion)]),
        Buffer.from([0]), // rescore builders
        Buffer.from([0]), // script fields
        encodeVInt(pageSize),
        encodeSearchSorts(request.sort),
        Buffer.from([0]), // stats
        Buffer.from([0]), // suggest
        encodeVInt(0), // terminate after
        Buffer.from([0]), // timeout
        Buffer.from([0]), // track scores
        encodeOptionalBoolean(true), // version
        encodeOptionalBoolean(), // sequence number and primary term
        encodeVInt(0), // extensions
        Buffer.from([0]), // profile
        Buffer.from([0]), // search after
        Buffer.from([0]), // slice
        Buffer.from([0]), // collapse
        encodeOptionalInt(totalHitsLimit), // total hits tracking limit
        Buffer.from([0]), // fetch fields
        Buffer.from([0]), // point in time
        Buffer.from([10]), // generic map type
        encodeVInt(0), // runtime mappings map entries
        encodeVInt(0), // kNN searches
        Buffer.from([0]), // rank builder
        Buffer.from([0]), // skip inner hits
        ...(transportVersion >= SEARCH_SOURCE_EMBEDDINGS_FIELDS ? [encodeVInt(0)] : []),
    ]);
}
export function encodeRemoteSearchRequestPayload(index: string | string[], pageSize: number, transportVersion: number, scrollKeepAliveMs = 60_000): Buffer {
    return encodeSearchRequestPayload(index, pageSize, transportVersion, scrollKeepAliveMs);
}
export function encodeRemoteSearchQueryRequestPayload(indices: string[], request: SearchRequest, transportVersion: number): Buffer {
    const pageSize = request.size ?? 10;
    return encodeSearchRequestPayload(indices, pageSize, transportVersion, undefined, request);
}
function encodeSearchRequestPayload(index: string | string[], pageSize: number, transportVersion: number, scrollKeepAliveMs: number | undefined, request: SearchRequest = {}): Buffer {
    const indices = typeof index === "string" ? [index] : index;
    if (indices.length === 0 || indices.some((value) => value.length === 0))
        throw new TypeError("remote search requires an index name");
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || pageSize > 10_000) {
        throw new RangeError("remote search page size must be between 0 and 10000");
    }
    if (!Number.isSafeInteger(request.from ?? 0) || (request.from ?? 0) < 0 || (request.from ?? 0) > 0x7fff_ffff) {
        throw new RangeError("remote search [from] must be a non-negative signed 32-bit integer");
    }
    const indexOptions = Buffer.concat([
        encodeVInt(4),
        encodeVInt(2), // allow an empty wildcard expression
        encodeVInt(4), // forbid closed indices
        encodeVInt(5), // ignore throttled indices
        encodeVInt(7), // allow selectors
        encodeVInt(1),
        encodeVInt(0), // expand open indices
        ...(transportVersion >= INDICES_OPTIONS_RESOLUTION_MODE ? [Buffer.from([0])] : []),
    ]);
    return Buffer.concat([
        Buffer.from([1]), // QUERY_THEN_FETCH, Elasticsearch's default search type
        encodeStringArray(indices),
        encodeOptionalString(request.routing), // routing
        encodeOptionalString(), // preference
        encodeOptionalTimeValue(scrollKeepAliveMs),
        Buffer.from([1]), // source builder is present
        emptySearchSource(pageSize, transportVersion, request),
        indexOptions,
        encodeOptionalBoolean(), // request cache
        encodeVInt(512), // batched reduce size
        encodeVInt(0), // max concurrent shard requests
        Buffer.from([0]), // pre-filter shard size
        encodeOptionalBoolean(request.allow_partial_search_results ?? true), // allow partial search results
        encodeOptionalString(), // local cluster alias
        Buffer.from([0]), // CCS minimize round trips
        ...(transportVersion < REMOVE_MIN_COMPATIBLE_SHARD_NODE ? [Buffer.from([0])] : []),
        encodeVInt(0), // wait-for-checkpoints map
        encodeTimeValue(30n, 3), // wait-for-checkpoints timeout
        Buffer.from([0]), // force synthetic source
        ...(transportVersion >= SEARCH_PROJECT_ROUTING ? [encodeOptionalString()] : []),
        ...(transportVersion >= SEARCH_SLICE_ROUTING_STATE ? [
            Buffer.from([0]), // routing from slice
            ...(transportVersion < SLICE_ROUTING_STATE_DERIVED ? [encodeOptionalString()] : []),
        ] : []),
    ]);
}
export function encodeRemoteSearchScrollRequestPayload(scrollId: string, keepAliveMs = 60_000): Buffer {
    if (scrollId.length === 0)
        throw new TypeError("remote search scroll requires a scroll ID");
    return Buffer.concat([encodeString(scrollId), encodeOptionalTimeValue(keepAliveMs)]);
}
export function encodeRemoteSearchClearScrollRequestPayload(scrollId: string): Buffer {
    if (scrollId.length === 0)
        throw new TypeError("remote search scroll clear requires a scroll ID");
    return Buffer.concat([encodeVInt(1), encodeString(scrollId)]);
}
export interface RemoteSearchHit { id: string; index: string; score: number; version: number; source: Record<string, unknown>; sort?: unknown[]; }
export interface RemoteSearchResponse { hits: RemoteSearchHit[]; totalHits?: number; totalHitsRelation?: "eq" | "gte"; maxScore?: number; scrollId?: string; aggregations?: Record<string, unknown>; timedOut: boolean; took: number; totalShards: number; successfulShards: number; skippedShards: number; }

class SearchTransportReader {
    readonly buffer: Buffer;
    #offset: number;
    constructor(buffer: Buffer, offset: number) {
        this.buffer = buffer;
        this.#offset = offset;
    }
    get remaining() {
        return this.buffer.length - this.#offset;
    }
    get offset() {
        return this.#offset;
    }
    advance(length: number): void {
        if (!Number.isSafeInteger(length) || length < 0 || length > this.remaining)
            throw new RangeError("incomplete Elasticsearch search transport payload");
        this.#offset += length;
    }
    readByte() {
        if (this.remaining < 1)
            throw new RangeError("incomplete Elasticsearch search transport response");
        return this.buffer[this.#offset++]!;
    }
    readBoolean() {
        const offset = this.#offset;
        const value = this.readByte();
        if (value !== 0 && value !== 1)
            throw new Error(`invalid Elasticsearch search transport boolean [${value}] at request payload offset [${offset}]`);
        return value === 1;
    }
    readOptionalBoolean() {
        const value = this.readByte();
        if (value === 2)
            return undefined;
        if (value !== 0 && value !== 1)
            throw new Error(`invalid Elasticsearch optional boolean [${value}]`);
        return value === 1;
    }
    readVInt() {
        const decoded = decodeTransportVInt(this.buffer, this.#offset);
        this.#offset += decoded.bytesRead;
        if (!Number.isSafeInteger(decoded.value) || decoded.value < 0)
            throw new RangeError("invalid Elasticsearch search transport integer");
        return decoded.value;
    }
    readSignedVInt() {
        let value = 0;
        let shift = 0;
        for (let index = 0; index < 5; index += 1) {
            const byte = this.readByte();
            if (index === 4 && (byte & 0xf0) !== 0)
                throw new RangeError("Elasticsearch search transport integer exceeds 32 bits");
            value |= (byte & 0x7f) << shift;
            if ((byte & 0x80) === 0)
                return value | 0;
            shift += 7;
        }
        throw new RangeError("Elasticsearch search transport integer exceeds five bytes");
    }
    readCollectionSize() {
        const size = this.readVInt();
        if (size > MAX_SEARCH_COLLECTION_SIZE)
            throw new RangeError(`search response collection exceeds [${MAX_SEARCH_COLLECTION_SIZE}]`);
        return size;
    }
    readVLong() {
        let value = 0n;
        let shift = 0n;
        for (let index = 0; index < 9; index += 1) {
            const byte = this.readByte();
            value |= BigInt(byte & 0x7f) << shift;
            if ((byte & 0x80) === 0) {
                if (value > 0x7fffffffffffffffn)
                    throw new RangeError("search response long exceeds the signed 64-bit range");
                return value;
            }
            shift += 7n;
        }
        throw new RangeError("search response long exceeds nine bytes");
    }
    readZLong() {
        const encoded = this.readVLong();
        return (encoded >> 1n) ^ -(encoded & 1n);
    }
    readInt() {
        if (this.remaining < 4)
            throw new RangeError("incomplete Elasticsearch search transport integer");
        const value = this.buffer.readInt32BE(this.#offset);
        this.#offset += 4;
        return value;
    }
    readLong() {
        if (this.remaining < 8)
            throw new RangeError("incomplete Elasticsearch search transport long");
        const value = this.buffer.readBigInt64BE(this.#offset);
        this.#offset += 8;
        return value;
    }
    readFloat() {
        if (this.remaining < 4)
            throw new RangeError("incomplete Elasticsearch search transport float");
        const value = this.buffer.readFloatBE(this.#offset);
        this.#offset += 4;
        return value;
    }
    readBytes(length: number): Buffer {
        if (!Number.isSafeInteger(length) || length < 0 || length > this.remaining) {
            throw new RangeError("incomplete Elasticsearch search transport byte sequence");
        }
        const result = Buffer.from(this.buffer.subarray(this.#offset, this.#offset + length));
        this.#offset += length;
        return result;
    }
    readString() {
        return this.readBytes(this.readVInt()).toString("utf8");
    }
    readText() {
        return this.readBytes(this.readInt()).toString("utf8");
    }
    readOptionalText() {
        const length = this.readInt();
        return length === -1 ? undefined : this.readBytes(length).toString("utf8");
    }
    readOptionalString() {
        return this.readBoolean() ? this.readString() : undefined;
    }
    readOptionalBytes() {
        return this.readBoolean() ? this.readBytes(this.readVInt()) : undefined;
    }
    readOptionalInt() {
        return this.readBoolean() ? this.readInt() : undefined;
    }
    readOptionalFloat() {
        return this.readBoolean() ? this.readFloat() : undefined;
    }
}
function readOptionalTimeValue(reader: SearchTransportReader): string | undefined {
    if (!reader.readBoolean()) return undefined;
    const value = reader.readZLong();
    const unit = reader.readByte();
    const suffix = ["ns", "micros", "ms", "s", "m", "h", "d"][unit];
    if (suffix === undefined) throw new Error("unsupported Elasticsearch search time unit [" + unit + "]");
    return value.toString() + suffix;
}

function readQueryBuilder(reader: SearchTransportReader, transportVersion: number): Record<string, unknown> {
    const decoded = decodeElasticsearchQueryBuilder(reader.buffer, reader.offset, transportVersion);
    reader.advance(decoded.bytesRead);
    return decoded.query;
}

function readIndexOptions(reader: SearchTransportReader, transportVersion: number): ResolveIndexOptions {
    const flags = new Set(Array.from({ length: reader.readCollectionSize() }, () => reader.readVInt()));
    const wildcardStates = new Set(Array.from({ length: reader.readCollectionSize() }, () => reader.readVInt()));
    if (transportVersion >= INDICES_OPTIONS_RESOLUTION_MODE) reader.readByte();
    return {
        ignoreUnavailable: flags.has(0),
        allowNoIndices: flags.has(2),
        expandOpen: wildcardStates.has(0),
        expandClosed: wildcardStates.has(1),
        expandHidden: wildcardStates.has(2),
        forbidClosed: flags.has(4),
    };
}

export function decodeRemoteSearchQueryRequestPayload(payload: Buffer, transportVersion: number): { indices: string[]; request: SearchRequest; indexOptions: ResolveIndexOptions; localClusterAlias?: string } {
    const reader = new SearchTransportReader(payload, 0);
    if (reader.readVInt() !== 1) throw new Error("remote Search only supports the default search type");
    const indices = Array.from({ length: reader.readCollectionSize() }, () => reader.readString());
    const routing = reader.readOptionalString();
    reader.readOptionalString();
    const scroll = readOptionalTimeValue(reader);
    if (!reader.readBoolean()) throw new Error("remote Search requires a search source");
    const decodedAggregations = decodeSearchAggregationBuilders(reader.buffer, reader.offset, transportVersion);
    reader.advance(decodedAggregations.bytesRead);
    reader.readOptionalBoolean();
    if (reader.readBoolean()) throw new Error("remote Search does not support a custom source-fetch context over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support doc-value fields over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support stored fields over native transport");
    const from = reader.readSignedVInt();
    if (from < -1) throw new RangeError(`invalid remote Search [from] value [${from}]`);
    if (reader.readBoolean()) throw new Error("remote Search does not support highlighting over native transport");
    if (reader.readCollectionSize() !== 0) throw new Error("remote Search does not support index boosts over native transport");
    const minScore = reader.readOptionalFloat();
    const postFilter = reader.readBoolean() ? readQueryBuilder(reader, transportVersion) : undefined;
    const queryCount = reader.readCollectionSize();
    if (queryCount > 1) throw new Error("remote Search supports at most one query builder");
    const query = queryCount === 1 ? readQueryBuilder(reader, transportVersion) : undefined;
    if (reader.readBoolean()) throw new Error("remote Search does not support rescorers over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support script fields over native transport");
    const size = reader.readSignedVInt();
    if (size < -1) throw new RangeError(`invalid remote Search [size] value [${size}]`);
    const sortsPresent = reader.readBoolean();
    let sorts;
    if (sortsPresent) {
        const decodedSorts = decodeSearchSorts(reader.buffer, reader.offset);
        reader.advance(decodedSorts.bytesRead);
        sorts = decodedSorts.sorts;
    }
    if (reader.readBoolean()) throw new Error("remote Search does not support search statistics over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support suggestions over native transport");
    if (reader.readVInt() !== 0) throw new Error("remote Search does not support [terminate_after] over native transport");
    const timeout = readOptionalTimeValue(reader);
    if (timeout !== undefined) throw new Error("remote Search does not support [timeout] over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support [track_scores] over native transport");
    reader.readOptionalBoolean();
    reader.readOptionalBoolean();
    if (reader.readCollectionSize() !== 0) throw new Error("remote Search does not support search extensions over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support profiling over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support [search_after] over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support slices over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support field collapse over native transport");
    const totalHitsLimit = reader.readOptionalInt();
    if (reader.readBoolean()) throw new Error("remote Search does not support fetch fields over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support point-in-time searches over native transport");
    const runtimeMappingsType = reader.readByte();
    if (runtimeMappingsType !== 9 && runtimeMappingsType !== 10) throw new Error(`remote Search does not support runtime mappings type [${runtimeMappingsType}] over native transport`);
    const runtimeMappingsCount = reader.readCollectionSize();
    if (runtimeMappingsCount !== 0) {
        throw new Error(`remote Search does not support [${runtimeMappingsCount}] runtime mappings over native transport`);
    }
    if (reader.readCollectionSize() !== 0) throw new Error("remote Search does not support kNN searches over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support rank builders over native transport");
    if (reader.readBoolean()) throw new Error("remote Search does not support skipping inner hits over native transport");
    if (transportVersion >= SEARCH_SOURCE_EMBEDDINGS_FIELDS && reader.readCollectionSize() !== 0) throw new Error("remote Search does not support embeddings fields over native transport");
    const indexOptions = readIndexOptions(reader, transportVersion);
    reader.readOptionalBoolean();
    reader.readVInt();
    reader.readVInt();
    reader.readOptionalInt();
    const allowPartial = reader.readOptionalBoolean();
    const localClusterAlias = reader.readOptionalString();
    if (localClusterAlias !== undefined) {
        reader.readVLong();
        reader.readBoolean();
    }
    reader.readBoolean(); // cross-cluster round-trip minimization
    if (transportVersion < REMOVE_MIN_COMPATIBLE_SHARD_NODE) reader.readBoolean();
    if (reader.readCollectionSize() !== 0) throw new Error("remote Search does not support wait-for-checkpoint requests");
    reader.readZLong();
    reader.readByte();
    if (reader.readBoolean()) throw new Error("remote Search does not support forcing synthetic source");
    if (transportVersion >= SEARCH_PROJECT_ROUTING) reader.readOptionalString();
    if (transportVersion >= SEARCH_SLICE_ROUTING_STATE) {
        reader.readBoolean();
        if (transportVersion < SLICE_ROUTING_STATE_DERIVED) reader.readOptionalString();
    }
    if (reader.remaining !== 0) throw new Error("remote Search request has [" + reader.remaining + "] trailing bytes");
    const request = {
        ...(from < 0 ? {} : { from }),
        ...(size < 0 ? {} : { size }),
        ...(sorts === undefined ? {} : { sort: sorts }),
        ...(routing === undefined ? {} : { routing }),
        ...(decodedAggregations.definitions === undefined ? {} : { aggs: decodedAggregations.definitions }),
        ...(query === undefined ? {} : { query }),
        ...(postFilter === undefined ? {} : { post_filter: postFilter }),
        ...(minScore === undefined ? {} : { min_score: minScore }),
        ...(scroll === undefined ? {} : { scroll }),
        ...(totalHitsLimit === undefined ? {} : { track_total_hits: totalHitsLimit === 0x7fffffff ? true : totalHitsLimit === -1 ? false : totalHitsLimit }),
        ...(allowPartial === undefined ? {} : { allow_partial_search_results: allowPartial }),
    };
    return { indices, request, indexOptions, ...(localClusterAlias === undefined ? {} : { localClusterAlias }) };
}

export function decodeRemoteSearchScrollRequestPayload(payload: Buffer): { scrollId: string; keepAlive?: string } {
    const reader = new SearchTransportReader(payload, 0);
    const scrollId = reader.readString();
    const keepAlive = readOptionalTimeValue(reader);
    if (reader.remaining !== 0) throw new Error("remote Search scroll request contains trailing bytes");
    return { scrollId, ...(keepAlive === undefined ? {} : { keepAlive }) };
}

export function decodeRemoteSearchClearScrollRequestPayload(payload: Buffer): string[] {
    const reader = new SearchTransportReader(payload, 0);
    const scrollIds = Array.from({ length: reader.readCollectionSize() }, () => reader.readString());
    if (reader.remaining !== 0) throw new Error("remote Search clear-scroll request contains trailing bytes");
    return scrollIds;
}

function encodeSearchInt(value: number): Buffer {
    if (!Number.isInteger(value) || value < -0x80000000 || value > 0x7fffffff) throw new RangeError("Elasticsearch search transport integer must fit in a signed 32-bit value");
    const bytes = Buffer.allocUnsafe(4); bytes.writeInt32BE(value); return bytes;
}
function encodeSearchLong(value: number): Buffer {
    if (!Number.isSafeInteger(value)) throw new RangeError("Elasticsearch search transport long must be a safe integer");
    const bytes = Buffer.allocUnsafe(8); bytes.writeBigInt64BE(BigInt(value)); return bytes;
}
function encodeSearchFloat(value: number): Buffer {
    const bytes = Buffer.allocUnsafe(4); bytes.writeFloatBE(value); return bytes;
}
function encodeSignedVInt(value: number): Buffer {
    if (!Number.isInteger(value) || value < -0x80000000 || value > 0x7fffffff) throw new RangeError("Elasticsearch search transport signed integer must fit in 32 bits");
    const bytes = []; let remaining = value >>> 0;
    while (remaining >= 0x80) { bytes.push((remaining & 0x7f) | 0x80); remaining >>>= 7; }
    bytes.push(remaining); return Buffer.from(bytes);
}
function encodeTransportText(value: string): Buffer {
    const bytes = Buffer.from(value, "utf8"); return Buffer.concat([encodeSearchInt(bytes.length), bytes]);
}
function encodeOptionalText(value?: string): Buffer { return value === undefined ? encodeSearchInt(-1) : encodeTransportText(value); }
function encodeSearchResponseHit(hit: SearchHit, target: RemoteSearchHitShardTarget): Buffer {
    const score = hit._score === null ? Number.NaN : hit._score;
    const source = hit._source === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(hit._source), "utf8");
    return Buffer.concat([
        encodeSearchFloat(score), encodeSignedVInt(-1), encodeOptionalText(hit._id), Buffer.from([0]),
        encodeSearchLong(target.version), encodeZLong(BigInt(target.sequenceNumber)), encodeVLong(BigInt(target.primaryTerm)),
        encodeVInt(source.length), source, Buffer.from([0]), encodeVInt(0), encodeVInt(0), encodeVInt(0),
        encodeSearchSortValues(hit.sort), encodeSearchSortValues(hit.sort), encodeVInt(0), Buffer.from([1, 1]), encodeTransportText(target.nodeId),
        encodeString(hit._index), encodeString(target.indexUuid), encodeVInt(target.shard), Buffer.from([0]), encodeVInt(0),
    ]);
}

export function encodeRemoteSearchResponsePayload(result: SearchResult, transportVersion: number, hitTarget: (hit: SearchHit) => RemoteSearchHitShardTarget, aggregationDefinitions?: unknown): Buffer {
    if (result._shards.failed !== 0) throw new Error("remote Search transport responses do not support failed shard details yet");
    const totalHits = result.hits.total.value;
    if (!Number.isSafeInteger(totalHits) || totalHits < 0) throw new RangeError("search hit count must be a non-negative safe integer");
    const hitBytes = result.hits.hits.map((hit) => encodeSearchResponseHit(hit, hitTarget(hit)));
    return Buffer.concat([
        Buffer.from([1]), encodeVLong(BigInt(totalHits)), encodeVInt(result.hits.total.relation === "eq" ? 0 : 1),
        encodeSearchFloat(result.hits.max_score ?? Number.NaN), encodeVInt(hitBytes.length), ...hitBytes,
        Buffer.from([0]), Buffer.from([0]), Buffer.from([0]),
        encodeSearchAggregationResults(result.aggregations, aggregationDefinitions), Buffer.from([0]),
        Buffer.from([result.timed_out ? 1 : 0]), Buffer.from([2]), Buffer.from([0]), encodeVInt(1),
        encodeVInt(result._shards.total), encodeVInt(result._shards.successful), encodeVInt(0),
        encodeVInt(0), encodeVInt(0), encodeVInt(0), encodeVInt(0), encodeOptionalString(result._scroll_id),
        encodeVLong(BigInt(Math.max(0, Math.trunc(result.took)))), encodeVInt(result._shards.skipped), Buffer.from([0]),
        ...(transportVersion >= SEARCH_DIRECTORY_METRICS ? [encodeVInt(0)] : []),
    ]);
}

export function encodeRemoteSearchClearScrollResponsePayload(result: { succeeded: boolean; num_freed: number }): Buffer {
    return Buffer.concat([Buffer.from([result.succeeded ? 1 : 0]), encodeVInt(result.num_freed)]);
}
function readSearchHit(reader: SearchTransportReader): RemoteSearchHit {
    const score = reader.readFloat();
    reader.readSignedVInt(); // rank, which is -1 when the hit has no rank
    const id = reader.readOptionalText();
    if (reader.readBoolean())
        throw new Error("remote search returned an unsupported nested hit identity");
    const version = reader.readLong();
    reader.readZLong(); // sequence number
    reader.readVLong(); // primary term
    const sourceBytes = reader.readBytes(reader.readVInt());
    if (reader.readBoolean())
        throw new Error("remote search unexpectedly returned an explanation");
    const documentFields = reader.readCollectionSize();
    const metaFields = reader.readCollectionSize();
    if (documentFields !== 0 || metaFields !== 0)
        throw new Error("remote search unexpectedly returned stored fields");
    if (reader.readCollectionSize() !== 0)
        throw new Error("remote search unexpectedly returned highlights");
    const sortValues = decodeSearchSortValues(reader.buffer, reader.offset);
    reader.advance(sortValues.bytesRead);
    if (reader.readCollectionSize() !== 0)
        throw new Error("remote search unexpectedly returned matched queries");
    let index;
    if (reader.readBoolean()) {
        if (reader.readBoolean())
            reader.readText(); // node ID
        index = reader.readString(); // shard index name
        reader.readString(); // index UUID
        reader.readVInt(); // shard number
        reader.readOptionalString(); // cluster alias
    }
    if (reader.readCollectionSize() !== 0)
        throw new Error("remote search unexpectedly returned inner hits");
    if (id === undefined || index === undefined)
        throw new Error("remote search hit is missing its index or document ID");
    let source: Record<string, unknown> = {};
    if (sourceBytes.length > 0) {
        const parsed: unknown = JSON.parse(sourceBytes.toString("utf8"));
        if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
            throw new Error("remote search hit source must be a JSON object");
        }
        source = parsed as Record<string, unknown>;
    }
    if (version < 0n || version > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new RangeError("remote search hit version is outside the safe integer range");
    }
    return {
        id, index, score, version: Number(version), source,
        ...(sortValues.formatted.length === 0 ? {} : { sort: sortValues.formatted }),
    };
}
export function decodeRemoteSearchResponse(packet: ElasticsearchTransportPacket): RemoteSearchResponse {
    if ((packet.status & 0x02) !== 0) {
        throw new Error("remote cluster rejected the Elasticsearch search transport action");
    }
    if (packet.variableHeaderLength > packet.message.length)
        throw new Error("Elasticsearch search response header exceeds its message");
    const reader = new SearchTransportReader(packet.message, packet.variableHeaderLength);
    const hasTotalHits = reader.readBoolean();
    const totalHits = hasTotalHits ? Number(reader.readVLong()) : undefined;
    let totalHitsRelation: "eq" | "gte" | undefined;
    if (hasTotalHits) {
        const relation = reader.readByte();
        if (relation !== 0 && relation !== 1)
            throw new Error(`invalid search total-hits relation [${relation}]`);
        totalHitsRelation = relation === 0 ? "eq" : "gte";
    }
    const decodedMaxScore = reader.readFloat();
    const hits = Array.from({ length: reader.readCollectionSize() }, () => readSearchHit(reader));
    const sortFields = decodeSearchSortFieldMetadata(reader.buffer, reader.offset);
    reader.advance(sortFields.bytesRead);
    reader.readOptionalString(); // collapse field
    if (reader.readBoolean())
        throw new Error("remote search returned unsupported collapse values");
    const decodedAggregations = decodeSearchAggregationResults(reader.buffer, reader.offset);
    reader.advance(decodedAggregations.bytesRead);
    if (reader.readBoolean())
        throw new Error("remote search unexpectedly returned suggestions");
    const timedOut = reader.readBoolean();
    reader.readOptionalBoolean(); // terminated early
    if (reader.readBoolean())
        throw new Error("remote search unexpectedly returned profile data");
    reader.readVInt(); // reduce phases
    const totalShards = reader.readVInt();
    const successfulShards = reader.readVInt();
    const failedShards = reader.readCollectionSize();
    if (failedShards !== 0)
        throw new Error(`remote search returned [${failedShards}] failed shards`);
    reader.readVInt(); // CCS clusters
    reader.readVInt();
    const skippedShards = reader.readVInt();
    if (reader.readCollectionSize() !== 0)
        throw new Error("remote search returned unsupported CCS cluster details");
    const scrollId = reader.readOptionalString();
    const took = reader.readVLong();
    if (took > BigInt(Number.MAX_SAFE_INTEGER))
        throw new RangeError("remote search took time exceeds the safe integer range");
    reader.readVInt(); // skipped shards from the search response
    reader.readOptionalBytes(); // point-in-time ID
    if (packet.transportVersion >= SEARCH_DIRECTORY_METRICS && reader.readCollectionSize() !== 0) {
        throw new Error("remote search returned unsupported directory metrics");
    }
    if (reader.remaining !== 0)
        throw new Error(`remote search response has [${reader.remaining}] trailing bytes`);
    return {
        hits,
        ...(totalHits === undefined ? {} : { totalHits }),
        ...(totalHitsRelation === undefined ? {} : { totalHitsRelation }),
        ...(hits.length === 0 || !Number.isFinite(decodedMaxScore) ? {} : { maxScore: decodedMaxScore }),
        ...(scrollId === undefined ? {} : { scrollId }),
        ...(decodedAggregations.aggregations === undefined ? {} : { aggregations: decodedAggregations.aggregations }),
        timedOut,
        took: Number(took),
        totalShards,
        successfulShards,
        skippedShards,
    };
}
