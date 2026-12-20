import assert from "node:assert/strict";
import test from "node:test";

import {
  decodeFieldCapabilitiesRequestPayload,
  decodeFieldCapabilitiesResponse,
  encodeFieldCapabilitiesRequestPayload,
  encodeFieldCapabilitiesResponsePayload,
} from "../dist/core/field-caps-transport.js";

const transportVersion = 9_610_006;

test("field capabilities transport encodes 9.6 requests with runtime mappings", () => {
  const request = {
    indices: ["catalog"],
    fields: ["title*", "runtime_flag"],
    types: ["keyword"],
    filters: ["-metadata"],
    runtimeFields: {
      runtime_flag: { type: "boolean", script: { source: "emit(true)", params: { enabled: true } } },
      calculated: { type: "double", script: "emit(1.25)" },
    },
    clusterAlias: "warehouse",
  };
  const payload = encodeFieldCapabilitiesRequestPayload(request, transportVersion);
  const decoded = decodeFieldCapabilitiesRequestPayload(payload, transportVersion);
  assert.deepEqual(decoded, {
    ...request,
    includeUnmapped: false,
    mergeResults: false,
    includeEmptyFields: true,
    includeResolvedTo: false,
  });
});

test("field capabilities transport round-trips unmerged per-index responses", () => {
  const indexResponses = [{
    indexName: "catalog",
    fields: [{
      name: "title",
      type: "text",
      metadataField: false,
      searchable: true,
      aggregatable: false,
      dimension: false,
      meta: { source: "documents" },
      inference: false,
      indexAnalyzer: "standard",
      indexAnalyzerPositionIncrementGap: 128,
      passthrough: undefined,
    }],
    canMatch: true,
    indexMode: "standard",
    numberOfShards: 2,
    indexSettingsVersion: 5n,
    mappingVersion: 9n,
  }];
  const payload = encodeFieldCapabilitiesResponsePayload(indexResponses);
  const packet = {
    requestId: 1n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  };
  const decoded = decodeFieldCapabilitiesResponse(packet);
  assert.deepEqual(decoded.indexResponses, [{
    indexName: "catalog",
    fields: [{
      name: "title",
      type: "text",
      metadataField: false,
      searchable: true,
      aggregatable: false,
      dimension: false,
      meta: { source: "documents" },
      inference: false,
      indexAnalyzer: "standard",
      indexAnalyzerPositionIncrementGap: 128,
    }],
    canMatch: true,
    indexMode: "standard",
    numberOfShards: 2,
    indexSettingsVersion: 5n,
    mappingVersion: 9n,
  }]);
});

test("field capabilities transport skips resolved-index metadata in 9.6 responses", () => {
  const payload = encodeFieldCapabilitiesResponsePayload([]);
  const responseWithResolvedExpressions = Buffer.concat([
    payload.subarray(0, -1),
    Buffer.from([1, 0, 0]),
  ]);
  const decoded = decodeFieldCapabilitiesResponse({
    requestId: 2n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), responseWithResolvedExpressions]),
  });
  assert.deepEqual(decoded, { indexResponses: [] });
});
