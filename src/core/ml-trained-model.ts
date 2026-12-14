import { gzipSync, gunzipSync } from "node:zlib";
import { badRequest } from "./errors.js";
import type { MlTrainedModelRecord } from "./types.js";

type JsonRecord = Record<string, unknown>;

function asRecord(value: unknown): JsonRecord | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonRecord : undefined;
}

function readPath(value: unknown, path: string): unknown {
  return path.split(".").reduce<unknown>((current, segment) => {
    if (current === null || typeof current !== "object") return undefined;
    return (current as JsonRecord)[segment];
  }, value);
}

function readCompressedDefinition(compressed: string): { json?: JsonRecord; bytes: Buffer; uncompressedLength: number } {
  let bytes: Buffer;
  try {
    bytes = Buffer.from(compressed, "base64");
    if (bytes.length === 0) throw new Error("empty definition");
  } catch {
    throw badRequest("trained model [compressed_definition] must be valid base64 encoded gzip data");
  }
  try {
    const uncompressed = gunzipSync(bytes);
    try {
      const json = asRecord(JSON.parse(uncompressed.toString("utf8")));
      return json === undefined ? { bytes, uncompressedLength: uncompressed.byteLength } : { json, bytes, uncompressedLength: uncompressed.byteLength };
    } catch {
      return { bytes, uncompressedLength: uncompressed.byteLength };
    }
  } catch {
    throw badRequest("trained model [compressed_definition] must contain valid gzip data");
  }
}

function treeDefinition(definition: unknown): JsonRecord | undefined {
  const root = asRecord(definition);
  const trainedModel = asRecord(root?.trained_model);
  return trainedModel;
}

function validateTreeNode(node: unknown, nodeIndex: number): void {
  const record = asRecord(node);
  if (!record || record.node_index !== nodeIndex) throw badRequest("trained model tree nodes must be objects with unique integer [node_index] values");
  if (record.leaf_value !== undefined) {
    if (typeof record.leaf_value !== "number" || !Number.isFinite(record.leaf_value)) throw badRequest("trained model tree [leaf_value] must be finite");
    return;
  }
  if (!Number.isSafeInteger(record.split_feature) || !Number.isSafeInteger(record.left_child) || !Number.isSafeInteger(record.right_child)
    || typeof record.threshold !== "number" || !Number.isFinite(record.threshold)
    || typeof record.decision_type !== "string" || typeof record.default_left !== "boolean") {
    throw badRequest("non-leaf trained model tree nodes require [split_feature], [left_child], [right_child], [threshold], [decision_type], and [default_left]");
  }
}

function validateDefinition(definition: unknown): JsonRecord {
  const root = asRecord(definition);
  const trainedModel = treeDefinition(definition);
  if (!root || !trainedModel) throw badRequest("trained model [definition] requires [trained_model]");
  const modelType = trainedModel.tree ? "tree" : trainedModel.ensemble ? "ensemble" : undefined;
  if (!modelType) throw badRequest("TypeScript trained model inference supports [tree] and [ensemble] definitions");
  const model = asRecord(trainedModel[modelType]);
  if (!model) throw badRequest(`trained model [${modelType}] definition must be an object`);
  if (modelType === "tree") {
    if (!Array.isArray(model.feature_names) || !model.feature_names.every((name) => typeof name === "string")) {
      throw badRequest("trained model tree [feature_names] must be an array of strings");
    }
    if (!Array.isArray(model.tree_structure) || model.tree_structure.length === 0) {
      throw badRequest("trained model tree [tree_structure] must contain at least one node");
    }
    const seen = new Set<number>();
    for (const node of model.tree_structure) {
      const record = asRecord(node);
      const nodeIndex = record?.node_index;
      if (!Number.isSafeInteger(nodeIndex) || seen.has(nodeIndex as number)) {
        throw badRequest("trained model tree [node_index] values must be unique integers");
      }
      seen.add(nodeIndex as number);
      validateTreeNode(node, nodeIndex as number);
    }
    for (const node of model.tree_structure) {
      const record = asRecord(node)!;
      if (record.leaf_value === undefined
        && (!seen.has(record.left_child as number) || !seen.has(record.right_child as number))) {
        throw badRequest("trained model tree child nodes must exist in [tree_structure]");
      }
    }
  } else {
    if (!Array.isArray(model.trained_models) || model.trained_models.length === 0) {
      throw badRequest("trained model ensemble [trained_models] must contain at least one model");
    }
    for (const item of model.trained_models) validateDefinition({ trained_model: asRecord(item)?.tree || asRecord(item)?.ensemble ? item : { tree: item } });
  }
  return root;
}

export function normalizeMlTrainedModelConfig(modelId: string, rawBody: unknown): Record<string, unknown> {
  const body = asRecord(rawBody);
  if (!body) throw badRequest("trained model configuration must be an object");
  if (body.model_id !== undefined && body.model_id !== modelId) throw badRequest("trained model body [model_id] must match the path ID");
  if (body.definition !== undefined && body.compressed_definition !== undefined) {
    throw badRequest("trained model [definition] and [compressed_definition] cannot both be specified");
  }
  const config: Record<string, unknown> = structuredClone(body);
  delete config.model_id;
  if (body.definition !== undefined) config.definition = validateDefinition(body.definition);
  if (body.compressed_definition !== undefined) {
    if (typeof body.compressed_definition !== "string") throw badRequest("trained model [compressed_definition] must be a string");
    const decoded = readCompressedDefinition(body.compressed_definition);
    config.compressed_definition = body.compressed_definition;
    const decodedModel = asRecord(decoded.json?.trained_model);
    if (decoded.json && (decodedModel?.tree !== undefined || decodedModel?.ensemble !== undefined)) {
      config.definition = validateDefinition(decoded.json);
      config.model_size_bytes ??= decoded.bytes.length;
    }
  }
  const definition = asRecord(config.definition);
  const trainedModel = asRecord(definition?.trained_model);
  const modelType = body.model_type ?? (trainedModel?.tree || trainedModel?.ensemble ? "tree_ensemble" : undefined);
  if (modelType !== undefined && !["tree_ensemble", "lang_ident", "pytorch"].includes(String(modelType))) {
    throw badRequest("trained model [model_type] must be one of [tree_ensemble], [lang_ident], or [pytorch]");
  }
  if (trainedModel && modelType !== undefined && modelType !== "tree_ensemble") {
    throw badRequest("trained model [model_type] [tree_ensemble] is required for tree definitions");
  }
  if (modelType !== undefined) config.model_type = modelType;
  if (config.tags === undefined) config.tags = [];
  if (!Array.isArray(config.tags) || !config.tags.every((tag) => typeof tag === "string")) {
    throw badRequest("trained model [tags] must be an array of strings");
  }
  if (config.inference_config !== undefined && !asRecord(config.inference_config)) {
    throw badRequest("trained model [inference_config] must be an object");
  }
  return config;
}

export function completeMlTrainedModelDefinition(parts: Record<string, string>, totalParts: number): string | undefined {
  if (Object.keys(parts).length !== totalParts) return undefined;
  const chunks: Buffer[] = [];
  for (let index = 0; index < totalParts; index += 1) {
    const part = parts[String(index)];
    if (part === undefined) return undefined;
    chunks.push(Buffer.from(part, "base64"));
  }
  return Buffer.concat(chunks).toString("base64");
}

export function tryDecodeMlTrainedModelDefinition(compressed: string): JsonRecord | undefined {
  return readCompressedDefinition(compressed).json;
}

export function mlTrainedModelUncompressedDefinitionLength(compressed: string): number {
  return readCompressedDefinition(compressed).uncompressedLength;
}

export function trainedModelIsFullyDefined(model: MlTrainedModelRecord): boolean {
  if (model.config.definition !== undefined || model.config.compressed_definition !== undefined) return true;
  return model.definition_parts !== undefined && Object.keys(model.definition_parts.parts).length === model.definition_parts.total_parts;
}

export function mlTrainedModelResponse(
  model: MlTrainedModelRecord,
  options: { includeDefinition?: boolean; decompressDefinition?: boolean; includeDefinitionStatus?: boolean; excludeGenerated?: boolean } = {},
): Record<string, unknown> {
  const response: Record<string, unknown> = {
    ...structuredClone(model.config),
    model_id: model.model_id,
    create_time: model.create_time,
    fully_defined: trainedModelIsFullyDefined(model),
  };
  const metadata = asRecord(response.metadata) ?? {};
  response.metadata = { ...metadata, model_aliases: [...model.aliases].sort() };
  if (!options.includeDefinition) {
    delete response.definition;
    delete response.compressed_definition;
  } else if (options.decompressDefinition === false) {
    if (typeof response.compressed_definition !== "string" && response.definition !== undefined) {
      response.compressed_definition = gzipSync(Buffer.from(JSON.stringify(response.definition), "utf8")).toString("base64");
    }
    delete response.definition;
  } else if (response.definition === undefined && typeof response.compressed_definition === "string") {
    const decoded = tryDecodeMlTrainedModelDefinition(response.compressed_definition);
    if (decoded) response.definition = decoded;
  }
  if (options.includeDefinitionStatus) {
    response.definition_status = {
      fully_defined: trainedModelIsFullyDefined(model),
      definition_parts: model.definition_parts ? Object.keys(model.definition_parts.parts).length : undefined,
      total_definition_parts: model.definition_parts?.total_parts,
    };
  }
  if (options.excludeGenerated) {
    delete response.create_time;
    delete response.estimated_heap_memory_usage_bytes;
    delete response.estimated_operations;
    delete response.model_size_bytes;
    const responseMetadata = asRecord(response.metadata);
    if (responseMetadata) {
      const { model_aliases: _modelAliases, ...metadataWithoutGeneratedAliases } = responseMetadata;
      response.metadata = metadataWithoutGeneratedAliases;
    }
  }
  return response;
}

interface TreePrediction {
  value: number;
  featureValues: number[];
}

function evaluateTree(
  tree: JsonRecord,
  document: JsonRecord,
  fieldMap: JsonRecord,
  preprocessors: unknown[],
  ensembleFeatureNames: string[] = [],
): TreePrediction {
  const featureNames = Array.isArray(tree.feature_names)
    ? tree.feature_names.filter((name): name is string => typeof name === "string")
    : ensembleFeatureNames;
  const values = new Map<string, unknown>();
  for (const name of featureNames) {
    const mapped = typeof fieldMap[name] === "string" ? fieldMap[name] as string : name;
    values.set(name, readPath(document, mapped));
  }
  for (const item of preprocessors) {
    const processor = asRecord(item);
    if (!processor) continue;
    const kind = Object.keys(processor)[0];
    if (kind === undefined) continue;
    const definition = asRecord(processor[kind]);
    if (!definition || typeof definition.field !== "string") continue;
    const mapped = typeof fieldMap[definition.field] === "string" ? fieldMap[definition.field] as string : definition.field;
    const rawValue = readPath(document, mapped);
    const key = rawValue === undefined || rawValue === null ? "" : String(rawValue);
    if (kind === "frequency_encoding" && typeof definition.feature_name === "string") {
      const frequencies = asRecord(definition.frequency_map) ?? {};
      values.set(definition.feature_name, typeof frequencies[key] === "number" ? frequencies[key] : 0);
    } else if (kind === "target_mean_encoding" && typeof definition.feature_name === "string") {
      const targets = asRecord(definition.target_map) ?? {};
      values.set(definition.feature_name, typeof targets[key] === "number"
        ? targets[key]
        : typeof definition.default_value === "number" ? definition.default_value : 0);
    } else if (kind === "one_hot_encoding") {
      const hotMap = asRecord(definition.hot_map) ?? {};
      for (const featureName of Object.values(hotMap)) if (typeof featureName === "string") values.set(featureName, featureName === hotMap[key] ? 1 : 0);
    }
  }
  const featureValues = featureNames.map((name) => {
    const value = values.get(name);
    return typeof value === "number" && Number.isFinite(value) ? value : Number.NaN;
  });
  const nodes = Array.isArray(tree.tree_structure)
    ? tree.tree_structure.map(asRecord).filter((node): node is JsonRecord => node !== undefined)
    : [];
  const byId = new Map(nodes.map((node) => [Number(node.node_index), node]));
  let node = byId.get(0) ?? nodes.reduce<JsonRecord | undefined>((lowest, candidate) =>
    lowest === undefined || Number(candidate.node_index) < Number(lowest.node_index) ? candidate : lowest, undefined);
  for (let depth = 0; node && depth <= nodes.length; depth += 1) {
    if (typeof node.leaf_value === "number") return { value: node.leaf_value, featureValues };
    const featureIndex = Number(node.split_feature);
    const value = featureValues[featureIndex];
    const threshold = Number(node.threshold);
    const decision = String(node.decision_type).toLowerCase();
    let goLeft: boolean;
    if (value === undefined || !Number.isFinite(value)) goLeft = node.default_left === true;
    else if (["lt", "less_than"].includes(decision)) goLeft = value < threshold;
    else if (["lte", "less_than_or_equal", "le"].includes(decision)) goLeft = value <= threshold;
    else if (["gt", "greater_than"].includes(decision)) goLeft = value > threshold;
    else if (["gte", "greater_than_or_equal", "ge"].includes(decision)) goLeft = value >= threshold;
    else if (["eq", "equal"].includes(decision)) goLeft = value === threshold;
    else if (["neq", "not_equal"].includes(decision)) goLeft = value !== threshold;
    else throw badRequest(`unsupported trained model tree [decision_type] [${node.decision_type}]`);
    node = byId.get(Number(goLeft ? node.left_child : node.right_child));
  }
  throw badRequest("trained model tree contains an invalid child reference or a cycle");
}

function definitionTrainedModel(model: MlTrainedModelRecord): JsonRecord {
  const definition = asRecord(model.config.definition);
  const trainedModel = asRecord(definition?.trained_model);
  if (!trainedModel) {
    if (model.config.model_type === "pytorch" || model.config.model_type === "lang_ident") {
      throw badRequest(`trained model runtime [${String(model.config.model_type)}] is not available in this TypeScript server`);
    }
    throw badRequest(`trained model [${model.model_id}] has no runnable definition`);
  }
  return trainedModel;
}

export function inferMlTrainedModel(
  model: MlTrainedModelRecord,
  docs: unknown[],
  inferenceConfigOverride?: unknown,
): { inference_results: Array<Record<string, unknown>>; missing_all_fields_count: number } {
  if (!Array.isArray(docs) || docs.some((doc) => !asRecord(doc))) throw badRequest("trained model inference [docs] must be an array of objects");
  const trainedModel = definitionTrainedModel(model);
  const modelDefinition = asRecord(trainedModel.tree) ?? asRecord(trainedModel.ensemble);
  if (!modelDefinition) throw badRequest("trained model inference supports tree and ensemble definitions");
  const isEnsemble = trainedModel.ensemble !== undefined;
  const targetType = String(modelDefinition.target_type ?? trainedModel.target_type ?? "regression");
  if (targetType !== "regression" && targetType !== "classification") throw badRequest(`unsupported trained model [target_type] [${targetType}]`);
  const labels = Array.isArray(modelDefinition.classification_labels) ? modelDefinition.classification_labels.filter((label): label is string => typeof label === "string")
    : Array.isArray(trainedModel.classification_labels) ? trainedModel.classification_labels.filter((label): label is string => typeof label === "string") : [];
  const config = asRecord(inferenceConfigOverride) ?? asRecord(model.config.inference_config) ?? {};
  const taskConfig = asRecord(config[targetType]) ?? (targetType === "classification" ? asRecord(config.text_classification) : undefined) ?? {};
  const fieldMap = asRecord(taskConfig.field_map) ?? asRecord(model.config.default_field_map) ?? {};
  const preprocessors = Array.isArray(asRecord(model.config.definition)?.preprocessors) ? asRecord(model.config.definition)!.preprocessors as unknown[] : [];
  const inferenceResults: Array<Record<string, unknown>> = [];
  let missingAllFieldsCount = 0;

  for (const rawDoc of docs) {
    const document = asRecord(rawDoc)!;
    let prediction: number;
    let classProbabilities: Map<number, number> | undefined;
    let featureValues: number[] = [];
    if (isEnsemble) {
      const trees = Array.isArray(modelDefinition.trained_models) ? modelDefinition.trained_models : [];
      const predictions = trees.map((rawTree) => {
        const treeContainer = asRecord(rawTree);
        const tree = asRecord(treeContainer?.tree) ?? treeContainer;
        if (!tree) throw badRequest("trained model ensemble entries must contain a tree definition");
        const featureNames = Array.isArray(modelDefinition.feature_names)
          ? modelDefinition.feature_names.filter((name): name is string => typeof name === "string") : [];
        return evaluateTree(tree, document, fieldMap, preprocessors, featureNames);
      });
      featureValues = predictions[0]?.featureValues ?? [];
      const aggregate = asRecord(modelDefinition.aggregate_output) ?? {};
      const aggregateType = Object.keys(aggregate)[0] ?? "weighted_sum";
      const aggregateSettings = asRecord(aggregate[aggregateType]) ?? {};
      const weightsRaw = aggregateSettings.weights;
      const weights = Array.isArray(weightsRaw) ? weightsRaw.map((value) => Number(value)) : predictions.map(() => typeof weightsRaw === "number" ? weightsRaw : 1);
      if (targetType === "classification" && aggregateType === "weighted_mode") {
        classProbabilities = new Map<number, number>();
        predictions.forEach((entry, index) => {
          const label = Math.round(entry.value);
          classProbabilities!.set(label, (classProbabilities!.get(label) ?? 0) + (weights[index] ?? 1));
        });
        const total = [...classProbabilities.values()].reduce((sum, value) => sum + value, 0) || 1;
        for (const [label, weight] of classProbabilities) classProbabilities.set(label, weight / total);
        prediction = [...classProbabilities].sort((left, right) => right[1] - left[1])[0]?.[0] ?? 0;
      } else {
        const score = predictions.reduce((sum, entry, index) => sum + entry.value * (weights[index] ?? 1), 0);
        if (targetType === "classification" && aggregateType === "logistic_regression") {
          const probability = 1 / (1 + Math.exp(-score));
          classProbabilities = new Map([[0, 1 - probability], [1, probability]]);
          prediction = probability >= 0.5 ? 1 : 0;
        } else if (targetType === "classification" && aggregateType === "exponent") {
          const probability = 1 / (1 + Math.exp(-score));
          classProbabilities = new Map([[0, 1 - probability], [1, probability]]);
          prediction = probability >= 0.5 ? 1 : 0;
        } else {
          prediction = score;
        }
      }
    } else {
      const tree = asRecord(trainedModel.tree)!;
      const result = evaluateTree(tree, document, fieldMap, preprocessors);
      prediction = result.value;
      featureValues = result.featureValues;
      if (targetType === "classification") {
        const classIndex = Math.round(prediction);
        classProbabilities = new Map([[classIndex, 1]]);
      }
    }
    if (featureValues.length > 0 && featureValues.every((value) => !Number.isFinite(value))) missingAllFieldsCount += 1;

    let predictedValue: unknown = prediction;
    const result: Record<string, unknown> = {};
    if (targetType === "classification") {
      const classIndex = Math.round(prediction);
      const className = labels[classIndex];
      const predictionFieldType = String(taskConfig.prediction_field_type ?? (className === undefined ? "number" : "string"));
      predictedValue = className ?? prediction;
      if (predictionFieldType === "number") predictedValue = prediction;
      else if (predictionFieldType === "string") predictedValue = className ?? String(prediction);
      else if (predictionFieldType === "boolean") predictedValue = classIndex === 1;
      result.prediction_probability = classProbabilities?.get(classIndex) ?? 1;
      const topCount = Math.max(0, Math.floor(Number(taskConfig.num_top_classes ?? 0)));
      if (topCount > 0) {
        result.top_classes = [...(classProbabilities ?? new Map([[classIndex, 1]]))]
          .sort((left, right) => right[1] - left[1])
          .slice(0, topCount)
          .map(([index, probability]) => ({
            class_name: labels[index] ?? String(index),
            class_probability: probability,
            class_score: probability,
          }));
      }
    }
    result.predicted_value = predictedValue;
    inferenceResults.push(result);
  }
  return { inference_results: inferenceResults, missing_all_fields_count: missingAllFieldsCount };
}
