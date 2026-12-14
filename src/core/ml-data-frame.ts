import { badRequest } from "./errors.js";

export interface MlDataFrameInputDocument {
  _index: string;
  _id: string;
  _source: Record<string, unknown>;
}

export interface MlDataFrameAnalyticsResult {
  outputs: Array<{ id: string; source: Record<string, unknown> }>;
  featureNames: string[];
  documentsProcessed: number;
  trainingDocuments: number;
  modelBytes: number;
}

interface FeatureDefinition {
  name: string;
  kind: "numeric" | "categorical";
  mean?: number;
  deviation?: number;
  categories?: unknown[];
}

interface TrainingRow {
  document: MlDataFrameInputDocument;
  featureValues: Record<string, unknown>;
  vector: number[];
  target?: unknown;
  training: boolean;
}

const asObject = (value: unknown): Record<string, unknown> | undefined =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;

function clone<T>(value: T): T {
  return structuredClone(value);
}

function readField(source: Record<string, unknown>, path: string): unknown {
  let value: unknown = source;
  for (const segment of path.split(".")) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
    value = (value as Record<string, unknown>)[segment];
  }
  return value;
}

function writeField(source: Record<string, unknown>, path: string, value: unknown): void {
  const segments = path.split(".").filter(Boolean);
  if (segments.length === 0) return;
  let target = source;
  for (const segment of segments.slice(0, -1)) {
    const existing = target[segment];
    if (existing === null || typeof existing !== "object" || Array.isArray(existing)) target[segment] = {};
    target = target[segment] as Record<string, unknown>;
  }
  target[segments.at(-1)!] = clone(value);
}

function deleteField(source: Record<string, unknown>, path: string): void {
  const segments = path.split(".").filter(Boolean);
  let target: Record<string, unknown> = source;
  for (const segment of segments.slice(0, -1)) {
    const next = target[segment];
    if (next === null || typeof next !== "object" || Array.isArray(next)) return;
    target = next as Record<string, unknown>;
  }
  if (segments.length > 0) delete target[segments.at(-1)!];
}

function fieldPatterns(value: unknown): string[] {
  if (typeof value === "string") return [value];
  return Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : [];
}

function matchesFieldPattern(pattern: string, field: string): boolean {
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".");
  return new RegExp(`^${escaped}$`).test(field);
}

function filteredSource(source: Record<string, unknown>, config: Record<string, unknown>): Record<string, unknown> {
  const sourceConfig = asObject(asObject(config.source)?._source) ?? {};
  const includes = fieldPatterns(sourceConfig.includes ?? sourceConfig.include);
  const excludes = fieldPatterns(sourceConfig.excludes ?? sourceConfig.exclude);
  const filtered: Record<string, unknown> = includes.length === 0 ? clone(source) : {};
  if (includes.length > 0) {
    for (const path of leafFields(source)) {
      if (includes.some((pattern) => matchesFieldPattern(pattern, path))) writeField(filtered, path, readField(source, path));
    }
  }
  for (const path of leafFields(filtered)) {
    if (excludes.some((pattern) => matchesFieldPattern(pattern, path))) deleteField(filtered, path);
  }
  return filtered;
}

function leafFields(value: unknown, prefix = ""): string[] {
  const record = asObject(value);
  if (!record) return prefix ? [prefix] : [];
  return Object.entries(record).flatMap(([key, child]) => {
    const path = prefix ? `${prefix}.${key}` : key;
    const nested = asObject(child);
    return nested ? leafFields(nested, path) : [path];
  });
}

function selectedFeatures(
  config: Record<string, unknown>,
  documents: MlDataFrameInputDocument[],
  dependentVariable?: string,
): FeatureDefinition[] {
  const analyzedFields = asObject(config.analyzed_fields) ?? {};
  const includes = fieldPatterns(analyzedFields.includes);
  const excludes = fieldPatterns(analyzedFields.excludes);
  const sourceFilter = asObject(asObject(config.source)?._source) ?? {};
  const sourceIncludes = fieldPatterns(sourceFilter.includes ?? sourceFilter.include);
  const sourceExcludes = fieldPatterns(sourceFilter.excludes ?? sourceFilter.exclude);
  const candidates = includes.length > 0
    ? includes
    : [...new Set(documents.flatMap((document) => leafFields(document._source)))].sort();
  const features: FeatureDefinition[] = [];
  let vectorWidth = 0;
  for (const name of candidates) {
    if (vectorWidth >= 64) break;
    if (name === dependentVariable || name.startsWith("_")
      || includes.length > 0 && !includes.some((pattern) => matchesFieldPattern(pattern, name))
      || sourceIncludes.length > 0 && !sourceIncludes.some((pattern) => matchesFieldPattern(pattern, name))
      || excludes.some((pattern) => matchesFieldPattern(pattern, name))
      || sourceExcludes.some((pattern) => matchesFieldPattern(pattern, name))) continue;
    const values = documents.map((document) => readField(document._source, name)).filter((value) => value !== undefined && value !== null);
    if (values.length === 0) continue;
    if (values.every((value) => typeof value === "number" && Number.isFinite(value))) {
      const numeric = values as number[];
      const mean = numeric.reduce((sum, value) => sum + value, 0) / numeric.length;
      const variance = numeric.reduce((sum, value) => sum + (value - mean) ** 2, 0) / Math.max(1, numeric.length);
      features.push({ name, kind: "numeric", mean, deviation: Math.sqrt(variance) || 1 });
      vectorWidth += 1;
      continue;
    }
    if (values.every((value) => typeof value === "string" || typeof value === "boolean")) {
      const categories = [...new Map(values.map((value) => [JSON.stringify(value), value])).values()]
        .sort((left, right) => String(left).localeCompare(String(right)));
      if (categories.length <= 32 && vectorWidth + categories.length <= 64) {
        features.push({ name, kind: "categorical", categories });
        vectorWidth += categories.length;
      }
    }
  }
  return features;
}

function encodeFeatures(
  document: MlDataFrameInputDocument,
  features: FeatureDefinition[],
): { vector: number[]; values: Record<string, unknown> } {
  const vector: number[] = [];
  const values: Record<string, unknown> = {};
  for (const feature of features) {
    const value = readField(document._source, feature.name);
    values[feature.name] = value ?? null;
    if (feature.kind === "numeric") {
      const numeric = typeof value === "number" && Number.isFinite(value) ? value : feature.mean ?? 0;
      vector.push((numeric - (feature.mean ?? 0)) / (feature.deviation || 1));
    } else {
      for (const category of feature.categories ?? []) vector.push(value === category ? 1 : 0);
    }
  }
  return { vector, values };
}

function seededTrainingSelection(documents: MlDataFrameInputDocument[], percent: number, seed: number): Set<string> {
  const threshold = Math.max(1, Math.min(10_000, Math.round(percent * 100)));
  const selected = new Set<string>();
  for (const document of documents) {
    let hash = seed | 0;
    for (const character of `${document._index}\0${document._id}`) hash = Math.imul(hash ^ character.charCodeAt(0), 16_777_619);
    if ((hash >>> 0) % 10_000 < threshold) selected.add(`${document._index}\0${document._id}`);
  }
  if (selected.size === 0 && documents[0]) selected.add(`${documents[0]._index}\0${documents[0]._id}`);
  return selected;
}

function solveLinearSystem(matrix: number[][], vector: number[]): number[] {
  const size = vector.length;
  const augmented = matrix.map((row, index) => [...row, vector[index] ?? 0]);
  for (let column = 0; column < size; column += 1) {
    let pivot = column;
    for (let row = column + 1; row < size; row += 1) {
      if (Math.abs(augmented[row]![column]!) > Math.abs(augmented[pivot]![column]!)) pivot = row;
    }
    if (Math.abs(augmented[pivot]![column]!) < 1e-10) augmented[pivot]![column] = 1e-6;
    [augmented[column], augmented[pivot]] = [augmented[pivot]!, augmented[column]!];
    const divisor = augmented[column]![column] || 1e-6;
    for (let entry = column; entry <= size; entry += 1) augmented[column]![entry] = augmented[column]![entry]! / divisor;
    for (let row = 0; row < size; row += 1) {
      if (row === column) continue;
      const factor = augmented[row]![column]!;
      for (let entry = column; entry <= size; entry += 1) {
        augmented[row]![entry] = augmented[row]![entry]! - factor * augmented[column]![entry]!;
      }
    }
  }
  return augmented.map((row) => row[size] ?? 0);
}

function regressionWeights(rows: TrainingRow[], vectorSize: number): number[] {
  const width = vectorSize + 1;
  const matrix = Array.from({ length: width }, () => Array.from({ length: width }, () => 0));
  const target = Array.from({ length: width }, () => 0);
  for (const row of rows) {
    const y = Number(row.target);
    if (!Number.isFinite(y)) continue;
    const vector = [1, ...row.vector];
    for (let left = 0; left < width; left += 1) {
      target[left] = (target[left] ?? 0) + vector[left]! * y;
      for (let right = 0; right < width; right += 1) {
        matrix[left]![right] = (matrix[left]![right] ?? 0) + vector[left]! * vector[right]!;
      }
    }
  }
  for (let index = 1; index < width; index += 1) matrix[index]![index] = (matrix[index]![index] ?? 0) + 1e-6;
  return solveLinearSystem(matrix, target);
}

function dot(left: number[], right: number[]): number {
  return left.reduce((sum, value, index) => sum + value * (right[index] ?? 0), 0);
}

function trainingPercent(analysis: Record<string, unknown>): number {
  const raw = analysis.training_percent ?? 100;
  const parsed = Number(raw);
  return Number.isFinite(parsed) ? Math.max(1, Math.min(100, parsed)) : 100;
}

function probabilityFromDistances(distances: number[]): number[] {
  if (distances.length === 0) return [];
  const maximum = Math.max(...distances.map((distance) => -distance));
  const scores = distances.map((distance) => Math.exp(Math.max(-700, -distance - maximum)));
  const sum = scores.reduce((total, score) => total + score, 0) || 1;
  return scores.map((score) => score / sum);
}

export function normalizeMlDataFrameAnalyticsConfig(
  id: string | undefined,
  raw: unknown,
  previous?: Record<string, unknown>,
  requireDestination = true,
): Record<string, unknown> {
  const supplied = asObject(raw);
  if (!supplied) throw badRequest("data frame analytics configuration must be an object");
  const config: Record<string, unknown> = { ...(previous ?? {}), ...supplied };
  for (const key of ["source", "dest", "analysis", "analyzed_fields", "limits", "_meta"] as const) {
    const patch = asObject(supplied[key]);
    const old = asObject(previous?.[key]);
    if (patch && old) config[key] = { ...old, ...patch };
  }
  if (id !== undefined && !/^[a-z0-9](?:[a-z0-9_-]*[a-z0-9])?$/.test(id)) {
    throw badRequest("data frame analytics job ID must contain lowercase alphanumeric characters, hyphens, or underscores and start and end with an alphanumeric character");
  }
  const source = asObject(config.source);
  const sourceIndex = source?.index;
  if (sourceIndex === undefined || (typeof sourceIndex !== "string" && !Array.isArray(sourceIndex))) {
    throw badRequest("data frame analytics configuration requires [source.index]");
  }
  if ((typeof sourceIndex === "string" && sourceIndex.length === 0)
    || (Array.isArray(sourceIndex) && (sourceIndex.length === 0 || !sourceIndex.every((index) => typeof index === "string" && index.length > 0)))) {
    throw badRequest("data frame analytics [source.index] must name at least one index");
  }
  if (source?.query !== undefined && !asObject(source.query)) throw badRequest("data frame analytics [source.query] must be an object");
  const destination = asObject(config.dest);
  if (requireDestination && (typeof destination?.index !== "string" || destination.index.length === 0)) {
    throw badRequest("data frame analytics configuration requires [dest.index]");
  }
  if (!requireDestination && destination?.index !== undefined && (typeof destination.index !== "string" || destination.index.length === 0)) {
    throw badRequest("data frame analytics [dest.index] must be a non-empty string");
  }
  const analysis = asObject(config.analysis);
  const selectedAnalysis = analysis ? Object.keys(analysis).filter((name) => ["classification", "regression", "outlier_detection"].includes(name)) : [];
  if (selectedAnalysis.length !== 1 || !analysis || !asObject(analysis[selectedAnalysis[0]!])) {
    throw badRequest("data frame analytics [analysis] must define exactly one of [classification], [regression], or [outlier_detection]");
  }
  const analysisType = selectedAnalysis[0]!;
  const analysisOptions = asObject(analysis[analysisType])!;
  if (analysisType !== "outlier_detection" && (typeof analysisOptions.dependent_variable !== "string" || analysisOptions.dependent_variable.length === 0)) {
    throw badRequest(`data frame analytics [analysis.${analysisType}.dependent_variable] is required`);
  }
  const normalized = {
    ...config,
    source: { query: { match_all: {} }, ...source },
    analysis,
    ...(destination ? { dest: { results_field: "ml", ...destination } } : {}),
  };
  return normalized;
}

export function previewMlDataFrameAnalytics(
  config: Record<string, unknown>,
  documents: MlDataFrameInputDocument[],
  limit = 100,
): { feature_values: Array<Record<string, unknown>> } {
  const analysis = asObject(config.analysis) ?? {};
  const selected = Object.entries(analysis).find(([name]) => ["classification", "regression", "outlier_detection"].includes(name));
  const analysisConfig = asObject(selected?.[1]) ?? {};
  const dependentVariable = typeof analysisConfig.dependent_variable === "string" ? analysisConfig.dependent_variable : undefined;
  const features = selectedFeatures(config, documents, dependentVariable);
  const featureValues = documents.slice(0, Math.max(0, limit)).map((document) => encodeFeatures(document, features).values);
  return { feature_values: featureValues };
}

export function explainMlDataFrameAnalytics(config: Record<string, unknown>, documents: MlDataFrameInputDocument[]): Record<string, unknown> {
  const preview = previewMlDataFrameAnalytics(config, documents, 0);
  const analysis = asObject(config.analysis) ?? {};
  const selected = Object.entries(analysis).find(([name]) => ["classification", "regression", "outlier_detection"].includes(name));
  const analysisConfig = asObject(selected?.[1]) ?? {};
  const dependentVariable = typeof analysisConfig.dependent_variable === "string" ? analysisConfig.dependent_variable : undefined;
  const featureNames = selectedFeatures(config, documents, dependentVariable).map((feature) => feature.name);
  const modelMemoryBytes = documents.length * Math.max(1, featureNames.length) * 16;
  return {
    field_selection: { included: featureNames, excluded: [] },
    memory_estimation: {
      expected_memory_with_disk_in_bytes: modelMemoryBytes,
      expected_memory_without_disk_in_bytes: modelMemoryBytes,
      expected_memory_with_disk: `${modelMemoryBytes}b`,
      expected_memory_without_disk: `${modelMemoryBytes}b`,
    },
    feature_values: preview.feature_values,
  };
}

export function runMlDataFrameAnalytics(
  id: string,
  config: Record<string, unknown>,
  documents: MlDataFrameInputDocument[],
): MlDataFrameAnalyticsResult {
  if (documents.length > 100_000) throw badRequest("data frame analytics currently supports at most 100000 source documents per run");
  const analysis = asObject(config.analysis) ?? {};
  const selected = Object.entries(analysis).find(([name]) => ["classification", "regression", "outlier_detection"].includes(name));
  if (!selected) throw badRequest("data frame analytics requires a supported analysis configuration");
  const [analysisType, rawAnalysis] = selected;
  const analysisOptions = asObject(rawAnalysis) ?? {};
  const dependentVariable = typeof analysisOptions.dependent_variable === "string" ? analysisOptions.dependent_variable : undefined;
  const features = selectedFeatures(config, documents, dependentVariable);
  const seed = Number.isSafeInteger(analysisOptions.randomize_seed) ? Number(analysisOptions.randomize_seed) : 0;
  const trainingIds = seededTrainingSelection(documents, trainingPercent(analysisOptions), seed);
  const rows: TrainingRow[] = documents.map((document) => {
    const encoded = encodeFeatures(document, features);
    return {
      document,
      featureValues: encoded.values,
      vector: encoded.vector,
      ...(dependentVariable === undefined ? {} : { target: readField(document._source, dependentVariable) }),
      training: trainingIds.has(`${document._index}\0${document._id}`),
    };
  });
  const trainRows = rows.filter((row) => row.training && row.target !== null && row.target !== undefined);
  const destination = asObject(config.dest) ?? {};
  const resultsField = typeof destination.results_field === "string" && destination.results_field.length > 0 ? destination.results_field : "ml";
  const outputs: MlDataFrameAnalyticsResult["outputs"] = [];

  if (analysisType === "regression") {
    const labelledRows = trainRows.filter((row) => typeof row.target === "number" && Number.isFinite(row.target));
    if (labelledRows.length === 0) throw badRequest("data frame regression analysis requires numeric dependent variable values");
    const weights = regressionWeights(labelledRows, features.reduce((size, feature) => size + (feature.kind === "numeric" ? 1 : feature.categories?.length ?? 0), 0));
    const residuals = labelledRows.map((row) => Number(row.target) - dot([1, ...row.vector], weights));
    const residualDeviation = Math.sqrt(residuals.reduce((sum, value) => sum + value * value, 0) / Math.max(1, residuals.length));
    for (const row of rows) {
      const predicted = dot([1, ...row.vector], weights);
      const probability = row.target === undefined || row.target === null ? 0
        : Math.exp(-0.5 * (Math.abs(predicted - Number(row.target)) / (residualDeviation || 1)) ** 2);
      const source = filteredSource(row.document._source, config);
      writeField(source, `${resultsField}.predicted_value`, predicted);
      writeField(source, `${resultsField}.prediction_probability`, probability);
      writeField(source, `${resultsField}.is_training`, row.training);
      outputs.push({ id: row.document._id, source });
    }
  } else if (analysisType === "classification") {
    const labelledRows = trainRows.filter((row) => ["string", "number", "boolean"].includes(typeof row.target));
    if (labelledRows.length === 0) throw badRequest("data frame classification analysis requires dependent variable values");
    const classes = [...new Set(labelledRows.map((row) => JSON.stringify(row.target)))];
    if (classes.length === 0) throw badRequest("data frame classification analysis requires at least one class");
    const centroids = classes.map((encodedClass) => {
      const classRows = labelledRows.filter((row) => JSON.stringify(row.target) === encodedClass);
      const width = classRows[0]?.vector.length ?? 0;
      const center = Array.from({ length: width }, (_, index) => classRows.reduce((sum, row) => sum + (row.vector[index] ?? 0), 0) / classRows.length);
      return { value: JSON.parse(encodedClass) as unknown, center };
    });
    for (const row of rows) {
      const distances = centroids.map(({ center }) => row.vector.reduce((sum, value, index) => sum + (value - (center[index] ?? 0)) ** 2, 0));
      const probabilities = probabilityFromDistances(distances);
      const winner = probabilities.reduce((best, probability, index) => probability > probabilities[best]! ? index : best, 0);
      const source = filteredSource(row.document._source, config);
      writeField(source, `${resultsField}.predicted_value`, centroids[winner]!.value);
      writeField(source, `${resultsField}.prediction_probability`, probabilities[winner] ?? 1);
      writeField(source, `${resultsField}.is_training`, row.training);
      outputs.push({ id: row.document._id, source });
    }
  } else {
    if (rows.length === 0) throw badRequest("data frame outlier detection requires source documents");
    const meanVector = Array.from({ length: rows[0]?.vector.length ?? 0 }, (_, index) => rows.reduce((sum, row) => sum + (row.vector[index] ?? 0), 0) / rows.length);
    const distances = rows.map((row) => Math.sqrt(row.vector.reduce((sum, value, index) => sum + (value - (meanVector[index] ?? 0)) ** 2, 0)));
    const meanDistance = distances.reduce((sum, distance) => sum + distance, 0) / distances.length;
    const distanceDeviation = Math.sqrt(distances.reduce((sum, distance) => sum + (distance - meanDistance) ** 2, 0) / distances.length);
    for (const row of rows) {
      const deviations = row.vector.map((value, index) => Math.abs(value - (meanVector[index] ?? 0)));
      const norm = Math.sqrt(deviations.reduce((sum, value) => sum + value * value, 0));
      const distanceScore = distanceDeviation === 0 ? 0 : (norm - meanDistance) / distanceDeviation;
      const score = 1 / (1 + Math.exp(-2 * (distanceScore - 2)));
      const featureInfluence: Record<string, number> = {};
      let featureOffset = 0;
      for (const feature of features) {
        if (feature.kind === "numeric") featureInfluence[feature.name] = deviations[featureOffset] ?? 0;
        featureOffset += feature.kind === "numeric" ? 1 : feature.categories?.length ?? 0;
      }
      const source = filteredSource(row.document._source, config);
      writeField(source, `${resultsField}.outlier_score`, score);
      writeField(source, `${resultsField}.feature_influence`, featureInfluence);
      outputs.push({ id: row.document._id, source });
    }
  }

  const trainingDocuments = rows.filter((row) => row.training).length;
  const modelBytes = Buffer.byteLength(JSON.stringify({ features, analysisType, trainingDocuments }), "utf8");
  return {
    outputs: outputs.map((output, index) => ({
      id: documents.length > 1 && new Set(documents.map((document) => document._id)).size !== documents.length
        ? `${documents[index]!._index}:${output.id}` : output.id,
      source: output.source,
    })),
    featureNames: features.map((feature) => feature.name),
    documentsProcessed: rows.length,
    trainingDocuments,
    modelBytes,
  };
}

function areaUnderRoc(samples: Array<{ positive: boolean; score: number }>): number {
  const positives = samples.filter((sample) => sample.positive).length;
  const negatives = samples.length - positives;
  if (positives === 0 || negatives === 0) return 0;
  const sorted = [...samples].sort((left, right) => right.score - left.score);
  let truePositive = 0;
  let falsePositive = 0;
  let previousTruePositive = 0;
  let previousFalsePositive = 0;
  let area = 0;
  let previousScore = Number.POSITIVE_INFINITY;
  for (const sample of sorted) {
    if (sample.score !== previousScore) {
      area += ((falsePositive - previousFalsePositive) / negatives)
        * ((truePositive + previousTruePositive) / (2 * positives));
      previousTruePositive = truePositive;
      previousFalsePositive = falsePositive;
      previousScore = sample.score;
    }
    if (sample.positive) truePositive += 1;
    else falsePositive += 1;
  }
  return Math.max(0, Math.min(1, area + ((falsePositive - previousFalsePositive) / negatives)
    * ((truePositive + previousTruePositive) / (2 * positives))));
}

export function evaluateMlDataFrameAnalytics(
  config: Record<string, unknown>,
  documents: MlDataFrameInputDocument[],
): Record<string, unknown> {
  const evaluation = asObject(config.evaluation);
  if (!evaluation) throw badRequest("data frame evaluation requires [evaluation]");
  const types = Object.keys(evaluation).filter((name) => ["classification", "regression", "outlier_detection"].includes(name));
  if (types.length !== 1) throw badRequest("data frame evaluation must define exactly one supported analysis type");
  const type = types[0]!;
  const options = asObject(evaluation[type]) ?? {};
  const actualField = options.actual_field;
  if (typeof actualField !== "string" || actualField.length === 0) throw badRequest(`[evaluation.${type}.actual_field] is required`);
  const metrics = asObject(options.metrics) ?? {};
  if (type === "regression") {
    const predictedField = options.predicted_field;
    if (typeof predictedField !== "string" || predictedField.length === 0) throw badRequest("regression evaluation requires [predicted_field]");
    const pairs = documents.flatMap((document) => {
      const actual = Number(readField(document._source, actualField));
      const predicted = Number(readField(document._source, predictedField));
      return Number.isFinite(actual) && Number.isFinite(predicted) ? [{ actual, predicted }] : [];
    });
    if (pairs.length === 0) throw badRequest("regression evaluation found no documents with numeric actual and predicted values");
    const mean = pairs.reduce((sum, pair) => sum + pair.actual, 0) / pairs.length;
    const mse = pairs.reduce((sum, pair) => sum + (pair.actual - pair.predicted) ** 2, 0) / pairs.length;
    const variance = pairs.reduce((sum, pair) => sum + (pair.actual - mean) ** 2, 0);
    const metricsResult: Record<string, unknown> = {};
    if (Object.keys(metrics).length === 0 || "mse" in metrics) metricsResult.mse = { value: mse };
    if (Object.keys(metrics).length === 0 || "r_squared" in metrics) metricsResult.r_squared = { value: variance === 0 ? 1 : 1 - mse * pairs.length / variance };
    if ("msle" in metrics) {
      const offset = Number(asObject(metrics.msle)?.offset ?? 0);
      metricsResult.msle = { value: pairs.reduce((sum, pair) => sum
        + (Math.log1p(Math.max(0, pair.actual + offset)) - Math.log1p(Math.max(0, pair.predicted + offset))) ** 2, 0) / pairs.length };
    }
    if ("huber" in metrics) {
      const delta = Number(asObject(metrics.huber)?.delta ?? 1);
      metricsResult.huber = { value: pairs.reduce((sum, pair) => {
        const error = Math.abs(pair.actual - pair.predicted);
        return sum + (error <= delta ? 0.5 * error * error : delta * (error - 0.5 * delta));
      }, 0) / pairs.length };
    }
    return { regression: metricsResult };
  }

  const predictedField = options.predicted_field;
  const probabilityField = options.predicted_probability_field;
  const className = asObject(metrics.auc_roc)?.class_name;
  const samples = documents.flatMap((document) => {
    const actual = readField(document._source, actualField);
    if (actual === undefined || actual === null) return [];
    const predicted = typeof predictedField === "string" ? readField(document._source, predictedField) : undefined;
    const rawProbability = typeof probabilityField === "string" ? readField(document._source, probabilityField) : undefined;
    const classProbability = asObject(rawProbability)?.[String(className ?? actual)];
    const score = typeof classProbability === "number" ? classProbability
      : typeof rawProbability === "number" ? rawProbability
        : predicted === actual ? 1 : 0;
    return [{ actual, predicted, score }];
  });
  if (samples.length === 0) throw badRequest("classification evaluation found no documents with actual values");
  const result: Record<string, unknown> = {};
  const classes = [...new Set(samples.flatMap((sample) => [sample.actual, sample.predicted]
    .filter((value) => value !== undefined && value !== null).map((value) => String(value))))].sort();
  if (type === "classification" && Object.keys(metrics).some((name) => name !== "auc_roc")
    && typeof predictedField !== "string") {
    throw badRequest("classification metrics require [predicted_field]");
  }
  if ("auc_roc" in metrics) {
    const positiveClass = className ?? String(samples[0]!.actual);
    const ordered = [...samples].sort((left, right) => right.score - left.score);
    const positives = samples.filter((sample) => String(sample.actual) === String(positiveClass)).length;
    const negatives = samples.length - positives;
    let truePositive = 0;
    let falsePositive = 0;
    const curve: Array<{ tpr: number; fpr: number; threshold: number }> = [
      { tpr: 0, fpr: 0, threshold: Number.POSITIVE_INFINITY },
    ];
    for (const sample of ordered) {
      if (String(sample.actual) === String(positiveClass)) truePositive += 1;
      else falsePositive += 1;
      curve.push({
        tpr: positives === 0 ? 0 : truePositive / positives,
        fpr: negatives === 0 ? 0 : falsePositive / negatives,
        threshold: sample.score,
      });
    }
    result.auc_roc = {
      value: areaUnderRoc(samples.map((sample) => ({ positive: String(sample.actual) === String(positiveClass), score: sample.score }))),
      ...(asObject(metrics.auc_roc)?.include_curve === true ? { curve } : {}),
    };
  }
  if ("multiclass_confusion_matrix" in metrics || (type === "classification" && Object.keys(metrics).length === 0)) {
    const counts = new Map<string, Map<string, number>>();
    for (const sample of samples) {
      const actual = String(sample.actual);
      const predicted = String(sample.predicted ?? "");
      const row = counts.get(actual) ?? new Map<string, number>();
      row.set(predicted, (row.get(predicted) ?? 0) + 1);
      counts.set(actual, row);
    }
    result.multiclass_confusion_matrix = {
      confusion_matrix: classes.map((actual) => {
        const predictions = counts.get(actual) ?? new Map<string, number>();
        return {
          actual_class: actual,
          actual_class_doc_count: [...predictions.values()].reduce((sum, count) => sum + count, 0),
          predicted_classes: classes.map((predicted) => ({ predicted_class: predicted, count: predictions.get(predicted) ?? 0 })),
          other_predicted_class_doc_count: 0,
        };
      }),
    };
  }
  if (type === "classification" && typeof predictedField === "string") {
    const classMetrics = classes.map((name) => {
      const truePositive = samples.filter((sample) => String(sample.actual) === name && String(sample.predicted) === name).length;
      const actualCount = samples.filter((sample) => String(sample.actual) === name).length;
      const predictedCount = samples.filter((sample) => String(sample.predicted) === name).length;
      return {
        class_name: name,
        precision: predictedCount === 0 ? 0 : truePositive / predictedCount,
        recall: actualCount === 0 ? 0 : truePositive / actualCount,
        accuracy: samples.length === 0 ? 0 : 1 - (actualCount + predictedCount - 2 * truePositive) / samples.length,
      };
    });
    if ("precision" in metrics) result.precision = {
      classes: classMetrics.map(({ class_name, precision }) => ({ class_name, value: precision })),
      avg_precision: classMetrics.length === 0 ? 0 : classMetrics.reduce((sum, entry) => sum + entry.precision, 0) / classMetrics.length,
    };
    if ("recall" in metrics) result.recall = {
      classes: classMetrics.map(({ class_name, recall }) => ({ class_name, value: recall })),
      avg_recall: classMetrics.length === 0 ? 0 : classMetrics.reduce((sum, entry) => sum + entry.recall, 0) / classMetrics.length,
    };
    if ("accuracy" in metrics) result.accuracy = {
      classes: classMetrics.map(({ class_name, accuracy }) => ({ class_name, value: accuracy })),
      overall_accuracy: samples.filter((sample) => sample.actual === sample.predicted).length / samples.length,
    };
  }
  if (type === "outlier_detection" || "confusion_matrix" in metrics) {
    const requestedThresholds = new Set<number>();
    for (const name of ["confusion_matrix", "precision", "recall"]) {
      const values = asObject(metrics[name]);
      for (const threshold of Object.keys(values ?? {})) {
        const parsed = Number(threshold);
        if (Number.isFinite(parsed) && parsed >= 0 && parsed <= 1) requestedThresholds.add(parsed);
      }
    }
    if (requestedThresholds.size === 0) for (const threshold of type === "outlier_detection" ? [0.25, 0.5, 0.75] : [0.5]) requestedThresholds.add(threshold);
    const thresholds = [...requestedThresholds].sort((left, right) => left - right);
    const confusion = Object.fromEntries(thresholds.map((threshold) => {
      const counts = { tp: 0, fp: 0, tn: 0, fn: 0 };
      for (const sample of samples) {
        const positive = sample.actual === true || sample.actual === 1 || String(sample.actual).toLowerCase() === "true";
        const predictedPositive = sample.predicted !== undefined
          ? sample.predicted === true || sample.predicted === 1 || String(sample.predicted).toLowerCase() === "true"
          : sample.score >= threshold;
        if (positive && predictedPositive) counts.tp += 1;
        else if (!positive && predictedPositive) counts.fp += 1;
        else if (!positive) counts.tn += 1;
        else counts.fn += 1;
      }
      return [String(threshold), counts];
    }));
    if (type === "outlier_detection") {
      const precision: Record<string, number> = {};
      const recall: Record<string, number> = {};
      for (const [threshold, rawCounts] of Object.entries(confusion)) {
        const counts = rawCounts as { tp: number; fp: number; tn: number; fn: number };
        precision[threshold] = counts.tp + counts.fp === 0 ? 0 : counts.tp / (counts.tp + counts.fp);
        recall[threshold] = counts.tp + counts.fn === 0 ? 0 : counts.tp / (counts.tp + counts.fn);
      }
      result.precision = precision;
      result.recall = recall;
    }
    result.confusion_matrix = confusion;
  }
  return { [type]: result };
}
