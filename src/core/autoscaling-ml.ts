import type { MlAnomalyJobRecord, MlDataFrameAnalyticsJobRecord, MlTrainedModelRecord } from "./types.js";

const MEBIBYTE = 1_048_576;
const NATIVE_CODE_OVERHEAD = 30 * MEBIBYTE;
const DEFAULT_MAXIMUM_JOB_MEMORY = 1_073_741_824;

type CapacityResources = { storage?: number; memory?: number; processors?: number };
type Capacity = { total: CapacityResources; node?: CapacityResources };

export interface AutoscalingMlContext {
  anomalyJobs: MlAnomalyJobRecord[];
  analyticsJobs: MlDataFrameAnalyticsJobRecord[];
  trainedModels: MlTrainedModelRecord[];
}

interface MlTaskEstimate {
  id: string;
  memoryBytes: number;
  processors: number;
}

interface MlDecisionResult {
  capacity: Capacity;
  summary: string;
  details: Record<string, unknown>;
}

const downscaleStartedAt = new Map<string, number>();

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function positiveNumber(value: unknown): number | undefined {
  const parsed = typeof value === "number" ? value : typeof value === "string" && value.trim() !== "" ? Number(value) : Number.NaN;
  return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined;
}

function parseBytes(value: unknown, fallback: number): number {
  if (typeof value === "number") return Number.isFinite(value) && value > 0 ? Math.round(value) : fallback;
  if (typeof value !== "string") return fallback;
  const match = /^\s*(\d+(?:\.\d+)?)\s*(b|kb|kib|mb|mib|gb|gib|tb|tib)?\s*$/iu.exec(value);
  if (!match) return fallback;
  const unit = (match[2] ?? "b").toLowerCase();
  const power = ({ b: 0, kb: 1, kib: 1, mb: 2, mib: 2, gb: 3, gib: 3, tb: 4, tib: 4 } as Record<string, number>)[unit]!;
  const bytes = Number(match[1]) * (1024 ** power);
  return Number.isSafeInteger(Math.round(bytes)) && bytes > 0 ? Math.round(bytes) : fallback;
}

function parseDuration(value: unknown, fallback: number): number {
  const text = typeof value === "number" ? `${value}ms` : typeof value === "string" ? value.trim().toLowerCase() : "";
  const match = /^(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)?$/u.exec(text);
  if (!match) return fallback;
  const multiplier = ({ ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 } as Record<string, number>)[match[2] ?? "ms"]!;
  const duration = Number(match[1]) * multiplier;
  return Number.isFinite(duration) ? duration : fallback;
}

function anomalyMemoryEstimate(job: MlAnomalyJobRecord): number {
  const analysis = asObject(job.config.analysis_config) ?? {};
  const limits = asObject(analysis.model_memory_limit !== undefined ? analysis : job.config.analysis_limits) ?? {};
  const maxMemory = parseBytes(limits.model_memory_limit, DEFAULT_MAXIMUM_JOB_MEMORY);
  const detectors = Array.isArray(analysis.detectors) ? analysis.detectors : [];
  const detectorDimensions = detectors.reduce((total, rawDetector) => {
    const detector = asObject(rawDetector) ?? {};
    return total + ["by_field_name", "over_field_name", "partition_field_name"]
      .filter((field) => typeof detector[field] === "string" && detector[field] !== "").length;
  }, 0);
  const modelStateCount = Object.keys(job.modelState ?? {}).length;
  const snapshotMemory = (job.modelSnapshots ?? []).reduce((maximum, snapshot) => {
    const stats = asObject(snapshot.model_size_stats) ?? {};
    return Math.max(maximum, positiveNumber(stats.model_bytes) ?? 0, positiveNumber(stats.model_size_bytes) ?? 0);
  }, 0);
  const estimate = Math.max(
    MEBIBYTE,
    detectors.length * MEBIBYTE + Math.max(detectorDimensions, modelStateCount) * 25 * 1_024,
    snapshotMemory,
  );
  return Math.min(estimate, maxMemory);
}

function analyticsMemoryEstimate(job: MlDataFrameAnalyticsJobRecord): number {
  const stats = asObject(job.stats) ?? {};
  const observedModelBytes = positiveNumber(stats.model_bytes) ?? 0;
  if (observedModelBytes > 0) return observedModelBytes;
  const docs = positiveNumber(stats.documents_processed) ?? 0;
  const features = positiveNumber(stats.feature_count) ?? 0;
  if (docs > 0 && features > 0) return docs * features * 16;
  const limits = asObject(job.config.limits) ?? {};
  return parseBytes(limits.model_memory_limit, DEFAULT_MAXIMUM_JOB_MEMORY);
}

function modelEstimates(model: MlTrainedModelRecord): MlTaskEstimate[] {
  const deployment = model.deployment;
  if (deployment?.state !== "started") return [];
  const modelBytes = positiveNumber(model.config.model_size_bytes)
    ?? model.definition_parts?.total_definition_length
    ?? 0;
  const allocations = Math.max(0, Math.floor(deployment.number_of_allocations));
  const cacheBytes = parseBytes(deployment.cache_size, 0);
  const memoryPerAllocation = modelBytes + cacheBytes;
  const threads = Math.max(0, deployment.threads_per_allocation);
  const count = Math.max(allocations, 1);
  return Array.from({ length: count }, (_, index) => ({
    id: `${model.model_id}:${index + 1}`,
    memoryBytes: memoryPerAllocation,
    processors: deployment.priority === "low" ? 0 : threads,
  }));
}

function approximateNodeMemory(nativeMemory: number): number {
  if (nativeMemory <= 0) return 0;
  return Math.ceil((nativeMemory + NATIVE_CODE_OVERHEAD) / 0.3);
}

function capacity(total: CapacityResources, node: CapacityResources): Capacity {
  return { total, node };
}

function currentMemoryNative(current: Capacity, dimension: "total" | "node"): number {
  return Math.max(0, Math.floor((current[dimension]?.memory ?? 0) * 0.3) - NATIVE_CODE_OVERHEAD);
}

function currentCapacity(current: Capacity): Capacity {
  return capacity({ ...current.total }, { ...(current.node ?? {}) });
}

function formatBytes(value: number): string {
  if (value < 1_024) return `${value}b`;
  const units = ["kb", "mb", "gb", "tb", "pb"];
  let amount = value;
  for (const unit of units) {
    amount /= 1_024;
    if (amount < 1_024 || unit === units.at(-1)) return `${(Math.floor(amount * 10) / 10).toFixed(1)}${unit}`;
  }
  return `${value}b`;
}

function formatDuration(milliseconds: number): string {
  if (milliseconds % 3_600_000 === 0) return `${milliseconds / 3_600_000}h`;
  if (milliseconds % 60_000 === 0) return `${milliseconds / 60_000}m`;
  if (milliseconds % 1_000 === 0) return `${milliseconds / 1_000}s`;
  return `${milliseconds}ms`;
}

export function resetAutoscalingMlDownscaleTimers(): void {
  downscaleStartedAt.clear();
}

export function mlAutoscalingCapacity(
  policyName: string,
  settings: Record<string, unknown>,
  current: Capacity,
  context: AutoscalingMlContext,
  now = Date.now(),
): MlDecisionResult {
  const activeAnomalyJobs = context.anomalyJobs.filter((job) => job.state === "opened");
  const activeAnalyticsJobs = context.analyticsJobs.filter((job) => job.state === "started");
  const waitingAnalyticsJobs = context.analyticsJobs
    .filter((job) => job.state === "starting")
    .map((job) => ({ id: job.id, memoryBytes: analyticsMemoryEstimate(job) }))
    .sort((left, right) => right.memoryBytes - left.memoryBytes);
  const analyticsQueueLimit = Math.floor(Number(settings.num_analytics_jobs_in_queue ?? 0));
  const anomalyQueueLimit = Math.floor(Number(settings.num_anomaly_jobs_in_queue ?? 0));
  const allowedQueuedJobs = Math.min(analyticsQueueLimit, waitingAnalyticsJobs.length);
  const currentNodeNativeMemory = currentMemoryNative(current, "node");
  const analyticsToScale = waitingAnalyticsJobs.filter((job, index) => index < waitingAnalyticsJobs.length - allowedQueuedJobs
    || job.memoryBytes > currentNodeNativeMemory);

  const memoryTasks: MlTaskEstimate[] = [
    ...activeAnomalyJobs.map((job) => ({ id: job.id, memoryBytes: anomalyMemoryEstimate(job), processors: 0 })),
    ...activeAnalyticsJobs.map((job) => ({ id: job.id, memoryBytes: analyticsMemoryEstimate(job), processors: 0 })),
    ...analyticsToScale.map((job) => ({ ...job, processors: 0 })),
  ];
  const modelTasks = context.trainedModels.flatMap(modelEstimates);
  const nativeMemoryTasks = [...memoryTasks, ...modelTasks];
  const taskMemory = nativeMemoryTasks.reduce((sum, task) => sum + task.memoryBytes, 0);
  const largestTaskMemory = nativeMemoryTasks.reduce((maximum, task) => Math.max(maximum, task.memoryBytes), 0);
  const nativeTierMemory = Math.max(
    taskMemory,
    analyticsToScale.length > 0
      ? currentMemoryNative(current, "total") + analyticsToScale.reduce((sum, job) => sum + job.memoryBytes, 0)
      : 0,
  );
  const nativeNodeMemory = Math.max(
    largestTaskMemory,
    analyticsToScale.length > 0 ? currentMemoryNative(current, "node") : 0,
    analyticsToScale.reduce((maximum, job) => Math.max(maximum, job.memoryBytes), 0),
  );
  const modelProcessors = modelTasks.reduce((sum, task) => sum + task.processors, 0);
  const requiredProcessors = context.trainedModels.some((model) => model.deployment?.state === "started" && model.deployment.priority === "low")
    ? Math.max(0.1, modelProcessors)
    : modelProcessors;
  const required: Capacity = capacity(
    { memory: approximateNodeMemory(nativeTierMemory), processors: requiredProcessors },
    { memory: approximateNodeMemory(nativeNodeMemory), processors: Math.max(
      modelTasks.reduce((maximum, task) => Math.max(maximum, task.processors), 0),
    ) },
  );

  const waitingWithinQueue = waitingAnalyticsJobs.length > 0 && analyticsToScale.length === 0;
  const startedDeployments = context.trainedModels.filter((model) => model.deployment?.state === "started");
  const activeWorkCount = activeAnomalyJobs.length + activeAnalyticsJobs.length + startedDeployments.length;
  const delay = parseDuration(settings.down_scale_delay ?? "1h", 3_600_000);
  const details = {
    anomaly_jobs: activeAnomalyJobs.map(({ id }) => id),
    analytics_jobs: activeAnalyticsJobs.map(({ id }) => id),
    trained_models: startedDeployments.map(({ model_id }) => model_id),
    waiting_analytics_jobs: waitingAnalyticsJobs.map(({ id }) => id),
    analytics_jobs_to_scale: analyticsToScale.map(({ id }) => id),
    num_anomaly_jobs_in_queue: anomalyQueueLimit,
    num_analytics_jobs_in_queue: analyticsQueueLimit,
    estimated_native_memory: formatBytes(taskMemory),
    estimated_processors: requiredProcessors,
  };

  if (waitingWithinQueue) {
    downscaleStartedAt.delete(policyName);
    return {
      capacity: currentCapacity(current),
      summary: `passing current capacity while [${waitingAnalyticsJobs.length}] analytics jobs wait within the configured queue`,
      details,
    };
  }

  const currentTotal = current.total;
  const currentNode = current.node ?? {};
  const dimensions: Array<keyof CapacityResources> = ["memory", "processors"];
  const requiresScaleUp = dimensions.some((dimension) => (required.total[dimension] ?? 0) > (currentTotal[dimension] ?? 0)
    || (required.node?.[dimension] ?? 0) > (currentNode[dimension] ?? 0));
  if (requiresScaleUp) {
    downscaleStartedAt.delete(policyName);
    return { capacity: required, summary: "requesting scale up for machine learning jobs or model deployments", details };
  }

  const requiresScaleDown = dimensions.some((dimension) => (required.total[dimension] ?? 0) < (currentTotal[dimension] ?? 0)
    || (required.node?.[dimension] ?? 0) < (currentNode[dimension] ?? 0));
  if (!requiresScaleDown) {
    downscaleStartedAt.delete(policyName);
    return { capacity: currentCapacity(current), summary: "passing currently perceived capacity as no scaling changes are necessary", details };
  }

  const downscaleStarted = downscaleStartedAt.get(policyName) ?? now;
  downscaleStartedAt.set(policyName, downscaleStarted);
  if (now - downscaleStarted < delay) {
    return {
      capacity: currentCapacity(current),
      summary: `passing current capacity while the configured downscale delay [${formatDuration(delay)}] elapses`,
      details: { ...details, down_scale_delay: delay, active_work_count: activeWorkCount },
    };
  }
  downscaleStartedAt.delete(policyName);
  const summary = activeWorkCount === 0
    ? "requesting scale down as no machine learning jobs or model deployments require capacity"
    : "requesting scale down as machine learning capacity can be reduced";
  return { capacity: required, summary, details };
}
