import { Session } from "node:inspector";
import { AsyncMutex } from "./mutex.js";

export interface HotThreadsNodeIdentity {
  id: string;
  name: string;
  host: string;
  ip: string;
  transportAddress: string;
  roles: string[];
}

export interface NodeHotThreadsOptions {
  type: "cpu" | "mem";
  intervalMilliseconds: number;
  sampleDurationMilliseconds: number;
  snapshots: number;
  threads: number;
  sort: "total" | "cpu";
  ignoreIdleThreads: boolean;
}

interface ProfileCallFrame {
  functionName?: string;
  scriptId?: string;
  url?: string;
  lineNumber?: number;
  columnNumber?: number;
}

interface CpuProfileNode {
  id: number;
  callFrame: ProfileCallFrame;
  children?: number[];
}

interface CpuProfile {
  nodes: CpuProfileNode[];
  samples?: number[];
  timeDeltas?: number[];
  startTime?: number;
  endTime?: number;
}

interface SampledStack {
  frames: CpuProfileNode[];
  weightMicros: number;
}

interface HeapProfileNode {
  callFrame: ProfileCallFrame;
  selfSize: number;
  children: HeapProfileNode[];
}

interface HeapProfile {
  head: HeapProfileNode;
}

interface SampledAllocationStack {
  frames: ProfileCallFrame[];
  allocatedBytes: number;
}

const profilerMutex = new AsyncMutex();

function inspectorPost<T>(session: Session, method: string, params: object = {}): Promise<T> {
  return new Promise((resolve, reject) => {
    session.post(method, params, (error, result) => {
      if (error) reject(error);
      else resolve(result as T);
    });
  });
}

function isIdleFrame(frame: ProfileCallFrame): boolean {
  const name = frame.functionName?.trim().toLowerCase();
  return name === "(idle)" || name === "idle" || name === "(program)";
}

function frameLabel(frame: ProfileCallFrame): string {
  const name = frame.functionName?.trim() || "(anonymous)";
  const url = frame.url || "node:internal";
  const line = Math.max(0, frame.lineNumber ?? 0) + 1;
  const column = Math.max(0, frame.columnNumber ?? 0) + 1;
  return `${name} (${url}:${line}:${column})`;
}

function sampledStacks(profile: CpuProfile, ignoreIdleThreads: boolean): SampledStack[] {
  const nodes = new Map(profile.nodes.map((node) => [node.id, node]));
  const parents = new Map<number, number>();
  for (const node of profile.nodes) {
    for (const child of node.children ?? []) parents.set(child, node.id);
  }

  const stacks = new Map<string, SampledStack>();
  for (const [index, sampleId] of (profile.samples ?? []).entries()) {
    const frames: CpuProfileNode[] = [];
    let id: number | undefined = sampleId;
    while (id !== undefined && frames.length < 100) {
      const node = nodes.get(id);
      if (!node) break;
      frames.unshift(node);
      id = parents.get(id);
    }
    if (frames.length === 0 || ignoreIdleThreads && frames.some((node) => isIdleFrame(node.callFrame))) continue;

    const signature = frames.map((node) => node.id).join("/");
    const weightMicros = Math.max(1, profile.timeDeltas?.[index] ?? 1);
    const current = stacks.get(signature);
    if (current) current.weightMicros += weightMicros;
    else stacks.set(signature, { frames, weightMicros });
  }
  return [...stacks.values()].sort((left, right) => right.weightMicros - left.weightMicros);
}

function sampledAllocationStacks(profile: HeapProfile, ignoreIdleThreads: boolean): SampledAllocationStack[] {
  const stacks = new Map<string, SampledAllocationStack>();
  const visit = (node: HeapProfileNode, parents: ProfileCallFrame[], depth: number): void => {
    if (depth > 100) return;
    const frames = [...parents, node.callFrame];
    if (node.selfSize > 0 && !(ignoreIdleThreads && frames.some(isIdleFrame))) {
      const signature = frames.map(frameLabel).join("\u0000");
      const current = stacks.get(signature);
      if (current) current.allocatedBytes += node.selfSize;
      else stacks.set(signature, { frames, allocatedBytes: node.selfSize });
    }
    for (const child of node.children) visit(child, frames, depth + 1);
  };
  visit(profile.head, [], 0);
  return [...stacks.values()].sort((left, right) => right.allocatedBytes - left.allocatedBytes);
}

function formatBytes(bytes: number): string {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let value = bytes;
  let unit = 0;
  while (value >= 1_024 && unit < units.length - 1) {
    value /= 1_024;
    unit += 1;
  }
  return `${value.toFixed(unit === 0 ? 0 : 1)} ${units[unit]}`;
}

function renderCpuHotThreads(
  identity: HotThreadsNodeIdentity,
  profile: CpuProfile,
  options: NodeHotThreadsOptions,
): string {
  const header = `::: {${identity.name}}{${identity.id}}{${identity.host}}{${identity.ip}}{${identity.transportAddress}}{${identity.roles.join("")}}{9.6.0}`;
  const elapsedMicros = profile.startTime !== undefined && profile.endTime !== undefined
    ? Math.max(0, profile.endTime - profile.startTime)
    : options.sampleDurationMilliseconds * 1_000;
  const stacks = sampledStacks(profile, options.ignoreIdleThreads);
  const samples = profile.samples?.length ?? 0;
  const sampledMicros = stacks.reduce((sum, stack) => sum + stack.weightMicros, 0);
  const elapsedMilliseconds = elapsedMicros / 1_000;
  const lines = [
    header,
    `Hot threads at ${new Date().toISOString()} (type=${options.type}, interval=${options.intervalMilliseconds}ms, snapshots=${options.snapshots}, sort=${options.sort})`,
    "",
    `${samples} V8 CPU samples over ${elapsedMilliseconds.toFixed(0)}ms on the Node.js main thread`,
  ];

  if (stacks.length === 0) {
    lines.push(options.ignoreIdleThreads
      ? "No hot threads were detected."
      : "No JavaScript CPU samples were collected.");
    return `${lines.join("\n")}\n`;
  }

  lines.push(`thread 'node[${process.pid}][main]'`);
  const selected = stacks.slice(0, options.threads);
  for (const [index, stack] of selected.entries()) {
    const percent = sampledMicros === 0 ? 0 : stack.weightMicros / sampledMicros * 100;
    lines.push(`  Stack ${index + 1}: ${percent.toFixed(1)}% of sampled CPU (${(stack.weightMicros / 1_000).toFixed(1)}ms)`);
    for (const frame of [...stack.frames].reverse()) lines.push(`    at ${frameLabel(frame.callFrame)}`);
  }
  return `${lines.join("\n")}\n`;
}

function renderMemoryHotThreads(
  identity: HotThreadsNodeIdentity,
  profile: HeapProfile,
  options: NodeHotThreadsOptions,
): string {
  const header = `::: {${identity.name}}{${identity.id}}{${identity.host}}{${identity.ip}}{${identity.transportAddress}}{${identity.roles.join("")}}{9.6.0}`;
  const stacks = sampledAllocationStacks(profile, options.ignoreIdleThreads);
  const allocatedBytes = stacks.reduce((sum, stack) => sum + stack.allocatedBytes, 0);
  const lines = [
    header,
    `Hot threads at ${new Date().toISOString()} (type=mem, interval=${options.intervalMilliseconds}ms, snapshots=${options.snapshots}, ignoreIdleThreads=${options.ignoreIdleThreads})`,
    "",
    `${formatBytes(allocatedBytes)} sampled JavaScript allocations on the Node.js main thread`,
  ];
  if (stacks.length === 0) {
    lines.push("No JavaScript allocations were sampled.");
    return `${lines.join("\n")}\n`;
  }

  lines.push(`thread 'node[${process.pid}][main]' allocated ${formatBytes(allocatedBytes)}`);
  for (const [index, stack] of stacks.slice(0, options.threads).entries()) {
    lines.push(`  Stack ${index + 1}: ${formatBytes(stack.allocatedBytes)}`);
    for (const frame of [...stack.frames].reverse()) lines.push(`    at ${frameLabel(frame)}`);
  }
  return `${lines.join("\n")}\n`;
}

export async function captureNodeHotThreads(
  identity: HotThreadsNodeIdentity,
  options: NodeHotThreadsOptions,
): Promise<string> {
  return profilerMutex.runExclusive(async () => {
    const session = new Session();
    let connected = false;
    let cpuProfilerEnabled = false;
    let heapProfilerEnabled = false;
    let profiling: "cpu" | "mem" | undefined;
    try {
      session.connect();
      connected = true;
      if (options.type === "cpu") {
        await inspectorPost(session, "Profiler.enable");
        cpuProfilerEnabled = true;
        await inspectorPost(session, "Profiler.setSamplingInterval", { interval: 1_000 });
        await inspectorPost(session, "Profiler.start");
        profiling = "cpu";
      } else {
        await inspectorPost(session, "HeapProfiler.enable");
        heapProfilerEnabled = true;
        await inspectorPost(session, "HeapProfiler.startSampling", { samplingInterval: 32_768 });
        profiling = "mem";
      }
      if (options.sampleDurationMilliseconds > 0) {
        await new Promise<void>((resolve) => setTimeout(resolve, options.sampleDurationMilliseconds));
      }
      if (options.type === "cpu") {
        const { profile } = await inspectorPost<{ profile: CpuProfile }>(session, "Profiler.stop");
        profiling = undefined;
        return renderCpuHotThreads(identity, profile, options);
      }
      const { profile } = await inspectorPost<{ profile: HeapProfile }>(session, "HeapProfiler.stopSampling");
      profiling = undefined;
      return renderMemoryHotThreads(identity, profile, options);
    } finally {
      if (profiling === "cpu") {
        try {
          await inspectorPost(session, "Profiler.stop");
        } catch {
          // Preserve the original error while releasing the inspector session.
        }
      } else if (profiling === "mem") {
        try {
          await inspectorPost(session, "HeapProfiler.stopSampling");
        } catch {
          // Preserve the original error while releasing the inspector session.
        }
      }
      if (connected) {
        if (cpuProfilerEnabled) {
          try {
            await inspectorPost(session, "Profiler.disable");
          } catch {
            // V8 may end a profiling domain when the session closes.
          }
        }
        if (heapProfilerEnabled) {
          try {
            await inspectorPost(session, "HeapProfiler.disable");
          } catch {
            // V8 may end a profiling domain when the session closes.
          }
        }
        session.disconnect();
      }
    }
  });
}
