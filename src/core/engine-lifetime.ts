import { mkdir, realpath } from "node:fs/promises";
import { join, resolve } from "node:path";
import { isAsyncFunction } from "node:util/types";

// SQLite coordinates OS locks across both processes and connections in the
// same process. Keep the inode in place so a waiter always locks the same file.
export async function ownDirectory(path: string): Promise<{ directory: string; release(): void }> {
  const absolute = resolve(path);
  await mkdir(absolute, { recursive: true });
  const directory = await realpath(absolute);
  const { DatabaseSync } = await import("node:sqlite");
  const lock = new DatabaseSync(join(directory, "node.lock"));
  try {
    lock.exec("BEGIN EXCLUSIVE");
  } catch (error) {
    lock.close();
    if (error instanceof Error && "errcode" in error && error.errcode === 5) {
      throw new Error(`Elasticsearch data directory is already in use: ${path}`, { cause: error });
    }
    throw error;
  }
  return { directory, release: () => lock.close() };
}

/**
 * Guard the public boundary once. Internal calls retain the real receiver
 * (including private fields) and can finish work admitted before shutdown.
 */
export function engineHandle<T extends { close(): Promise<void> }>(
  engine: T, release: () => void, inBatch: () => boolean,
): T {
  const pending = new Set<Promise<unknown>>();
  const wrappers = new WeakMap<Function, Function>();
  let closing: Promise<void> | undefined;
  const close = () => closing ??= Promise.resolve().then(async () => {
    while (pending.size) await Promise.allSettled(pending);
    try {
      await engine.close();
    } finally {
      release();
    }
  });
  return new Proxy(engine, {
    get(target, key) {
      if (key === "close" || key === Symbol.asyncDispose) return close;
      const method = Reflect.get(target, key, target);
      if (typeof method !== "function" || key === "constructor" || key in Object.prototype) return method;
      const cached = wrappers.get(method);
      if (cached) return cached;
      const invoke = (...args: unknown[]) => {
        if (closing && !inBatch()) {
          const error = new Error("Elasticsearch engine is closed");
          if (isAsyncFunction(method)) return Promise.reject(error);
          throw error;
        }
        const result = Reflect.apply(method, target, args);
        if (result instanceof Promise) {
          pending.add(result);
          const done = () => pending.delete(result);
          void result.then(done, done);
        }
        return result;
      };
      wrappers.set(method, invoke);
      return invoke;
    },
  });
}
