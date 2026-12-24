import fs from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import assert from "node:assert/strict";
import { EventLog } from "../../dist/core/storage.js";

const [path, phase] = process.argv.slice(2);
const log = new EventLog(path);
await log.load();

// Keep fault injection in this child, after the initial commit marker exists.
const { open, rename } = fs;
function interrupt(point) {
  if (phase === point) process.kill(process.pid, "SIGKILL");
}
fs.open = async (name, flags, ...args) => {
  const handle = await open(name, flags, ...args);
  if (name === path) {
    for (const method of ["writeFile", "sync", "truncate"]) {
      const original = handle[method].bind(handle);
      handle[method] = async (...values) => {
        interrupt("before-" + method);
        const result = await original(...values);
        interrupt("after-" + method);
        return result;
      };
    }
  } else if (name.startsWith(path + ".commit.json.") && phase === "failed-sync") {
    handle.sync = async () => { throw new Error("injected marker sync failure"); };
  }
  return handle;
};
fs.rename = async (from, to) => {
  if (to === path + ".commit.json") interrupt("before-rename");
  await rename(from, to);
  if (to === path + ".commit.json") interrupt("after-rename");
};
syncBuiltinESMExports();
const write = log.withAppendBatch(() => log.append({ type: "marker", value: "interrupted" }));
if (phase === "failed-sync") await assert.rejects(write, /injected marker sync failure/);
else await write;
