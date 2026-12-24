import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { EventLog } from "../dist/core/storage.js";

function interrupt(path, phase) {
  const script = fileURLToPath(new URL("./fixtures/event-log-interruption.mjs", import.meta.url));
  const child = spawnSync(process.execPath, [script, path, phase], { timeout: 15000, encoding: "utf8" });
  assert.ifError(child.error);
  if (phase === "failed-sync") assert.equal(child.status, 0, child.stderr);
  else assert.equal(child.signal, "SIGKILL", child.stderr);
}

for (const phase of ["before-writeFile", "after-writeFile", "before-sync", "after-sync",
  "before-rename", "after-rename", "before-truncate", "after-truncate", "first-recovery-write", "failed-sync"]) {
  test("standalone event log recovery at " + phase, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), "event-log-interruption-"));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const path = join(directory, "events.jsonl");
    const original = new EventLog(path);
    await original.load();
    await original.append({ type: "marker", value: "acknowledged" });
    if (phase.endsWith("truncate") || phase === "first-recovery-write") interrupt(path, "before-rename");
    interrupt(path, phase === "first-recovery-write" ? "after-sync" : phase);
    if (phase === "failed-sync") assert.deepEqual((await readdir(directory)).filter(name => name.endsWith(".tmp")), []);

    const expected = ["acknowledged"];
    if (phase === "after-rename") expected.push("interrupted");
    const recovered = new EventLog(path);
    const replay = [];
    await recovered.load(async event => { replay.push(event.value); });
    assert.deepEqual(replay, expected);
    assert.equal(recovered.hashAt(1), original.committedHash);
    await recovered.append({ type: "marker", value: "next" });
    const reopened = new EventLog(path);
    const final = [];
    await reopened.load(async event => { final.push(event.value); });
    assert.deepEqual(final, [...expected, "next"]);
    assert.equal(reopened.committedHash, recovered.committedHash);
    assert.equal(reopened.position, reopened.committedPosition);
  });
}
