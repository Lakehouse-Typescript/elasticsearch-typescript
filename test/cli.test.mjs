import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";

const cliPath = fileURLToPath(new URL("../dist/cli.js", import.meta.url));

test("CLI help lists options and exits without starting the server", () => {
	const output = execFileSync(process.execPath, [cliPath, "--help"], {
		encoding: "utf8",
		timeout: 2_000,
	});

	assert.match(output, /Usage: elasticsearch-ts \[options\]/);
	assert.match(output, /--security <true\|false>/);
	assert.match(output, /--version/);
	assert.doesNotMatch(output, /server listening on/);
});

test("CLI version matches the package manifest and exits without starting the server", async () => {
	const { version } = JSON.parse(
		await readFile(new URL("../package.json", import.meta.url), "utf8"),
	);
	const output = execFileSync(process.execPath, [cliPath, "--version"], {
		encoding: "utf8",
		timeout: 2_000,
	});

	assert.equal(output.trim(), version);
});
