import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";

const cliPath = fileURLToPath(new URL("../dist/cli.js", import.meta.url));

test("CLI help lists options and exits without starting the server", () => {
	const output = execFileSync(process.execPath, [cliPath, "--help"], {
		encoding: "utf8",
		timeout: 2_000,
	});

	assert.match(output, /Usage: elasticsearch \[options\]/);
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

test("CLI rejects unknown options, missing values, and invalid ports with a usage error", () => {
	for (const [args, message] of [
		[["--prot"], /unknown option \[--prot\]/],
		[["--prot", "9201"], /unknown option \[--prot\]/],
		[["--data"], /--data requires a value/],
		[["--port", "--security", "false"], /--port requires a value/],
		[["--port=99999"], /--port must be an integer between 0 and 65535/],
		[["--port", ""], /--port must be an integer between 0 and 65535/],
		[["--security", "maybe"], /--security must be true or false/],
		[["data"], /unexpected argument \[data\]/],
	]) {
		const result = spawnSync(process.execPath, [cliPath, ...args], {
			encoding: "utf8",
			timeout: 2_000,
		});
		assert.equal(result.status, 2, `exit status for ${args.join(" ")}`);
		assert.match(result.stderr, message);
		assert.match(result.stderr, /--help/);
		assert.doesNotMatch(result.stderr, /\n\s+at /, "usage errors print no stack trace");
	}
});
