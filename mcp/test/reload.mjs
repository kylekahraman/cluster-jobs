#!/usr/bin/env node
/** Hot reload: after an edit in lib/, a client that lists the tools again must get the new ones. */
import { spawn } from "node:child_process";
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const copy = mkdtempSync(join(tmpdir(), "cluster-mcp-reload-"));
cpSync(join(dirname(fileURLToPath(import.meta.url)), ".."), copy, { recursive: true });
const specs = join(copy, "lib", "specs.mjs");
const handlers = join(copy, "lib", "handlers.mjs");
// A slow tool, to check that a reload does not lose a running call.
writeFileSync(handlers, `${readFileSync(handlers, "utf8")}\nHANDLERS.cluster_ls = () => new Promise((r) => setTimeout(() => r({ text: "slow answer" }), 1000));\n`);

const server = spawn(process.execPath, [join(copy, "server.mjs")], { stdio: ["pipe", "pipe", "inherit"] });
const waiting = new Map();
let nextId = 0;
let buffer = "";
let tools = [];
const request = (method, params) =>
	new Promise((resolve) => {
		waiting.set(++nextId, resolve);
		server.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id: nextId, method, params })}\n`);
	});
const list = async () => {
	tools = (await request("tools/list")).result.tools.map((tool) => tool.name);
};
server.stdout.on("data", (chunk) => {
	buffer += chunk;
	let end;
	while ((end = buffer.indexOf("\n")) >= 0) {
		const message = JSON.parse(buffer.slice(0, end));
		buffer = buffer.slice(end + 1);
		if (message.method === "notifications/tools/list_changed") list();
		else waiting.get(message.id)?.(message);
	}
});
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const rename = (from, to) => writeFileSync(specs, readFileSync(specs, "utf8").replace(`name: "${from}"`, `name: "${to}"`));
let failed = 0;
const check = (name, ok) => {
	console.log(`${ok ? "ok  " : "FAIL"} ${name}`);
	if (!ok) failed += 1;
};

try {
	await request("initialize", {});
	await sleep(300);
	await list();
	rename("cluster_read", "cluster_first");
	await sleep(1500);
	check("client gets the tools of the first edit", tools.includes("cluster_first"));
	rename("cluster_first", "cluster_second");
	await sleep(1500);
	check("client gets the tools of the second edit", tools.includes("cluster_second"));
	const call = request("tools/call", { name: "cluster_ls", arguments: {} });
	rename("cluster_second", "cluster_third");
	const answer = await Promise.race([call, sleep(4000)]);
	check("a running call still gets its answer", answer?.result?.content?.[0]?.text === "slow answer");
	await sleep(1500);
	check("and the reload follows", tools.includes("cluster_third"));
} finally {
	server.kill();
	rmSync(copy, { recursive: true, force: true });
}
process.exit(failed ? 1 : 0);
