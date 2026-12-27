#!/usr/bin/env node
/**
 * cluster-mcp — stdio MCP adapter.
 *
 * All logic lives in lib/cluster.mjs; this file only speaks MCP. The pi
 * extension (pi/cluster.ts) registers the same TOOLS natively.
 */
import { spawn } from "node:child_process";
import { watch } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { clusterHost } from "./lib/cluster.mjs";
import { HANDLERS } from "./lib/handlers.mjs";
import { SPECS } from "./lib/specs.mjs";

const TOOLS = SPECS.map((spec) => ({ ...spec, handler: HANDLERS[spec.name] }));

// These clients (Claude Code, Antigravity) are woken when a background command
// ends, so notify.mjs does the waiting there and the blocking cluster_wait is not
// offered. A reload passes the name on, because the client does not send
// initialize again.
const WOKEN = ["claude-code", "antigravity-client"];
const CLIENT = "CLUSTER_MCP_CLIENT";
let client = process.env[CLIENT] ?? "";
const canWait = () => !WOKEN.includes(client);
const offered = () => TOOLS.filter((tool) => tool.name !== "cluster_wait" || canWait());

const SERVER = { name: "cluster", version: "0.2.0" };
const PROTOCOL = "2025-06-18";
const HERE = dirname(fileURLToPath(import.meta.url));

// -------------------------------------------------------------- MCP plumbing

function send(message) {
	process.stdout.write(`${JSON.stringify(message)}\n`);
}

// Hot reload: when any lib/*.mjs changes, hand the same stdin/stdout pipes to a
// fresh process, which then tells the client that the tool list changed. The old
// process must not announce it: the client asks for the list at once and would
// get the old one.
const RELOADED = "CLUSTER_MCP_RELOADED";
let reloadTimer;

function reload() {
	// Replacing the process loses the answers of running calls, so wait for them.
	if (active > 0 || buffer || process.stdout.writableLength > 0) {
		reloadTimer = setTimeout(reload, 150);
		return;
	}
	const self = fileURLToPath(import.meta.url);
	const env = { ...process.env, [RELOADED]: "1", [CLIENT]: client };
	if (typeof process.execve === "function") {
		try {
			process.execve(process.execPath, ["node", self], env);
		} catch {}
	}
	const child = spawn(process.execPath, [self], { stdio: "inherit", env });
	child.on("error", () => process.exit(1));
	process.exit(0);
}

if (process.env.CLUSTER_MCP_NO_RELOAD !== "1") {
	try {
		const watcher = watch(join(HERE, "lib"), (_event, filename) => {
			if (!filename || !filename.endsWith(".mjs")) return;
			clearTimeout(reloadTimer);
			reloadTimer = setTimeout(reload, 150);
		});
		watcher.unref();
	} catch {}
}
if (process.env[RELOADED]) {
	delete process.env[RELOADED];
	send({ jsonrpc: "2.0", method: "notifications/tools/list_changed" });
}

async function handle(message) {
	const { id, method, params } = message;
	if (method === "initialize") {
		client = params?.clientInfo?.name ?? "";
		return {
			jsonrpc: "2.0",
			id,
			result: {
				protocolVersion: params?.protocolVersion ?? PROTOCOL,
				capabilities: { tools: { listChanged: true } },
				serverInfo: SERVER,
				instructions: [
					`Slurm on ${clusterHost() ?? "(unconfigured)"}. Memory is GiB everywhere (1 GiB = 1024 MiB; Slurm's G suffix is binary).`,
					"This server never opens a connection of its own: every call reuses the ControlMaster socket you already authenticated (`ssh -O check`). If no live connection exists it refuses and does nothing — do not work around that by retrying.",
					"Before any submission: cluster_check. It compares the job with every limit and returns the exact sbatch flags.",
					"Submit only with cluster_submit, never with sbatch over ssh. A refused job would never start: change what it asks for, and do not look for a way around the check.",
					"Never use `sbatch --wait`, `sleep` loops, or repeated squeue calls: after submitting, run the notify command from the answer as a background command and go on with other work; it wakes you when the jobs end." +
						(canWait() ? " cluster_wait blocks you, so use it only without background commands." : ""),
					"After submitting, do not poll: run the notify command that cluster_submit returns in the background. After a failure: cluster_failures, fix the code, then cluster_rerun, which runs only the failed tasks again.",
					"When jobs are slow or their CPU use is low: cluster_efficiency shows where the time goes. Do not guess from the scripts.",
					"Read cluster_limits before choosing a partition; never assume partition names or memory sizes.",
					"Submit chained pipeline stages in one turn: pass dependency 'afterok:<jobId>' to cluster_submit for a job that consumes an earlier job's outputs, then run notify on the full id list in the background.",
					"These tools are the only way to the cluster; ssh, scp and rsync to it are blocked. Files: cluster_upload and cluster_download. Code in a Git repository: commit, then cluster_sync. To look around with ls, find, grep and similar: cluster_run. Everything that computes, changes, moves or deletes files goes into a script and runs as a job.",
					"Heavy I/O: compute jobs must write intermediate and large output files to node-local scratch ($TMPDIR) first, then copy final files back to project or home.",
					"There is no automatic reconnect and no retry. If the connection is gone the tool says so; ask the user to reconnect rather than looping.",
				].join("\n"),
			},
		};
	}
	if (method === "tools/list") {
		return {
			jsonrpc: "2.0",
			id,
			result: { tools: offered().map(({ name, description, inputSchema }) => ({ name, description, inputSchema })) },
		};
	}
	if (method === "tools/call") {
		const tool = offered().find((t) => t.name === params?.name);
		if (!tool) return { jsonrpc: "2.0", id, error: { code: -32602, message: `unknown tool ${params?.name}` } };
		try {
			const outcome = await tool.handler(params?.arguments ?? {});
			return {
				jsonrpc: "2.0",
				id,
				result: {
					content: [{ type: "text", text: outcome.text ?? outcome.error ?? String(outcome) }],
					isError: outcome.isError === true || Boolean(outcome.error),
					...(outcome.jobId ? { structuredContent: { jobId: outcome.jobId } } : {}),
				},
			};
		} catch (error) {
			return {
				jsonrpc: "2.0",
				id,
				result: { content: [{ type: "text", text: `cluster tool failed: ${error?.message ?? error}` }], isError: true },
			};
		}
	}
	if (method === "ping") return { jsonrpc: "2.0", id, result: {} };
	if (method?.startsWith("notifications/")) return null;
	return { jsonrpc: "2.0", id, error: { code: -32601, message: `method not found: ${method}` } };
}

let buffer = "";
let active = 0;
let stdinEnded = false;
function maybeExit() {
	if (stdinEnded && active === 0) process.exit(0);
}
process.stdin.on("data", (chunk) => {
	buffer += chunk.toString("utf8");
	let index;
	while ((index = buffer.indexOf("\n")) >= 0) {
		const line = buffer.slice(0, index).trim();
		buffer = buffer.slice(index + 1);
		if (!line) continue;
		let message;
		try {
			message = JSON.parse(line);
		} catch {
			continue;
		}
		active += 1;
		handle(message)
			.then((reply) => {
				if (reply) send(reply);
			})
			.catch((error) => send({ jsonrpc: "2.0", id: message.id, error: { code: -32603, message: String(error?.message ?? error) } }))
			.finally(() => {
				active -= 1;
				maybeExit();
			});
	}
});
process.stdin.on("end", () => {
	stdinEnded = true;
	maybeExit();
});
