/**
 * cluster — the pi front-end for the same code the MCP server uses.
 *
 * pi gets native tools instead of MCP: results render as normal tool output,
 * the limits cache lives for the whole session, and there is no JSON-RPC hop.
 * Claude Code, Codex and Antigravity still use ../server.mjs.
 *
 * Connection policy is shared: reuse the ControlMaster socket or refuse.
 */
// @ts-ignore - plain ESM shared with the MCP server, no type declarations
import { clusterHost, clusterLimits, limitsSummary } from "../lib/cluster.mjs";
// @ts-ignore
import { HANDLERS } from "../lib/handlers.mjs";
// @ts-ignore
import { SPECS } from "../lib/specs.mjs";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

const STATUS_KEY = "cluster";
const HOOK = fileURLToPath(new URL("../hooks/cluster-only-mcp.py", import.meta.url));

export default function (pi: ExtensionAPI) {
	for (const spec of SPECS) {
		const handler = HANDLERS[spec.name];
		if (!handler) continue;
		pi.registerTool({
			name: spec.name,
			label: spec.name.replace(/^cluster_/, "Cluster "),
			description: spec.description,
			parameters: spec.inputSchema,
			async execute(_toolCallId, params) {
				const outcome = await handler(params ?? {});
				const isError = outcome?.isError === true || Boolean(outcome?.error);
				const text = outcome?.text ?? String(outcome);
				return { content: [{ type: "text" as const, text }], isError };
			},
		});
	}

	// The same rule as in the other agents: no ssh, scp or rsync to the cluster.
	pi.on("tool_call", async (event, ctx) => {
		const command = (event.input as { command?: unknown }).command;
		if (event.toolName !== "bash" || typeof command !== "string") return;
		const { stdout } = spawnSync("/usr/bin/python3", [HOOK], {
			input: JSON.stringify({ tool_input: { command }, cwd: ctx.cwd }),
			encoding: "utf8",
			timeout: 5000,
		});
		if (stdout?.trim()) return { block: true, reason: JSON.parse(stdout).hookSpecificOutput.permissionDecisionReason };
	});

	pi.on("session_start", async (_event, ctx) => {
		const host = clusterHost();
		ctx.ui.setStatus(STATUS_KEY, ctx.ui.theme.fg("muted", host ? `cluster ${host}` : "cluster unset"));
		if (!host) return;
		// Warm the limits cache in the background so the first pre-flight is free.
		void clusterLimits()
			.then((limits: { error?: string }) => {
				if (!limits?.error) ctx.ui.setStatus(STATUS_KEY, ctx.ui.theme.fg("muted", `cluster ${host} · limits cached`));
			})
			.catch(() => {});
	});

	pi.registerCommand("cluster", {
		description: "Show the cluster connection state and cached limits",
		handler: async (args, ctx) => {
			const host = clusterHost();
			if (!host) {
				ctx.ui.notify(
					"No cluster configured. Set CLUSTER_HOST=<ssh-alias> or {\"hosts\": [\"<alias>\"]} in ~/.config/cluster-mcp.json. Nothing is dialed until a ControlMaster socket exists.",
					"warning",
				);
				return;
			}
			const limits = await clusterLimits({ refresh: args?.trim() === "refresh" });
			ctx.ui.notify(limits?.error ?? limitsSummary(limits), limits?.error ? "error" : "info");
		},
	});
}
