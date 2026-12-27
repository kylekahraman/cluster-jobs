#!/usr/bin/env node
/**
 * Waits for cluster jobs and prints how they ended. Meant to run as a
 * background command: the agent is told when it exits, so it need not poll.
 *
 *   node notify.mjs [-t seconds] <jobId>...
 *
 * Like the server it only uses a live ControlMaster session. The loop runs on
 * the cluster, in one ssh call.
 */
import { ensureConnection } from "./lib/cluster.mjs";
import { runSlurm } from "./lib/slurm-tool.mjs";

const args = process.argv.slice(2);
let seconds = 6900; // just under the two hours that Claude Code allows
if (args[0] === "-t") {
	seconds = Number(args[1]);
	args.splice(0, 2);
}
const ids = args.flatMap((arg) => arg.split(",")).filter(Boolean);
if (!ids.length || !(seconds > 0) || !ids.every((id) => /^\d+(_\d+)?$/.test(id))) {
	console.error("usage: node notify.mjs [-t seconds] <jobId>...");
	process.exit(2);
}
const gate = await ensureConnection();
if (gate.error) {
	console.error(gate.error);
	process.exit(2);
}
const result = await runSlurm(`wait -t ${Math.round(seconds)} ${ids.join(" ")}`, (seconds + 120) * 1000);
if (result.missing) {
	console.error("The slurm tool is not installed on the cluster. This command cannot wait without it: tell the user, and look with cluster_status when you need the state.");
	process.exit(2);
}
console.log(result.text);
if (result.lost) console.log("The jobs keep running; only the wait was lost.");
process.exit(result.lost ? 2 : result.code);
