#!/usr/bin/env node
/** Offline test of the tools that use `slurm` on the cluster, with the fake ssh of run.mjs. */
import { spawn, spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const dir = mkdtempSync(join(tmpdir(), "cluster-mcp-slurm-"));
chmodSync(join(here, "fake-ssh", "ssh"), 0o755);
mkdirSync(join(dir, "sockets"));
writeFileSync(join(dir, "sockets", "tester@hub1.example:22"), "");
const log = join(dir, "ssh.log");
const tool = join(dir, "tool.sh");
writeFileSync(
	tool,
	`case "$script" in
*"slurm f --brief 70"*) echo "1. ValueError: x" ;;
*"slurm t --brief 70"*) echo "70 job, 3 tasks" ;;
*"slurm l --tail 60 70"*) echo "/logs/70.out"; echo "task 12 done" ;;
*"slurm l --tail 5 --grep 'a'\\''b' '/x y'"*) echo "/x y"; echo "quoted" ;;
*"slurm check --partition='16GBSppc' --cpus-per-task=4 --mem=14000M --time="*) echo "problem: asks for 4 CPUs, but 16GBSppc allows 2 CPUs per job; as it is, the job fits 32GBSppc"; exit 1 ;;
*"slurm check --partition='16GBSppc' --cpus-per-task=2 --mem=8G --time="*"--array=0-29"*) echo "no problem found" ;;
*"slurm guide"*) echo "HOW TO CHOOSE" ;;
*"slurm q --brief"*) echo "70 job: 1 running" ;;
*"slurm eff 70"*) echo "cpu 57% used" ;;
*"slurm eff "*) echo "JOBID NAME" ;;
*"slurm rerun 71 --plan"*) echo "rerun x"; echo "  with sbatch job.sh"; echo "problem: no file a.py" ;;
*"slurm rerun 70"*"--plan"*) echo "rerun 2 failed tasks (1-2) of job"; echo "  in   /work"; echo "  with sbatch --array=1-2 job.sh 'a b'" ;;
*"slurm rerun 70"*"-y"*) echo "Submitted batch job 88" ;;
*"slurm wait -t 30 70"*) echo "70 job: 1 failed"; exit 1 ;;
*"slurm wait -t 40 70"*) echo "not finished after 40s: 70 running for 1:00" ;;
*"slurm wait -t 30 71"*) echo "not finished after 30s: 71 running for 1:00" ;;
*) echo "unexpected: $script"; exit 1 ;;
esac
`,
);
const env = { ...process.env, PATH: `${join(here, "fake-ssh")}:${process.env.PATH}`, CLUSTER_SOCKET_DIR: join(dir, "sockets"), FAKE_SSH_LOG: log, FAKE_SLURM_TOOL: tool };

function start(extra = {}) {
	const server = spawn(process.execPath, [join(here, "..", "server.mjs")], { env: { ...env, ...extra }, stdio: ["pipe", "pipe", "inherit"] });
	const waiting = new Map();
	let buffer = "";
	let id = 0;
	server.stdout.on("data", (chunk) => {
		buffer += chunk;
		for (let end; (end = buffer.indexOf("\n")) >= 0; buffer = buffer.slice(end + 1)) {
			const message = JSON.parse(buffer.slice(0, end));
			waiting.get(message.id)?.(message.result);
		}
	});
	const call = (name, args) =>
		new Promise((resolve) => {
			waiting.set(++id, (r) => resolve({ text: r.content[0].text, isError: r.isError }));
			server.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method: "tools/call", params: { name, arguments: args } })}\n`);
		});
	return { call, stop: () => server.kill() };
}

let failed = 0;
function check(label, ok, detail) {
	console.log(`  ${ok ? "ok  " : "FAIL"} ${label}${ok ? "" : `\n       ${JSON.stringify(detail)}`}`);
	if (!ok) failed++;
}
const { call, stop } = start();
let r = await call("cluster_failures", { jobId: "70" });
check("failures", r.text === "1. ValueError: x" && !r.isError, r);
r = await call("cluster_failures", { jobId: "70; rm -rf /" });
check("a bad id never reaches the cluster", r.isError && !readFileSync(log, "utf8").includes("rm -rf"), r);
r = await call("cluster_tasks", { jobId: "70" });
check("tasks", /3 tasks/.test(r.text), r);

r = await call("cluster_rerun", { jobId: "70", confirm: true });
check("rerun needs a plan first", r.isError && /without confirm first/.test(r.text), r);
r = await call("cluster_rerun", { jobId: "70", memGiB: 32 });
check("rerun shows the plan", /Nothing submitted yet/.test(r.text) && /--array=1-2/.test(r.text) && !/ -y /.test(readFileSync(log, "utf8")), r);
r = await call("cluster_rerun", { jobId: "70", confirm: true });
check("confirm with other options is refused", r.isError, r);
r = await call("cluster_rerun", { jobId: "70", memGiB: 32, confirm: true });
check("confirm submits", /^Submitted 88\./.test(r.text) && /notify\.mjs 88/.test(r.text), r);
const sent = readFileSync(log, "utf8");
check("the plan is sent along", sent.includes("rerun 70 --mem=32768M -y --expect='sbatch --array=1-2 job.sh '\\''a b'\\'''"), sent.slice(-400));
r = await call("cluster_rerun", { jobId: "70", memGiB: 32, confirm: true });
check("a second confirm submits nothing", r.isError, r);
r = await call("cluster_rerun", { jobId: "71" });
check("a plan with a problem is refused", r.isError && /Fix the problem/.test(r.text), r);
r = await call("cluster_rerun", { jobId: "71", confirm: true });
check("and cannot be confirmed", r.isError && /without confirm first/.test(r.text), r);

r = await call("cluster_check", { cpus: 1, memGiB: 1, timeMinutes: 10, partition: "16GBSppc" });
check("a passing check leaves out the table", /^PASS/.test(r.text) && /sbatch flags/.test(r.text) && !/verdict/.test(r.text), r);
r = await call("cluster_check", { cpus: 1, memGiB: 1, timeMinutes: 10, partition: "128GBSppc", arrayCount: 4 });
check("jobs in other partitions do not count against a QOS", /^PASS/.test(r.text) || !/you have 3/.test(r.text), r);

r = await call("cluster_check", { cpus: 4, memGiB: 14000 / 1024, timeMinutes: 120, partition: "16GBSppc" });
check("check asks slurm for all limits", /^FAIL/.test(r.text) && /2 CPUs per job/.test(r.text) && /32GBSppc/.test(r.text), r);
r = await call("cluster_check", { cpus: 2, memGiB: 8, timeMinutes: 120, partition: "16GBSppc", arrayCount: 30 });
check("a job within all limits passes", /^PASS/.test(r.text) && /--mem=8G/.test(r.text), r);

r = await call("cluster_wait", { jobId: "70", timeoutSeconds: 30 });
check("wait gives the result", r.text === "70 job: 1 failed" && !r.isError, r);
r = await call("cluster_wait", { jobId: "70", timeoutSeconds: 40 });
check("wait points to notify", /not finished/.test(r.text) && /notify\.mjs 70/.test(r.text), r);
r = await call("cluster_wait", { jobId: "71" });
check("wait without a time only looks", /after 30s/.test(r.text) && /notify\.mjs 71/.test(r.text) && /Do not poll/.test(r.text), r);
r = await call("cluster_logs", { jobId: "70" });
check("logs finds the path", r.text.startsWith("/logs/70.out\n") && /task 12 done/.test(r.text), r);
r = await call("cluster_logs", { path: "/x y", grep: "a'b", lines: 5 });
check("logs quotes path and pattern", /quoted/.test(r.text), r);
r = await call("cluster_limits", {});
check("limits is the guide", r.text === "HOW TO CHOOSE", r);
r = await call("cluster_status", {});
check("status of the queue", r.text === "70 job: 1 running", r);
r = await call("cluster_status", { jobId: "70" });
check("status of one job", r.text === "70 job, 3 tasks", r);
r = await call("cluster_efficiency", { jobId: "70" });
check("efficiency", r.text === "cpu 57% used" && !r.isError, r);
stop();

const old = start({ FAKE_SLURM_TOOL: "" });
r = await old.call("cluster_wait", { jobId: "1002", timeoutSeconds: 30 });
check("without the tool, wait works as before", /COMPLETED/.test(r.text), r);
r = await old.call("cluster_failures", {});
check("without the tool, failures says so", r.isError && /cluster-jobs/.test(r.text), r);
old.stop();

const notify = (args, extra = {}) => spawnSync(process.execPath, [join(here, "..", "notify.mjs"), ...args], { env: { ...env, ...extra }, encoding: "utf8" });
let n = notify(["-t", "30", "70"]);
check("notify prints the result and fails with the job", n.status === 1 && n.stdout === "70 job: 1 failed\n", n);
n = notify(["70"], { FAKE_NO_CONN: "1" });
check("notify opens no connection", n.status === 2 && /no live authenticated/.test(n.stderr), n.stderr);
n = notify(["x"]);
check("notify refuses a bad id", n.status === 2, n.stderr);

console.log(failed ? `\n${failed} failure(s)` : "\nall checks passed");
process.exit(failed ? 1 : 0);
