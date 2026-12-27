/**
 * Tools backed by `slurm` (github.com/kylekahraman/cluster-jobs) on the cluster.
 * It reads the logs there and answers in a few lines, so an agent needs one
 * call where it used to need several. Without it the older tools work as before.
 */
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { minutesToSlurm } from "./parse.mjs";
import { ensureConnection, shellQuote, ssh, unreachable } from "./cluster.mjs";

const MISSING = 97;
export const NOTIFY = join(dirname(dirname(fileURLToPath(import.meta.url))), "notify.mjs");

/** What to do after a submission, instead of polling. */
export function nextStep(jobId) {
	return `Next: run \`node ${NOTIFY} ${jobId}\` as a background command (timeout 7200000 ms), then go on with other work or end the turn; it exits with the result when the job ends, which wakes you. Do not poll.`;
}

export const SLURM_SPECS = [
	{
		name: "cluster_failures",
		description:
			"Why jobs failed: every failed task grouped by error, with the project's code line, task ids and one log path. Omit jobId for the last 24 h. Use this instead of opening logs one by one.",
		inputSchema: {
			type: "object",
			properties: { jobId: { type: "string", description: "One id or a comma-separated list." } },
		},
	},
	{
		name: "cluster_tasks",
		description: "One job array in a few lines: counts, median and slowest time, and the subjects that failed, run or wait.",
		inputSchema: { type: "object", properties: { jobId: { type: "string" } }, required: ["jobId"] },
	},
	{
		name: "cluster_efficiency",
		description:
			"Where jobs lose time: CPU and memory used of what was reserved, the time spent waiting for files, what to change, and a timeline of the phases of a typical task (loading packages, reading, computing) with the log line of each. Works for running jobs too. Omit jobId to rank all jobs of the last 24 h by idle CPU time. Use this instead of sacct, seff or profiling by hand.",
		inputSchema: {
			type: "object",
			properties: { jobId: { type: "string", description: "One id, one task such as 198437_11, or a comma-separated list." } },
		},
	},
	{
		name: "cluster_rerun",
		description:
			"Run the failed tasks of a job again with its original command, folder and environment. The first call only shows the plan and checks it; call again with confirm=true to submit. Fix the code first. Works for jobs submitted with cluster_submit or slurm run.",
		inputSchema: {
			type: "object",
			properties: {
				jobId: { type: "string", description: "Array or job id, or one task such as 198437_11." },
				memGiB: { type: "number", description: "New memory, e.g. after OUT_OF_MEMORY." },
				timeMinutes: { type: "number", description: "New walltime, e.g. after TIMEOUT." },
				confirm: { type: "boolean" },
			},
			required: ["jobId"],
		},
	},
];

function jobIds(value) {
	const ids = String(value ?? "").split(/[,\s]+/).filter(Boolean);
	return ids.every((id) => /^\d+(_\d+)?$/.test(id)) ? ids : null;
}

/** Whole GiB as G, others in MiB: rounding up could pass a limit. */
export function memFlag(gib) {
	const mib = Math.max(1, Math.round(Number(gib) * 1024));
	return mib % 1024 ? `--mem=${mib}M` : `--mem=${mib / 1024}G`;
}

/** Runs `slurm <command>`. `missing` means that this cluster has no such tool. */
export async function runSlurm(command, timeoutMs = 60_000) {
	const result = await ssh(`[ -x ~/.local/bin/slurm ] || exit ${MISSING}; ~/.local/bin/slurm ${command} 2>&1`, timeoutMs);
	const failure = unreachable(result);
	if (failure) return { text: failure, isError: true, lost: true };
	const text = result.out.trim();
	if (result.code === MISSING || /^slurm: unknown command/.test(text)) return { missing: true };
	return { text, code: result.code };
}

const NO_TOOL = "This needs the slurm tool at ~/.local/bin/slurm on the cluster (github.com/kylekahraman/cluster-jobs). Use cluster_status and cluster_logs instead.";
const BAD_ID = { text: "jobId must be a number such as 198437, or a task such as 198437_11.", isError: true };

async function answer(command) {
	const gate = await ensureConnection();
	if (gate.error) return { text: gate.error, isError: true };
	const result = await runSlurm(command);
	if (result.missing) return { text: NO_TOOL, isError: true };
	return { text: result.text, isError: result.isError || result.code !== 0 };
}

/** A short look, unless the agent asks for a long wait: a blocking call keeps the agent from all other work. */
const QUICK = 30;

/** New handlers, and better versions of old ones that fall back to them. */
export function slurmHandlers(old) {
	const planned = new Map(); // what cluster_rerun has shown, by job and options

	// The table of all partitions only helps to choose another one.
	const withoutTable = (name) => async (args) => {
		const result = await old[name](args);
		if (!/^(PASS|Submitted)/.test(result.text ?? "")) return result;
		return { ...result, text: result.text.replace(/\n+partition +wall[^\n]*(\n[^\n]+)*/, "") };
	};

	return {
		// `slurm check` knows every limit of partition, QOS and account; the older check knows some of them.
		cluster_check: async (args) => {
			const flags = [];
			if (args.partition) flags.push(`--partition=${shellQuote(String(args.partition))}`);
			for (const [flag, value] of [["cpus-per-task", args.cpus], ["nodes", args.nodes]]) {
				if (value === undefined || value === null) continue;
				if (!(Number(value) >= 1)) return { text: `${flag} must be a positive number.`, isError: true };
				flags.push(`--${flag}=${Math.round(Number(value))}`);
			}
			if (Number(args.memGiB) > 0) flags.push(memFlag(args.memGiB));
			if (Number(args.timeMinutes) > 0) flags.push(`--time=${minutesToSlurm(Number(args.timeMinutes))}`);
			if (Number(args.arrayCount) > 1) flags.push(`--array=0-${Math.round(Number(args.arrayCount)) - 1}`);
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const result = await runSlurm(`check ${flags.join(" ")}`);
			if (result.lost) return result;
			if (result.code === 0) return { text: `PASS\n${result.text}\nsbatch flags: ${flags.join(" ")}` };
			if (/^problem: /m.test(result.text ?? "")) return { text: `FAIL: this job would be refused.\n${result.text}` };
			return withoutTable("cluster_check")(args);
		},
		cluster_submit: withoutTable("cluster_submit"),
		cluster_failures: async (args) => {
			const ids = jobIds(args.jobId);
			return ids ? answer(`f --brief ${ids.join(" ")}`) : BAD_ID;
		},
		cluster_tasks: async (args) => {
			const ids = jobIds(args.jobId);
			return ids?.length === 1 ? answer(`t --brief ${ids[0]}`) : BAD_ID;
		},
		cluster_efficiency: async (args) => {
			const ids = jobIds(args.jobId);
			return ids ? answer(["eff", ...ids].join(" ")) : BAD_ID;
		},
		cluster_limits: async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const guide = await runSlurm("guide");
			return guide.lost ? guide : guide.code === 0 ? { text: guide.text } : old.cluster_limits(args);
		},
		cluster_status: async (args) => {
			const ids = jobIds(args.jobId);
			if (!ids || ids.length > 1) return old.cluster_status(args);
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const status = await runSlurm(ids.length ? `t --brief ${ids[0]}` : "q --brief");
			return status.lost ? status : status.code === 0 ? { text: status.text } : old.cluster_status(args);
		},
		cluster_rerun: async (args) => {
			const ids = jobIds(args.jobId);
			if (ids?.length !== 1) return BAD_ID;
			const options = [];
			for (const [name, value] of [["memGiB", args.memGiB], ["timeMinutes", args.timeMinutes]]) {
				if (value === undefined || value === null) continue;
				const n = Number(value);
				if (!(n > 0)) return { text: `${name} must be a positive number.`, isError: true };
				options.push(name === "memGiB" ? `--mem=${Math.round(n * 1024)}M` : `--time=${minutesToSlurm(n)}`);
			}
			const command = ["rerun", ids[0], ...options].join(" ");
			if (args.confirm !== true) {
				planned.delete(command);
				const plan = await answer(`${command} --plan`);
				if (plan.isError) return plan;
				if (/^problem: /m.test(plan.text)) return { text: `${plan.text}\n\nNothing submitted. Fix the problem, then call again.`, isError: true };
				const line = plan.text.match(/^\s+with (sbatch .*)$/m)?.[1];
				if (!line) return { text: `Unexpected answer: ${plan.text}`, isError: true };
				planned.set(command, line);
				return { text: `${plan.text}\n\nNothing submitted yet. Call again with the same arguments and confirm=true to submit.` };
			}
			const expect = planned.get(command);
			if (!expect) return { text: "Nothing submitted: call cluster_rerun without confirm first, with the same arguments, and read the plan.", isError: true };
			planned.delete(command); // a second confirm must not submit twice
			const result = await answer(`${command} -y --expect=${shellQuote(expect)}`);
			const jobId = result.text.match(/^Submitted batch job (\d+)$/m)?.[1];
			if (!jobId) return { ...result, isError: true };
			return { text: `Submitted ${jobId}.\n${nextStep(jobId)}`, jobId };
		},
		cluster_wait: async (args) => {
			const ids = jobIds(args.jobId);
			if (!ids?.length) return old.cluster_wait({ ...args, timeoutSeconds: args.timeoutSeconds ?? QUICK });
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			// Clients cut a call off at their own deadline; see the older handler.
			const most = Math.max(Number(process.env.CLUSTER_WAIT_MAX_SECONDS) || 160, 30);
			const seconds = Math.round(Math.min(Math.max(Number(args.timeoutSeconds) || QUICK, 30), most));
			const result = await runSlurm(`wait -t ${seconds} ${ids.join(" ")}`, (seconds + 90) * 1000);
			if (result.missing) return old.cluster_wait({ ...args, timeoutSeconds: args.timeoutSeconds ?? QUICK });
			if (result.lost) return { text: `${result.text}\n\nThe jobs keep running; only the wait was lost.`, isError: true };
			if (/^not finished after/.test(result.text)) return { text: `${result.text}\n${nextStep(ids.join(" "))}` };
			return { text: result.text };
		},
		cluster_logs: async (args) => {
			const ids = jobIds(args.jobId);
			const target = args.path ? shellQuote(String(args.path)) : ids?.length === 1 ? ids[0] : null;
			if (!target) return old.cluster_logs(args);
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const lines = Math.min(Math.max(Math.round(Number(args.lines)) || 60, 1), args.grep ? 60 : 400);
			const log = await runSlurm(`l --tail ${lines} ${args.grep ? `--grep ${shellQuote(String(args.grep))} ` : ""}${target}`);
			if (log.lost) return log;
			if (log.code !== 0) return old.cluster_logs(args);
			return { text: log.text.length > 12_000 ? `${log.text.split("\n")[0]}\n...${log.text.slice(-12_000)}` : log.text };
		},
	};
}
