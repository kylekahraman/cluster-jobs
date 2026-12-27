/**
 * Cluster logic: reuse-only SSH, limits/QOS reading, pre-flight, and the job
 * actions. Both front-ends import this module — the MCP server for Claude Code,
 * Codex and Antigravity, and the pi extension for pi. One implementation.
 */
import { spawn, spawnSync } from "node:child_process";
import { mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { homedir, userInfo } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import {
	parseQos,
	parseSacct,
	parseSbatchHeaders,
	parseScontrolPartitions,
	parseSinfo,
	parseSqueue,
	parseTres,
	gibToMiB,
	humanDuration,
	memToMiB,
	mibToGiB,
	minutesToSlurm,
	timeToMinutes,
} from "./parse.mjs";

const CONFIG_PATH = join(homedir(), ".config", "cluster-mcp.json");
const GUARD_LOG = join(homedir(), ".local", "state", "cluster-mcp.log");

export const SSH_TIMEOUT_MS = Number(process.env.CLUSTER_SSH_TIMEOUT_MS ?? 20_000);
/** Limits read: sacctmgr asks slurmdbd, which is slow on a busy cluster. */
const LIMITS_TIMEOUT_MS = 30_000;
/** One submission makes this one read (script, syntax, paths) before sbatch. */
const INSPECT_TIMEOUT_MS = 30_000;

/**
 * Connection discovery.
 *
 * A live ControlMaster socket is the only proof we accept: it means you are
 * already authenticated, and a channel on it never touches sshd's auth path.
 * Sockets are found by reading the ControlPath directory, so no guess about an
 * alias is needed — whichever host you are actually connected to wins. Pinning
 * `-o ControlPath=<socket>` makes every later command ride that exact master.
 *
 * Nothing here dials. `ssh -O check` only inspects the socket file.
 */
function socketDir() {
	return process.env.CLUSTER_SOCKET_DIR ?? join(homedir(), ".ssh", "sockets");
}

/** Socket names follow %r@%h:%p, e.g. user@hub2.cluster.example:22 */
function listSockets() {
	const dir = socketDir();
	const preferred = readConfigHosts();
	const found = [];
	try {
		for (const name of readdirSync(dir)) {
			const match = name.match(/^([^@]+)@(.+):(\d+)$/);
			if (!match) continue;
			const path = join(dir, name);
			let mtime = 0;
			try {
				mtime = statSync(path).mtimeMs;
			} catch {}
			const identity = `${match[1]}@${match[2]}`.toLowerCase();
			const rank = preferred.findIndex((h) => identity.includes(h) || match[2].toLowerCase().includes(h));
			found.push({
				name,
				path,
				user: match[1],
				hostName: match[2],
				port: Number(match[3]),
				rank: rank === -1 ? Number.MAX_SAFE_INTEGER : rank,
				mtime,
			});
		}
	} catch {}
	// Explicit preference first, then the newest socket: both hubs can have a
	// socket at the same time, and the one you just opened is the one you mean.
	return found.sort((a, b) => a.rank - b.rank || b.mtime - a.mtime);
}

function readConfigHosts() {
	const out = [];
	try {
		const config = JSON.parse(readFileSync(CONFIG_PATH, "utf8"));
		if (typeof config.host === "string" && config.host.trim()) out.push(config.host.trim());
		if (Array.isArray(config.hosts)) {
			for (const host of config.hosts) if (typeof host === "string" && host.trim()) out.push(host.trim());
		}
	} catch {}
	if (process.env.CLUSTER_HOST) out.unshift(process.env.CLUSTER_HOST.trim());
	// No preference configured: most recently used session wins, which is the
	// hub you actually opened last (ControlPersist leaves both sockets alive).
	return out.map((h) => h.toLowerCase());
}

function socketAlive(socket) {
	return new Promise((resolve) => {
		const child = spawn("ssh", ["-o", "ControlMaster=no", "-o", `ControlPath=${socket.path}`, "-O", "check", socket.name], {
			stdio: ["ignore", "ignore", "pipe"],
		});
		const timer = setTimeout(() => {
			child.kill("SIGKILL");
			resolve(false);
		}, 4000);
		child.on("error", () => {
			clearTimeout(timer);
			resolve(false);
		});
		child.on("close", (code) => {
			clearTimeout(timer);
			resolve(code === 0);
		});
	});
}

/** Discovered once per process (and after a refusal), since sockets come and go. */
let connection;
let connectionCheckedAt = 0;
const CONNECTION_TTL_MS = 30_000;

async function discoverConnection({ force = false } = {}) {
	if (!force && connection && Date.now() - connectionCheckedAt < CONNECTION_TTL_MS) return connection;
	connectionCheckedAt = Date.now();
	connection = undefined;
	const live = [];
	for (const socket of listSockets()) {
		if (await socketAlive(socket)) live.push(socket);
	}
	if (!live.length) return undefined;
	const [chosen, ...rest] = live;
	connection = { ...chosen, label: chosen.hostName, others: rest.map((s) => s.hostName) };
	return connection;
}

const SSH_OPTS = ["-o", "ControlMaster=no", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-o", "LogLevel=ERROR"];

const STATE_DIR = join(homedir(), ".cache", "cluster-mcp");
export const STATE_FILE = join(STATE_DIR, "jobs.json");
export const LIMITS_TTL_MS = 5 * 60_000;

/** Limits and queue cached per server process for LIMITS_TTL_MS: one read serves
 *  every submission in that window, and concurrent callers share one read. */
let limitsCache = null;
let limitsCacheAt = 0;
let limitsInFlight = null;

// ---------------------------------------------------------------- primitives

function logGuard(message) {
	try {
		mkdirSync(join(homedir(), ".local", "state"), { recursive: true });
		writeFileSync(GUARD_LOG, `${new Date().toISOString()} ${message}\n`, { flag: "a" });
	} catch {}
}

function noConnectionMessage() {
	return [
		`cluster: no live authenticated ssh session found in ${socketDir()}, so nothing was attempted.`,
		"",
		"Nothing was submitted, nothing was retried, and no connection was opened.",
		"Tell the user to run `cluster-up` in their terminal: one MFA prompt, then the session stays up for 12 hours. Then call this again. Do not run cluster-up yourself — it cannot prompt for MFA from here.",
		"",
		"Do not work around this by retrying, by creating masters in the background, or by polling in a loop: connection churn is what gets an account flagged.",
	].join("\n");
}

/** Every tool call passes through here: find a live socket, or refuse. */
export async function ensureConnection() {
	const conn = await discoverConnection();
	if (conn) return { connection: conn };
	logGuard(`blocked call: no live socket in ${socketDir()}`);
	return { error: noConnectionMessage() };
}

export async function ssh(script, timeoutMs = SSH_TIMEOUT_MS) {
	const conn = connection;
	if (!conn || !(await socketAlive(conn))) {
		connection = undefined;
		logGuard(`blocked ssh call: no live socket in ${socketDir()}`);
		return { code: 255, out: "", err: noConnectionMessage(), unreachable: true, timedOut: false };
	}
	return new Promise((resolve) => {
		// Pinning ControlPath means the command rides the socket we verified,
		// regardless of which alias is in the caller's ssh config.
		const child = spawn("ssh", [...SSH_OPTS, "-o", `ControlPath=${conn.path}`, conn.name, script], {
			stdio: ["ignore", "pipe", "pipe"],
		});
		let out = "";
		let err = "";
		let timedOut = false;
		const timer = setTimeout(() => {
			timedOut = true;
			child.kill("SIGKILL");
		}, timeoutMs);
		child.stdout.on("data", (b) => {
			if (out.length < 4 * 1024 * 1024) out += b.toString("utf8");
		});
		child.stderr.on("data", (b) => {
			if (err.length < 256 * 1024) err += b.toString("utf8");
		});
		child.on("error", (e) => {
			clearTimeout(timer);
			resolve({ code: 255, out, err: String(e.message ?? e), unreachable: true, timedOut });
		});
		child.on("close", (code) => {
			clearTimeout(timer);
			// 255 is ssh's own failure (DNS, auth, refused) → treat as unreachable.
			resolve({ code: code ?? 255, out, err, unreachable: code === 255 || timedOut, timedOut });
		});
	});
}

export function unreachable(r) {
	if (r.timedOut) return `cluster: the session on ${connection?.label ?? "the cluster"} stopped answering (${SSH_TIMEOUT_MS} ms). The job keeps running on the cluster; only the wait was lost.`;
	if (r.unreachable) {
		const err = String(r.err ?? "").trim();
		// The guard's own message is already curated: return it whole instead of
		// pasting it into a wrapper and truncating it mid-sentence.
		if (/no live authenticated ssh session/.test(err)) return err;
		return `cluster unreachable (exit ${r.code}): ${err.split("\n")[0].slice(0, 200) || "no detail from ssh"}`;
	}
	return null;
}

// ---------------------------------------------------------------- state file

export function readState() {
	try {
		return JSON.parse(readFileSync(STATE_FILE, "utf8"));
	} catch {
		return { jobs: {} };
	}
}

export function writeState(state) {
	try {
		mkdirSync(STATE_DIR, { recursive: true });
		writeFileSync(STATE_FILE, `${JSON.stringify(state, null, 2)}\n`);
	} catch {}
}

// --------------------------------------------------------------------- tools

export async function readLimits({ refresh = false } = {}) {
	if (limitsCache && !refresh && Date.now() - limitsCacheAt < LIMITS_TTL_MS) return limitsCache;
	if (!limitsInFlight)
		limitsInFlight = fetchLimits().finally(() => {
			limitsInFlight = null;
		});
	return limitsInFlight;
}

async function fetchLimits() {
	const script = [
		"echo '###PARTITIONS'",
		"scontrol -o show partition 2>/dev/null",
		"echo '###SINFO'",
		"sinfo -h -o '%P|%c|%m|%D|%t' 2>/dev/null",
		"echo '###QOS'",
		"sacctmgr -nP show qos format=Name,MaxWall,MaxTRESPerJob,MaxTRESPerUser,MaxJobsPerUser,MaxSubmitJobsPerUser,GrpTRES,MaxTRESMins 2>/dev/null",
		"echo '###ASSOC'",
		"sacctmgr -nP show assoc where user=$(whoami) format=Account,Partition,QOS,MaxJobs,MaxSubmit,GrpTRES,MaxTRES 2>/dev/null",
		"echo '###QUEUE'",
		"squeue -h -u $(whoami) -o '%i|%T|%C|%m|%l|%r|%P' 2>/dev/null",
		"echo '###END'",
	].join("\n");

	const result = await ssh(script, LIMITS_TIMEOUT_MS);
	const failure = unreachable(result);
	if (failure) return { error: failure };

	const sections = {};
	let current = null;
	for (const line of result.out.split("\n")) {
		const marker = line.match(/^###(\w+)$/);
		if (marker) {
			current = marker[1];
			sections[current] = [];
			continue;
		}
		if (current) sections[current].push(line);
	}

	const rawPartitions = parseScontrolPartitions((sections.PARTITIONS ?? []).join("\n"));
	const nodeCapacity = parseSinfo((sections.SINFO ?? []).join("\n"));
	const qos = parseQos((sections.QOS ?? []).join("\n"));

	const partitions = {};
	for (const [name, f] of Object.entries(rawPartitions)) {
		const nodes = nodeCapacity[name];
		const tres = parseTres(f.TRES ?? "");
		const partitionQos = (f.QoS ?? "").split(",").filter(Boolean);
		const effectiveQos = partitionQos.length ? partitionQos : [f.Default ?? "normal"].filter(Boolean);

		// Effective caps are reported per source so the failure message can name
		// the one that actually binds (partition vs QOS vs node hardware).
		const qosCaps = effectiveQos.map((q) => qos[q]).filter(Boolean);
		const partitionWall = timeToMinutes(f.MaxTime);
		const qosWallValues = qosCaps.map((q) => q.maxWallMinutes).filter((v) => v !== undefined);
		const maxMemPerNodeMiB = [memToMiB(f.MaxMemPerNode), memToMiB(f.DefMemPerNode), nodes?.memMiB].filter(
			(v) => v !== undefined,
		);
		const maxCpus = [Number(f.TotalCPUs) || undefined, tres.cpu, nodes?.cpus].filter((v) => v !== undefined);

		partitions[name] = {
			isDefault: String(f.Default ?? "").toUpperCase() === "YES",
			maxWallMinutes: partitionWall,
			qosWallMinutes: qosWallValues.length ? Math.min(...qosWallValues) : undefined,
			maxWall: humanDuration(Math.min(...[partitionWall, ...qosWallValues].filter((v) => v !== undefined))),
			partitionWall: humanDuration(partitionWall),
			maxNodes: Number(f.MaxNodes) || undefined,
			cpusPerNode: nodes?.cpus || undefined,
			nodesUp: nodes ? nodes.nodes : undefined,
			nodeStates: nodes?.states,
			memPerNodeGiB: mibToGiB(nodes?.memMiB),
			maxMemPerNodeGiB: mibToGiB(maxMemPerNodeMiB.length ? Math.min(...maxMemPerNodeMiB) : undefined),
			maxMemPerCpuMiB: memToMiB(f.MaxMemPerCPU),
			defMemPerCpuMiB: memToMiB(f.DefMemPerCPU) ?? memToMiB(f.DefMemPerNode),
			qos: effectiveQos,
			raw: {
				maxTime: f.MaxTime,
				maxNodes: f.MaxNodes,
				TRES: f.TRES,
				MaxMemPerNode: f.MaxMemPerNode,
			},
		};
	}

	limitsCache = {
		host: connection?.label,
		partitions,
		qos,
		assoc: (sections.ASSOC ?? []).filter((l) => l.trim()),
		queue: parseSqueue((sections.QUEUE ?? []).join("\n")),
		readAt: new Date().toISOString(),
	};
	limitsCacheAt = Date.now();
	return limitsCache;
}

export function limitsSummary(limits) {
	const rows = Object.entries(limits.partitions).map(
		([name, p]) =>
			`${name.padEnd(12)} wall ${String(p.maxWall).padEnd(8)} cpus/node ${String(p.cpusPerNode ?? "?").padEnd(4)} mem/node ${String(p.memPerNodeGiB ?? "?").padEnd(7)} GiB  qos ${p.qos.join(",") || "-"}`,
	);
	const qosRows = Object.entries(limits.qos).map(([name, q]) => {
		const bits = [
			q.maxWallMinutes ? `wall ${humanDuration(q.maxWallMinutes)}` : null,
			q.maxTresPerJob.cpu ? `job<=cpu ${q.maxTresPerJob.cpu}` : null,
			q.maxTresPerJob.memMiB ? `job<=mem ${mibToGiB(q.maxTresPerJob.memMiB)} GiB` : null,
			q.maxTresPerJob.gpu ? `job<=gpu ${q.maxTresPerJob.gpu}` : null,
			q.maxJobsPerUser ? `jobs/user ${q.maxJobsPerUser}` : null,
			q.maxSubmitPerUser ? `submit/user ${q.maxSubmitPerUser}` : null,
			q.maxTresPerUser.cpu ? `cpus/user ${q.maxTresPerUser.cpu}` : null,
			q.maxTresPerUser.memMiB ? `mem/user ${mibToGiB(q.maxTresPerUser.memMiB)} GiB` : null,
			q.grpTres.cpu ? `cpus/group ${q.grpTres.cpu}` : null,
			q.grpTres.memMiB ? `mem/group ${mibToGiB(q.grpTres.memMiB)} GiB` : null,
			q.maxTresMins.cpu ? `cpu-minutes/job ${q.maxTresMins.cpu}` : null,
		].filter(Boolean);
		return `${name}: ${bits.join(" · ") || "no limits reported"}`;
	});
	return [
		`Cluster ${limits.host}${connection?.others?.length ? ` (also live: ${connection.others.join(", ")})` : ""}, read ${limits.readAt}`,
		"",
		"Partitions:",
		...rows,
		"",
		"QOS:",
		...(qosRows.length ? qosRows : ["none reported"]),
	].join("\n");
}

/**
 * Validate one job spec against one partition. Returns the binding problems, the
 * warnings, and the flags that would work — so the caller can render a table of
 * every partition instead of a single verdict.
 */
function evaluatePartition(limits, partitionName, spec) {
	const partition = limits.partitions[partitionName];
	const problems = [];
	const warnings = [];
	const { cpus, memGiB, timeMinutes, arrayCount, nodes } = spec;
	const memMiB = spec.memMiB ?? gibToMiB(memGiB);

	if (partition.cpusPerNode && cpus > partition.cpusPerNode)
		problems.push(`${cpus} CPUs > ${partition.cpusPerNode} per node → split with --nodes=2+ or lower --cpus-per-task.`);
	if (partition.maxNodes && nodes > partition.maxNodes)
		problems.push(`${nodes} nodes requested, partition allows ${partition.maxNodes}.`);
	if (partition.maxWallMinutes && timeMinutes > partition.maxWallMinutes)
		problems.push(
			`walltime ${humanDuration(timeMinutes)} > partition cap ${humanDuration(partition.maxWallMinutes)} → lower --time to ${minutesToSlurm(partition.maxWallMinutes)} or split into array tasks.`,
		);
	else if (partition.qosWallMinutes && timeMinutes > partition.qosWallMinutes)
		problems.push(
			`walltime ${humanDuration(timeMinutes)} > QOS cap ${humanDuration(partition.qosWallMinutes)} (qos ${partition.qos.join(",")}) → lower --time to ${minutesToSlurm(partition.qosWallMinutes)}.`,
		);
	if (partition.maxMemPerNodeGiB && memMiB > gibToMiB(partition.maxMemPerNodeGiB))
		problems.push(`memory ${memGiB} GiB > ${partition.maxMemPerNodeGiB} GiB per node → lower --mem or use a higher-memory partition.`);
	if (partition.maxMemPerCpuMiB && cpus > 0 && memMiB > partition.maxMemPerCpuMiB * cpus)
		problems.push(
			`memory ${memGiB} GiB > ${mibToGiB(partition.maxMemPerCpuMiB * cpus)} GiB (${cpus} cpu × ${mibToGiB(partition.maxMemPerCpuMiB)} GiB/cpu max) → raise --cpus-per-task or lower --mem.`,
		);
	if (!memMiB)
		warnings.push(
			`no memory request, so Slurm uses the partition default${partition.defMemPerCpuMiB ? ` (${mibToGiB(partition.defMemPerCpuMiB)} GiB/core)` : ""}; set memGiB or OOM kills are likely.`,
		);

	for (const qosName of partition.qos) {
		const qos = limits.qos[qosName];
		if (!qos) continue;
		if (qos.maxWallMinutes && timeMinutes > qos.maxWallMinutes)
			problems.push(`QOS ${qosName} caps walltime at ${humanDuration(qos.maxWallMinutes)}.`);
		if (qos.maxTresPerJob.cpu && cpus > qos.maxTresPerJob.cpu)
			problems.push(`QOS ${qosName} caps CPUs/job at ${qos.maxTresPerJob.cpu}.`);
		if (qos.maxTresPerJob.memMiB && memMiB > qos.maxTresPerJob.memMiB)
			problems.push(`QOS ${qosName} caps memory/job at ${mibToGiB(qos.maxTresPerJob.memMiB)} GiB → lower --mem or use another QOS.`);
		if (qos.maxTresMins.cpu && cpus * timeMinutes > qos.maxTresMins.cpu)
			problems.push(
				`QOS ${qosName} caps cpu-minutes/job at ${qos.maxTresMins.cpu}; this asks ${cpus * timeMinutes} → lower --cpus/--time or split.`,
			);
		if (qos.maxSubmitPerUser && arrayCount > qos.maxSubmitPerUser)
			problems.push(`QOS ${qosName} allows ${qos.maxSubmitPerUser} submitted jobs/user; array has ${arrayCount} → throttle with --array=0-N%K.`);
	}

	// Live usage against per-user and group caps, from the queue read that came
	// with the limits fetch (no extra ssh channel).
	for (const qosName of partition.qos) {
		const qos = limits.qos[qosName];
		if (!qos) continue;
		// Only jobs in partitions with this QOS count against its caps.
		const jobs = (limits.queue ?? []).filter((j) => limits.partitions[j.partition]?.qos.includes(qosName));
		const usedCpus = jobs.reduce((sum, j) => sum + j.cpus, 0);
		const usedMemMiB = jobs.reduce((sum, j) => sum + (j.memMiB ?? 0), 0);
		if (qos.maxJobsPerUser && jobs.length + arrayCount > qos.maxJobsPerUser)
			problems.push(
				`QOS ${qosName} allows ${qos.maxJobsPerUser} jobs/user; you have ${jobs.length} → this would make ${jobs.length + arrayCount}. Wait, or submit fewer array tasks.`,
			);
		if (qos.grpTres.cpu && usedCpus + cpus * arrayCount > qos.grpTres.cpu)
			problems.push(`group CPU cap ${qos.grpTres.cpu}; you use ${usedCpus}, this adds ${cpus * arrayCount} → narrow the array throttle.`);
		if (qos.grpTres.memMiB && usedMemMiB + memMiB * arrayCount > qos.grpTres.memMiB)
			problems.push(`group memory cap ${mibToGiB(qos.grpTres.memMiB)} GiB; you use ${mibToGiB(usedMemMiB)} GiB, this adds ${memGiB * arrayCount} GiB.`);
		if (qos.maxTresPerUser.cpu && usedCpus + cpus > qos.maxTresPerUser.cpu)
			problems.push(`per-user CPU cap ${qos.maxTresPerUser.cpu}; you already use ${usedCpus}.`);
	}

	const memFlag = memMiB > 0 && memMiB % 1024 === 0 ? `--mem=${memMiB / 1024}G` : `--mem=${Math.max(1, Math.round(memMiB || 1024))}M`;
	const flags = [
		`--partition=${partitionName}`,
		`--cpus-per-task=${cpus}`,
		memFlag,
		`--time=${minutesToSlurm(timeMinutes)}`,
		...(nodes > 1 ? [`--nodes=${nodes}`] : []),
		...(arrayCount > 1 ? [`--array=0-${arrayCount - 1}`] : []),
	];

	return { name: partitionName, partition, ok: problems.length === 0, problems, warnings, flags };
}

/** One-line verdict for the table, naming the binding constraint. */
function partitionVerdict(result, spec) {
	const { partition } = result;
	// Show the walltime that actually binds, and star it when QOS is what binds.
	const qosBinds = partition.qosWallMinutes !== undefined && (partition.maxWallMinutes ?? Infinity) > partition.qosWallMinutes;
	const effectiveWall = qosBinds ? partition.qosWallMinutes : partition.maxWallMinutes;
	const wall = `${humanDuration(effectiveWall)}${qosBinds ? "*" : ""}`;
	const caps = `${String(wall).padEnd(7)} ${String(partition.cpusPerNode ?? "?").padStart(3)}/node  ${String(partition.maxMemPerNodeGiB ?? "?").padStart(4)} GiB`;
	if (result.ok) return { caps, verdict: "fits" };
	const first = result.problems[0].replace(/ →.*$/, "");
	return { caps, verdict: `no: ${first}` };
}

function renderTable(results, spec) {
	const header = `partition     wall    cpu  mem/node  verdict`;
	const rows = results.map((r) => {
		const { caps, verdict } = partitionVerdict(r, spec);
		return `${r.name.padEnd(13)} ${caps}  ${verdict}`;
	});
	const anyQosWall = results.some((r) => r.partition.qosWallMinutes && r.partition.qosWallMinutes < (r.partition.maxWallMinutes ?? Infinity));
	return [header, ...rows, ...(anyQosWall ? ["* walltime capped by QOS below the partition limit"] : [])].join("\n");
}

export async function checkJob(args) {
	const limits = await readLimits();
	if (limits.error) return { error: limits.error };

	const names = Object.keys(limits.partitions);
	if (!names.length) return { error: "no partitions returned by scontrol; is Slurm configured for this account?" };
	const requested = args.partition ?? pickDefaultPartition(limits);
	if (!limits.partitions[requested]) {
		return { error: `unknown partition "${requested}". Known: ${names.join(", ")}` };
	}

	const memMiB = args.memMiB !== undefined ? Number(args.memMiB) : undefined;
	const memGiB = memMiB !== undefined ? mibToGiB(memMiB) : Number(args.memGiB ?? 0);
	const spec = {
		cpus: Number(args.cpus ?? 1),
		memGiB,
		memMiB,
		timeMinutes: Number(args.timeMinutes ?? limits.partitions[requested].maxWallMinutes ?? 60),
		arrayCount: Number(args.arrayCount ?? 1),
		nodes: Number(args.nodes ?? 1),
	};

	const results = names.sort().map((name) => evaluatePartition(limits, name, spec));
	const target = results.find((r) => r.name === requested);
	const fitting = results.filter((r) => r.ok && r.name !== requested);
	// Suggest the cheapest partition that fits, not the first by name: least
	// memory per node, then the shortest wall cap, then name.
	const bindingWall = (p) =>
		p.qosWallMinutes !== undefined && (p.maxWallMinutes ?? Infinity) > p.qosWallMinutes ? p.qosWallMinutes : (p.maxWallMinutes ?? Infinity);
	fitting.sort(
		(a, b) =>
			(a.partition.maxMemPerNodeGiB ?? Infinity) - (b.partition.maxMemPerNodeGiB ?? Infinity) ||
			bindingWall(a.partition) - bindingWall(b.partition) ||
			a.name.localeCompare(b.name),
	);
	const warnings = [...new Set(results.flatMap((r) => r.warnings))];
	const pending = (limits.queue ?? []).filter((j) => j.state === "PENDING");
	if (pending.length) {
		const reasons = [...new Set(pending.map((j) => j.reason))];
		warnings.push(`you already have ${pending.length} pending job(s) (${reasons.join(", ")}); new work queues behind the same limit.`);
	}

	const lines = [
		target.ok ? `PASS — fits ${requested}.` : `FAIL — does not fit ${requested} as requested.`,
		"",
		`request: ${spec.cpus} cpu · ${spec.memGiB} GiB · ${humanDuration(spec.timeMinutes)} · ${spec.arrayCount} task(s)`,
		"",
		renderTable(results, spec),
		"",
	];

	if (!target.ok) {
		lines.push(`Why ${requested} fails:`, ...target.problems.map((p) => `- ${p}`), "");
		if (fitting.length) {
			lines.push(`Fits instead: ${fitting.map((r) => r.name).join(", ")}`, "");
		} else {
			lines.push("No partition fits this spec. The table shows each partition's binding limit; lower the request to the largest value that is not marked `no`.", "");
		}
		if (target.warnings.length) lines.push("Warnings:", ...target.warnings.map((w) => `- ${w}`), "");
		lines.push("Solutions by limit:", ...solutionHints(target.problems), "");
	}

	if (warnings.length) lines.push("Warnings:", ...warnings.map((w) => `- ${w}`), "");
	lines.push(
		target.ok
			? `sbatch flags: ${target.flags.join(" ")}`
			: fitting.length
				? `use instead: ${fitting[0].name} → ${fitting[0].flags.join(" ")}`
				: "nothing to submit: lower the request until one partition fits",
	);
	return { text: lines.join("\n"), ok: target.ok, flags: target.flags, partition: requested };
}

/** Map a binding problem to the concrete fix, so the agent does not have to infer it. */
function solutionHints(problems) {
	const seen = new Set();
	const hints = [];
	for (const problem of problems) {
		const fix = /cpu-minutes/.test(problem)
			? "cpu-minutes: lower --cpus or --time, or split the run into more array tasks."
			: /memory .* > |caps memory/.test(problem)
				? "memory: lower --mem, or choose a partition with more GiB/node (see mem/node column)."
				: /walltime|wall cap/.test(problem)
					? "walltime: lower --time to the cap shown, or split the work across array tasks."
					: /jobs\/user/.test(problem)
						? "job count: wait for a slot, or throttle the array with --array=0-N%K."
						: /CPUs/.test(problem)
							? "CPUs: lower --cpus-per-task, or use --nodes=2."
							: /nodes/.test(problem)
								? "nodes: raise the array size instead of nodes per job."
								: "lower the request to fit the column that failed.";
		if (seen.has(fix)) continue;
		seen.add(fix);
		hints.push(`- ${fix}`);
	}
	return hints;
}

function pickDefaultPartition(limits) {
	const names = Object.keys(limits.partitions);
	if (process.env.CLUSTER_DEFAULT_PARTITION && names.includes(process.env.CLUSTER_DEFAULT_PARTITION))
		return process.env.CLUSTER_DEFAULT_PARTITION;
	// Slurm's own default, never a name pattern: this must stay cluster-agnostic.
	const flagged = Object.entries(limits.partitions).find(([, p]) => p.isDefault);
	return flagged ? flagged[0] : names[0];
}

export function suggestForReason(reason) {
	const r = reason.toLowerCase();
	if (r.includes("qosmaxjobsperuser") || r.includes("qosmaxsubmit"))
		return "You are at the QOS job cap. Wait for a running job to finish, or submit fewer array tasks (--array=0-N%K).";
	if (r.includes("qosmaxgr")) return "The QOS resource cap is reached. Reduce --cpus/--mem or the array throttle.";
	if (r.includes("qosmaxtresmins")) return "The QOS cpu-minutes cap is reached. Split the work into smaller jobs or wait for the window to roll over.";
	if (r.includes("assocmaxjobs") || r.includes("assocgrptres")) return "The account association limit is reached. Check `sacctmgr show assoc where user=$USER`.";
	if (r.includes("partitiontimelimit") || r.includes("timelimit"))
		return "The walltime exceeds a cap. Lower --time or move to a partition with a longer limit.";
	if (r.includes("reqnodenotavail") || r.includes("resources"))
		return "No node with that shape is free. Lower --mem/--cpus or wait; check `sinfo` for down/drained nodes.";
	if (r.includes("dependency")) return "A dependency will never be satisfied. Cancel and resubmit without it.";
	if (r.includes("priority")) return "It is only a priority wait. It will start when capacity frees up.";
	return "Check `scontrol show job <id>` for the full reason string.";
}

export function pendingHints(sacctText) {
	const out = [];
	if (/OUT_OF_MEMORY|oom/i.test(sacctText)) out.push("Note: a recent job died with OUT_OF_MEMORY — compare ReqMem against MaxRSS above and raise --mem.");
	if (/TIMEOUT/.test(sacctText)) out.push("Note: a recent job hit its walltime limit — raise --time or split the work.");
	if (/NODE_FAIL|PREEMPTED/.test(sacctText)) out.push("Note: a recent job was preempted or lost its node — resubmit with --requeue.");
	const rows = parseSacct(sacctText);
	if (rows.some((r) => (r.elapsedSec ?? 0) >= 1800 && r.cpuEffPct !== undefined && r.cpuEffPct < 50)) {
		out.push("Note: a job ran >30m with <50% CPU efficiency — check for GPFS I/O stalls (use $TMPDIR) or single-threaded code using multiple CPUs.");
	}
	if (rows.some((r) => r.memEffPct !== undefined && r.memEffPct < 25 && (r.reqMemMiB ?? 0) >= 8192)) {
		out.push("Note: peak RSS used <25% of ReqMem — lower --mem for faster scheduling.");
	}
	return out;
}

export function formatSacctLines(sacctText) {
	return parseSacct(sacctText).map((r) => {
		const eff = [
			r.cpuEffPct !== undefined ? `cpu ${r.cpuEffPct}%` : null,
			r.memEffPct !== undefined ? `mem ${r.memEffPct}%` : null,
		].filter(Boolean);
		return eff.length ? `${r.raw}  (${eff.join(", ")})` : r.raw;
	});
}

/**
 * The one remote read before sbatch: workdir, script, bash -n, the #SBATCH
 * --output folder, existence of every path the arguments may name, and the
 * script body. Which path results matter is decided locally by
 * argumentChecks(), once the body is known.
 */
export async function inspectRemoteScript(script, workdir, args = []) {
	const candidates = pathCandidates(args);
	const checkScript = [
		workdir
			? `if [ ! -d ${shellQuote(workdir)} ]; then echo 'PREFLIGHT_ERR:workdir missing: '${shellQuote(workdir)}; exit 0; fi
if [ ! -w ${shellQuote(workdir)} ]; then echo 'PREFLIGHT_ERR:workdir not writable: '${shellQuote(workdir)}; exit 0; fi
cd ${shellQuote(workdir)}`
			: "",
		`script=${shellQuote(script)}`,
		`[ -f "$script" ] || { echo "PREFLIGHT_ERR:script not found: $script"; exit 0; }`,
		`[ -r "$script" ] || { echo "PREFLIGHT_ERR:script not readable: $script"; exit 0; }`,
		`first_line=$(head -n 1 "$script" 2>/dev/null || true)`,
		`case "$script:$first_line" in *.sh:*|*:*bash*|*:*sh*) syn=$(bash -n "$script" 2>&1) || { echo "PREFLIGHT_ERR:bash syntax error: $syn"; exit 0; } ;; esac`,
		`out_line=$(grep -E '^[[:space:]]*#SBATCH[[:space:]]+(--output(=|[[:space:]])|-o([[:space:]]|=))' "$script" | head -n 1 || true)`,
		`if [ -n "$out_line" ]; then
  out_path=$(printf '%s\\n' "$out_line" | sed -E 's/^[[:space:]]*#SBATCH[[:space:]]+(--output=|-o[[:space:]]*|--output[[:space:]]+)//; s/[[:space:]]+#.*$//; s/^[\\x22\\x27]//; s/[\\x22\\x27]$//')
  out_dir=$(dirname "$out_path")
  case "$out_dir" in
    *%*|*'$'*) ;;
    *)
      [ -d "$out_dir" ] || { echo "PREFLIGHT_ERR:--output directory missing: $out_dir"; exit 0; }
      [ -w "$out_dir" ] || { echo "PREFLIGHT_ERR:--output directory not writable: $out_dir"; exit 0; }
      ;;
  esac
fi`,
		"# PATHCHECK_BEGIN",
		...candidates.map(
			(path, i) =>
				`p=${shellQuote(path)}; if [ ! -e "$p" ]; then echo "ARGPATH:${i}:missing"; elif [ ! -d "$p" ]; then echo "ARGPATH:${i}:file"; elif ! ls -d "$p"/${GROUP_FILE_GLOB} >/dev/null 2>&1; then echo "ARGPATH:${i}:empty"; fi`,
		),
		"# PATHCHECK_END",
		"# PYCHECK_BEGIN",
		`py_repo=""
case "$script" in */cluster/slurm/*) cand="\${script%/cluster/slurm/*}"; [ -d "$cand/src" ] && py_repo="$cand" ;; esac
[ -z "$py_repo" ] && [ -d src ] && py_repo="$PWD"
if [ -n "$py_repo" ] && ! grep -q PYTHONPATH "$script"; then
  for mod in $(grep -Eo 'python[0-9.]*[[:space:]]+(-[^[:space:]]+[[:space:]]+)*-m[[:space:]]+[A-Za-z_][A-Za-z0-9_.]*' "$script" 2>/dev/null | awk '{print $NF}' | sort -u); do
    base="\${mod%%.*}"
    dotted=$(printf '%s' "$mod" | tr '.' '/')
    if [ -d "$py_repo/src/$base" ] || [ -d "$py_repo/src/$dotted" ]; then echo "PYMOD:$mod"; fi
  done
fi`,
		"# PYCHECK_END",
		`echo 'CLUSTER_PREFLIGHT_BEGIN'`,
		`head -c 32768 "$script"`,
	]
		.filter(Boolean)
		.join("\n");

	const res = await ssh(checkScript, INSPECT_TIMEOUT_MS);
	const failure = unreachable(res);
	if (failure) return { error: failure };
	const errLine = res.out.split("\n").find((l) => l.startsWith("PREFLIGHT_ERR:"));
	if (errLine) return { block: errLine.slice("PREFLIGHT_ERR:".length) };
	const marker = "CLUSTER_PREFLIGHT_BEGIN\n";
	const idx = res.out.indexOf(marker);
	if (res.code !== 0 || idx < 0) {
		const detail = (res.err || res.out).trim().split("\n")[0].slice(0, 400);
		return { block: `could not inspect batch script: ${detail || `exit ${res.code}`}` };
	}
	const body = res.out.slice(idx + marker.length);
	const paths = {};
	for (const path of candidates) paths[path] = "dir";
	for (const m of res.out.slice(0, idx).matchAll(/^ARGPATH:(\d+):(\w+)$/gm)) paths[candidates[Number(m[1])]] = m[2];
	const missingPyMods = res.out.slice(0, idx).match(/^PYMOD:(\S+)$/gm)?.map((l) => l.slice(6)) ?? [];
	const headers = parseSbatchHeaders(body);
	const warnings = [];
	if (headers.hasErrorFlag) warnings.push("Script uses separate --error; combine stdout/stderr into one --output .out file.");
	if (!/TMPDIR|runtime_cache|\/tmp\b/.test(body))
		warnings.push(`${script} does not reference $TMPDIR. Write heavy intermediates/outputs to node-local $TMPDIR first, then copy final files back.`);
	if (/\bsbatch\b[^\n]*--wait|\bsleep\s+\d+/.test(body))
		warnings.push("Script uses sbatch --wait or sleep polling; prefer array jobs and dependencies.");
	const effectiveCpus = headers.cpus ?? 1;
	if (effectiveCpus > 1 && !/OMP_NUM_THREADS|MKL_NUM_THREADS|OPENBLAS_NUM_THREADS/.test(body))
		warnings.push(`Script requests ${effectiveCpus} CPUs without setting OMP_NUM_THREADS/MKL_NUM_THREADS.`);
	if ((headers.timeMinutes ?? 0) > 30 && !headers.array)
		warnings.push("Job requests >30m without --array; verify it cannot split across subjects/runs and benchmark 1 item first.");
	return { headers, warnings, body, paths, missingPyMods };
}

/** Paths whose existence the remote read reports: explicit PATH_RULES values and
 *  every positional argument a script could forward ($1–$9). */
export function pathCandidates(args = []) {
	const out = new Set();
	for (const rule of PATH_RULES) {
		const value = flagValue(args, rule.flag);
		if (value !== undefined) out.add(value);
	}
	for (const value of args.slice(0, 9)) if (value && !value.startsWith("-")) out.add(value);
	return [...out];
}

/**
 * Options whose value must already exist on the cluster. `group` stages read
 * per-participant files, so their folder must also hold GROUP_FILE_GLOB entries.
 * `when` limits a rule to submissions that also pass that flag.
 */
export const PATH_RULES = [
	{ flag: "--beamformer-dir" },
	{ flag: "--input-root" },
	{ flag: "--source-root" },
	{ flag: "--group-dir", group: true },
	{ flag: "--group-tg-dir", group: true },
	{ flag: "--output-dir", when: "--group", group: true },
	{ flag: "--output", when: "--group-only", group: true },
];
const GROUP_FILE_GLOB = "sub-*";
const MACOS_PATH = /(^|[=:\s])\/(Volumes|Users)\//;

function flagValue(args, flag) {
	for (let i = 0; i < args.length; i++) {
		if (args[i] === flag && i + 1 < args.length) return args[i + 1];
		if (args[i].startsWith(`${flag}=`)) return args[i].slice(flag.length + 1);
	}
	return undefined;
}

/** Scripts, without folder and ending, whose group inputs sit in subfolders: `nestedGroupScripts` in the config file. */
function readNestedGroupScripts() {
	try {
		const names = JSON.parse(readFileSync(CONFIG_PATH, "utf8")).nestedGroupScripts;
		return Array.isArray(names) ? names : [];
	} catch {
		return [];
	}
}

/** `a/b/fit.py` and the module `a.b.fit` are both `fit`. */
function stem(path = "") {
	return path.replace(/\.(?:py|sh)$/, "").split(/[/.]/).pop();
}

function hasFlag(args, flag) {
	return args.some((a) => a === flag || a.startsWith(`${flag}=`));
}

/**
 * Positional job arguments the script forwards into a path option, read from the
 * script itself: `dir=${1:?...}` followed by `--group-tg-dir "${dir}"` maps $1 to
 * that option, so `decoding_group_tg.sh <folder>` gets the same group check.
 */
export function positionalPathRules(body) {
	const out = [];
	for (const m of body.matchAll(/^[ \t]*([A-Za-z_]\w*)=\$\{?([1-9])\b/gm)) {
		const [, name, index] = m;
		const use = body.match(new RegExp(`(--[\\w-]+)[ \\t=]+"?\\$\\{?${name}\\}?"?`));
		const rule = use && PATH_RULES.find((r) => r.flag === use[1] && !r.when);
		if (rule) out.push({ ...rule, index: Number(index) - 1, label: `positional $${index} (→ ${rule.flag})` });
	}
	return out;
}

/**
 * Argument pre-flight for cluster_submit, run before sbatch. Pure: it combines
 * the arguments, the script body and the path results of inspectRemoteScript.
 *
 * Returns { blocks: string[], notes: string[] }.
 */
export function argumentChecks({ script, args = [], array, body = "", paths = {}, missingPyMods = [], nestedGroupScripts = readNestedGroupScripts() }) {
	const blocks = [];
	const notes = [];

	for (const mod of missingPyMods)
		blocks.push(
			`script runs \`python -m ${mod}\` but never sets PYTHONPATH, and src/${mod.split(".")[0]} only resolves with src on PYTHONPATH; add \`export PYTHONPATH="<repo>/src\${PYTHONPATH:+:\${PYTHONPATH}}"\` like the other cluster scripts.`,
		);

	for (const arg of args) {
		if (MACOS_PATH.test(arg))
			blocks.push(`argument ${JSON.stringify(arg)} is a macOS path (/Volumes/ or /Users/); the job runs on the Linux cluster — pass the cluster path.`);
		if (/\$\{?[A-Za-z_]/.test(arg))
			blocks.push(
				`argument ${JSON.stringify(arg)} contains a shell variable; sbatch passes arguments verbatim, so it is never expanded. Reference the variable inside the job script instead.`,
			);
	}

	if (array && !/SLURM_ARRAY_TASK_ID/.test(body))
		blocks.push(
			`array ${array} requested, but ${script} never references SLURM_ARRAY_TASK_ID, so every task would run the same work. Use a job script that maps the task id to a participant, or drop the array.`,
		);

	// Path existence: explicit options plus positionals the script forwards into one.
	const nestedGroup = hasFlag(args, "--group") && [script, args[0] === "-m" ? args[1] : args[0]].some((p) => nestedGroupScripts.includes(stem(p)));
	const checks = [];
	for (const rule of PATH_RULES) {
		if (rule.when && !hasFlag(args, rule.when)) continue;
		const value = flagValue(args, rule.flag);
		if (value !== undefined) {
			// These scripts keep group inputs in subfolders, so only the folder's existence is checked.
			const group = Boolean(rule.group) && !(nestedGroup && rule.flag === "--output-dir");
			checks.push({ label: rule.flag, path: value, group });
		}
	}
	for (const rule of positionalPathRules(body)) {
		const value = args[rule.index];
		if (value !== undefined && !value.startsWith("-")) checks.push({ label: rule.label, path: value, group: Boolean(rule.group) });
	}
	// A job that cds elsewhere resolves relative paths there, not in the submit dir.
	const changesDir = /^[ \t]*cd[ \t]/m.test(body);
	for (const c of checks) {
		if (!c.path.startsWith("/") && changesDir) {
			notes.push(`${c.label} ${c.path}: relative path not checked (the job script changes directory).`);
			continue;
		}
		const status = paths[c.path];
		if (status === "missing" || (c.group && status === "file")) blocks.push(`${c.label} ${c.path} does not exist on the cluster.`);
		else if (c.group && status === "empty")
			blocks.push(`${c.label} ${c.path} has no participant files (${GROUP_FILE_GLOB}); run the participant stage first.`);
	}
	return { blocks, notes };
}

export function countArray(spec) {
	const m = String(spec).match(/^(\d+)-(\d+)/);
	if (m) return Number(m[2]) - Number(m[1]) + 1;
	if (/^\d+$/.test(String(spec))) return 1;
	return 1;
}

/**
 * Upload one local file or directory to the cluster with rsync, riding the same
 * ControlMaster socket as every other call. rsync spawns its own ssh, so the
 * socket is checked once more right before it starts.
 */
export async function rsyncUpload({ source, dest, dryRun = false, timeoutSeconds, exclude, ignoreExisting }) {
	const conn = connection;
	if (!conn || !(await socketAlive(conn))) {
		connection = undefined;
		logGuard(`blocked rsync upload: no live socket in ${socketDir()}`);
		return { error: noConnectionMessage() };
	}

	const rawSource = String(source ?? "").trim();
	if (!rawSource) return { error: "source is required (local path on this machine)." };
	if (/^[^/]+:/.test(rawSource)) return { error: `source must be a local path, not a remote rsync path: ${rawSource}` };
	const expanded = rawSource.startsWith("~/") ? join(homedir(), rawSource.slice(2)) : rawSource;
	const localPath = resolve(expanded);
	try {
		statSync(localPath);
	} catch {
		return { error: `local source not found: ${localPath}` };
	}

	const remoteDest = String(dest ?? "").trim();
	if (!remoteDest) return { error: "dest is required (remote path on the cluster)." };
	if (/^\/(Volumes|Users)\//.test(remoteDest))
		return { error: `dest ${remoteDest} is a macOS path; pass the cluster path.` };
	if (/[\0\r\n]/.test(remoteDest)) return { error: "dest contains a control character." };
	// With a folder as dest, the file keeps its local name.
	const target = `${remoteDest}/${basename(localPath)}`;
	if (/(^|\/)\.git(\/|$)/.test(target)) return { error: "a .git folder is not uploaded: commit here and call cluster_sync." };
	if (/(^|\/)\.(ssh|bash\w*|profile|zsh\w*|kshrc|cshrc|login|logout|forward|rhosts|gitconfig|config\/git|local\/bin)(\/|$)/.test(target))
		return { error: `dest ${remoteDest} is part of the login setup, which agents must not change. Ask the user.` };
	if (remoteDest.startsWith("-")) return { error: `dest must not start with '-': ${remoteDest}` };

	return runRsync(conn, [localPath, `${conn.hostName}:${remoteDest}`], {
		dryRun, timeoutSeconds, exclude: [".git", exclude ?? []].flat(), ignoreExisting,
		done: `${dryRun ? "Dry run: would upload" : "Uploaded"} ${localPath} -> ${conn.label}:${remoteDest} (${conn.user}@${conn.hostName})`,
	});
}

/** The other way: cluster to this machine. Never deletes local files. */
export async function rsyncDownload({ source, dest, dryRun = false, timeoutSeconds, exclude, ignoreExisting }) {
	const conn = connection;
	if (!conn || !(await socketAlive(conn))) {
		connection = undefined;
		logGuard(`blocked rsync download: no live socket in ${socketDir()}`);
		return { error: noConnectionMessage() };
	}
	const remote = String(source ?? "").trim();
	if (!remote) return { error: "source is required (path on the cluster)." };
	if (/^\/(Volumes|Users)\//.test(remote)) return { error: `source ${remote} is a macOS path; pass the cluster path.` };
	if (/[\0\r\n]/.test(remote) || remote.startsWith("-") || /^[^/]+:/.test(remote)) return { error: `source must be a plain path on the cluster: ${remote}` };
	const rawDest = String(dest ?? "").trim();
	if (!rawDest) return { error: "dest is required (local path on this machine)." };
	const expanded = rawDest.startsWith("~/") ? join(homedir(), rawDest.slice(2)) : rawDest;
	if (!expanded.startsWith("/")) return { error: `dest must be an absolute local path or start with ~/: ${rawDest}` };
	const localPath = resolve(expanded) + (expanded.endsWith("/") ? "/" : "");
	try {
		statSync(dirname(localPath));
	} catch {
		return { error: `the folder ${dirname(localPath)} does not exist here; create it first.` };
	}
	return runRsync(conn, [`${conn.hostName}:${remote}`, localPath], {
		dryRun, timeoutSeconds, exclude, ignoreExisting,
		done: `${dryRun ? "Dry run: would download" : "Downloaded"} ${conn.label}:${remote} -> ${localPath}`,
	});
}

/** Where Nix and Homebrew put rsync. Apps started from the Dock lack these in PATH. */
const RSYNC_DIRS = ["/run/current-system/sw/bin", `/etc/profiles/per-user/${userInfo().username}/bin`, join(homedir(), ".nix-profile/bin"), "/opt/homebrew/bin", "/usr/local/bin"];
let rsyncPath;

/** The first rsync that is not Apple's openrsync, which lacks --protect-args. */
function findRsync() {
	if (rsyncPath) return rsyncPath;
	for (const dir of [...(process.env.PATH ?? "").split(":"), ...RSYNC_DIRS]) {
		if (!dir.startsWith("/")) continue;
		const candidate = join(dir, "rsync");
		const probe = spawnSync(candidate, ["--version"], { encoding: "utf8", timeout: 5000 });
		if (probe.status === 0 && !/openrsync/i.test(probe.stdout + probe.stderr)) return (rsyncPath = candidate);
	}
}

function runRsync(conn, paths, { dryRun, timeoutSeconds, exclude, ignoreExisting, done }) {
	const rsync = findRsync();
	if (!rsync) return { error: "no usable rsync on this machine: macOS's own openrsync lacks --protect-args. Ask the user to install rsync with Nix or Homebrew." };
	const maxWait = Math.max(Number(process.env.CLUSTER_UPLOAD_MAX_SECONDS) || 150, 10);
	const timeout = Math.min(Math.max(Number(timeoutSeconds ?? maxWait), 10), maxWait);
	const controlPath = conn.path.replace(/'/g, `'\\''`);
	const sshCmd = `ssh -o ControlMaster=no -o BatchMode=yes -o ConnectTimeout=5 -o LogLevel=ERROR -o ControlPath='${controlPath}' -p ${conn.port} -l ${conn.user}`;
	const args = [
		"-a",
		// Unfinished files wait in this folder, so none looks complete under its real name.
		"--partial-dir=.rsync-partial",
		"--out-format=copied %n",
		"--stats",
		"--human-readable",
		"--protect-args",
		...(dryRun ? ["-n"] : []),
		...(ignoreExisting ? ["--ignore-existing"] : []),
		...[exclude ?? []].flat().map((pattern) => `--exclude=${pattern}`),
		"-e",
		sshCmd,
		"--",
		...paths,
	];

	return new Promise((finish) => {
		const child = spawn(rsync, args, { stdio: ["ignore", "pipe", "pipe"] });
		let out = "";
		let line = "";
		let copied = 0;
		let err = "";
		let timedOut = false;
		const timer = setTimeout(() => {
			timedOut = true;
			child.kill("SIGTERM"); // rsync keeps the unfinished file, which SIGKILL would lose
			setTimeout(() => child.kill("SIGKILL"), 10_000).unref();
		}, timeout * 1000);
		child.stdout.on("data", (b) => {
			const lines = (line + b.toString("utf8")).split("\n");
			line = lines.pop();
			for (const text of lines) {
				if (!text.startsWith("copied ")) out = `${out}${text}\n`.slice(-64 * 1024);
				else if (!text.endsWith("/")) copied++;
			}
		});
		child.stderr.on("data", (b) => {
			if (err.length < 64 * 1024) err += b.toString("utf8");
		});
		child.on("error", (e) => {
			clearTimeout(timer);
			finish({ error: `rsync could not start: ${e?.message ?? e}` });
		});
		child.on("close", (code) => {
			clearTimeout(timer);
			out += line;
			if (timedOut && code !== 0) {
				return finish({
					text: `NOT FINISHED, but no error: ${copied} files copied in this call, then its ${timeout} s were over. Call again with the same arguments to go on; files that are done are skipped.`,
				});
			}
			const detail = (err || out).trim();
			if (code !== 0) return finish({ error: `rsync failed (exit ${code}): ${detail.slice(0, 1000) || "no detail"}` });
			const stats = out.trim().split("\n").slice(-14).join("\n").slice(-2000);
			finish({
				text: [
					done,
					stats ? `\n${stats}` : "",
				]
					.filter(Boolean)
					.join("\n"),
			});
		});
	});
}

export function shellQuote(value) {
	return `'${String(value).replace(/'/g, `'\\''`)}'`;
}


export function clusterHost() {
	return connection?.label;
}
export async function clusterLimits({ refresh = false } = {}) {
	await discoverConnection();
	return readLimits({ refresh });
}
