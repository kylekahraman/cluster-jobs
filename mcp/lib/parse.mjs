/**
 * Slurm output parsing. Pure functions, no I/O — so they can be tested and
 * reused by both front-ends (MCP server and pi tool).
 *
 * Memory is binary throughout: 1 GiB = 1024 MiB, and Slurm's G suffix is GiB.
 */
// -------------------------------------------------------------- unit handling

/** Parse a Slurm memory string to MiB. `G`/`GB` are binary in Slurm. */
export function memToMiB(text) {
	if (text === undefined || text === null) return undefined;
	const s = String(text).trim().toUpperCase();
	if (!s || s === "NONE" || s === "UNLIMITED" || s === "0") return undefined;
	const m = s.match(/^([\d.]+)\s*([KMGT]?)B?$/);
	if (!m) return undefined;
	const value = Number(m[1]);
	const unit = m[2] || "M";
	const factor = { K: 1 / 1024, M: 1, G: 1024, T: 1024 * 1024 }[unit];
	return Math.round(value * factor);
}

export const mibToGiB = (mib) => (mib === undefined ? undefined : Math.round((mib / 1024) * 10) / 10);
export const gibToMiB = (gib) => Math.round(gib * 1024);

/** Parse Slurm time (`MM`, `HH:MM:SS`, `D-HH:MM:SS`) to minutes. */
export function timeToMinutes(text) {
	if (text === undefined || text === null) return undefined;
	const s = String(text).trim();
	if (!s || /^(UNLIMITED|NONE|INFINITE)$/i.test(s)) return undefined;
	const m = s.match(/^(?:(\d+)-)?(?:(\d+):)?(?:(\d+):)?(\d+)$/);
	if (!m) return undefined;
	const [, d, a, b, c] = m;
	if (d !== undefined) return Number(d) * 1440 + Number(a ?? 0) * 60 + Number(b ?? 0);
	if (a !== undefined && b !== undefined) return Number(a) * 60 + Number(b);
	return Number(c);
}

/** Parse Slurm duration (`D-HH:MM:SS`, `HH:MM:SS`, `MM:SS(.ms)`) to seconds. */
export function durationToSeconds(text) {
	if (text === undefined || text === null) return undefined;
	const s = String(text).trim();
	if (!s || /^(UNLIMITED|NONE|INFINITE)$/i.test(s)) return undefined;
	const m = s.match(/^(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+(?:\.\d+)?)$/);
	if (!m) return undefined;
	const [, d, h, min, sec] = m;
	return Number(d ?? 0) * 86400 + Number(h ?? 0) * 3600 + Number(min) * 60 + Number(sec);
}

export function minutesToSlurm(mins) {
	const total = Math.max(1, Math.round(mins));
	const d = Math.floor(total / 1440);
	const h = Math.floor((total % 1440) / 60);
	const m = total % 60;
	return d > 0 ? `${d}-${String(h).padStart(2, "0")}:${String(m).padStart(2, "0")}:00` : `${String(h).padStart(2, "0")}:${String(m).padStart(2, "0")}:00`;
}

export function humanDuration(mins) {
	if (mins === undefined) return "unlimited";
	if (mins < 60) return `${mins}m`;
	if (mins < 1440) return `${Math.floor(mins / 60)}h${mins % 60 ? `${mins % 60}m` : ""}`;
	return `${Math.floor(mins / 1440)}d${Math.floor((mins % 1440) / 60) || ""}${Math.floor((mins % 1440) / 60) ? "h" : ""}`;
}

/** Parse TRES strings: `cpu=64,mem=500G,gres/gpu=2` or `cpu=1000000` (minutes for MaxTRESMins). */
export function parseTres(text) {
	const out = {};
	if (!text) return out;
	for (const part of String(text).split(",")) {
		const [k, v] = part.split("=");
		if (!k || v === undefined) continue;
		const key = k.trim();
		const raw = v.trim();
		if (key === "mem") out.memMiB = memToMiB(raw);
		else if (key === "cpu") out.cpu = Number(raw);
		else if (key === "node") out.node = Number(raw);
		else if (key.startsWith("gres/gpu")) out.gpu = (out.gpu ?? 0) + Number(raw);
		else out[key] = raw;
	}
	return out;
}

// ------------------------------------------------------------------- parsing

/** `scontrol -o show partition` → map of partition → fields (raw key=value). */
export function parseScontrolPartitions(text) {
	const partitions = {};
	for (const line of text.split("\n")) {
		if (!line.trim().startsWith("PartitionName=")) continue;
		const fields = {};
		for (const match of line.matchAll(/(\w+)=((?:[^\s=]|=(?!\w+=))+)/g)) {
			fields[match[1]] = match[2].trim();
		}
		if (!fields.PartitionName) continue;
		partitions[fields.PartitionName] = fields;
	}
	return partitions;
}

function parseSinfoNum(text) {
	if (!text) return undefined;
	const s = String(text).trim().replace(/\+$/, "").toUpperCase();
	const m = s.match(/^([\d.]+)([KMGT]?)$/);
	if (!m) return undefined;
	const scale = { "": 1, K: 1000, M: 1e6, G: 1e9, T: 1e12 }[m[2]];
	return Math.round(Number(m[1]) * scale);
}

/** `sinfo -h -o "%P|%c|%m|%D|%t"` → partition → capacity. */
export function parseSinfo(text) {
	const out = {};
	for (const line of text.split("\n")) {
		const [name, cpus, mem, nodes, state] = line.split("|").map((s) => s?.trim());
		if (!name) continue;
		const partition = name.replace(/\*$/, "");
		const entry = (out[partition] ??= { cpus: 0, memMiB: undefined, nodes: 0, states: new Set() });
		const cpuCount = parseSinfoNum(cpus);
		const memMiB = parseSinfoNum(mem);
		if (cpuCount !== undefined) entry.cpus = Math.max(entry.cpus, cpuCount);
		if (memMiB !== undefined) entry.memMiB = Math.max(entry.memMiB ?? 0, memMiB);
		entry.nodes += Number(nodes) || 0;
		entry.states.add(state);
	}
	for (const entry of Object.values(out)) entry.states = [...entry.states].join(",");
	return out;
}

/** `sacctmgr -nP show qos format=...` → per-QOS limits. */
export function parseQos(text) {
	const qos = {};
	for (const line of text.split("\n")) {
		if (!line.trim()) continue;
		const [name, maxWall, maxTresPerJob, maxTresPerUser, maxJobsPerUser, maxSubmitPerUser, grpTres, maxTresMins] = line.split("|");
		if (!name) continue;
		qos[name.trim()] = {
			maxWallMinutes: timeToMinutes(maxWall),
			maxTresPerJob: parseTres(maxTresPerJob),
			maxTresPerUser: parseTres(maxTresPerUser),
			maxJobsPerUser: Number(maxJobsPerUser) || undefined,
			maxSubmitPerUser: Number(maxSubmitPerUser) || undefined,
			grpTres: parseTres(grpTres),
			maxTresMins: parseTres(maxTresMins),
		};
	}
	return qos;
}

/** `squeue -h -u $USER -o "%i|%T|%C|%m|%l|%r|%P"` → job rows. */
export function parseSqueue(text) {
	return text
		.split("\n")
		.map((line) => line.trim())
		.filter(Boolean)
		.map((line) => {
			const [id, state, cpus, mem, limit, reason, partition] = line.split("|").map((s) => s?.trim());
			return {
				jobId: id,
				state,
				cpus: Number(cpus) || 0,
				memMiB: /^(\d+)M?$/.test(mem ?? "") ? Number(mem.replace("M", "")) : memToMiB(mem),
				timeLimitMinutes: timeToMinutes(limit),
				reason,
				partition,
			};
		});
}

/** Parse `#SBATCH` directives from a batch script. */
export function parseSbatchHeaders(text) {
	const out = { hasErrorFlag: false };
	for (const line of String(text ?? "").split("\n")) {
		const m = line.match(/^\s*#SBATCH\s+(.+?)\s*$/);
		if (!m) continue;
		const rest = m[1].replace(/\s+#.*$/, "");
		const tokens = rest.match(/(?:[^\s"']+|"[^"]*"|'[^']*')+/g) ?? [];
		for (let i = 0; i < tokens.length; i++) {
			const tok = tokens[i].replace(/^['"]|['"]$/g, "");
			const eq = tok.indexOf("=");
			const flag = eq >= 0 ? tok.slice(0, eq) : tok;
			let val = eq >= 0 ? tok.slice(eq + 1) : undefined;
			const takeNext = () => {
				if (val === undefined && i + 1 < tokens.length) {
					i += 1;
					val = tokens[i].replace(/^['"]|['"]$/g, "");
				}
				return val;
			};
			if (flag === "--partition" || flag === "-p") out.partition = takeNext();
			else if (flag === "--cpus-per-task" || flag === "-c") out.cpus = Number(takeNext()) || undefined;
			else if (flag === "--nodes" || flag === "-N") out.nodes = Number(String(takeNext()).split("-")[0]) || undefined;
			else if (flag === "--mem") out.memMiB = memToMiB(takeNext());
			else if (flag === "--mem-per-cpu") out.memPerCpuMiB = memToMiB(takeNext());
			else if (flag === "--time" || flag === "-t") out.timeMinutes = timeToMinutes(takeNext());
			else if (flag === "--array" || flag === "-a") out.array = takeNext();
			else if (flag === "--output" || flag === "-o") out.output = takeNext();
			else if (flag === "--error" || flag === "-e") {
				takeNext();
				out.hasErrorFlag = true;
			} else if (flag === "--chdir" || flag === "-D") out.chdir = takeNext();
			else if (flag === "--job-name" || flag === "-J") out.jobName = takeNext();
		}
	}
	return out;
}

/** Parse `sacct -n -P -X -o JobID,JobName,State,ExitCode,Elapsed,MaxRSS,ReqMem,Partition[,TotalCPU,AllocCPUS]`. */
export function parseSacct(text) {
	return String(text ?? "")
		.split("\n")
		.map((l) => l.trim())
		.filter(Boolean)
		.map((line) => {
			const [jobId, jobName, state, exitCode, elapsed, maxRss, reqMem, partition, totalCpu, allocCpus] = line.split("|");
			const elapsedSec = durationToSeconds(elapsed);
			const totalCpuSec = durationToSeconds(totalCpu);
			const cpus = Number(allocCpus) || undefined;
			const maxRssMiB = memToMiB(maxRss);
			const reqUnit = String(reqMem ?? "").trim();
			const perCpu = /c$/i.test(reqUnit);
			const baseReqMiB = memToMiB(reqUnit.replace(/[cn]$/i, ""));
			const reqMemMiB = baseReqMiB !== undefined ? (perCpu && cpus ? baseReqMiB * cpus : baseReqMiB) : undefined;
			const cpuEffPct =
				elapsedSec && elapsedSec > 0 && totalCpuSec !== undefined && cpus
					? Math.round((totalCpuSec / (elapsedSec * cpus)) * 100)
					: undefined;
			const memEffPct =
				maxRssMiB !== undefined && reqMemMiB && reqMemMiB > 0 ? Math.round((maxRssMiB / reqMemMiB) * 100) : undefined;
			return {
				raw: line,
				jobId,
				jobName,
				state,
				exitCode,
				elapsed,
				elapsedSec,
				maxRssMiB,
				reqMemMiB,
				partition,
				cpus,
				cpuEffPct,
				memEffPct,
			};
		});
}

