/** One handler per tool, keyed by the spec name. */
import { humanDuration, mibToGiB, minutesToSlurm, parseSqueue } from "./parse.mjs";
import {
	checkJob,
	countArray,
	ensureConnection,
	formatSacctLines,
	inspectRemoteScript,
	limitsSummary,
	pendingHints,
	argumentChecks,
	readLimits,
	readState,
	rsyncDownload,
	rsyncUpload,
	shellQuote,
	ssh,
	suggestForReason,
	unreachable,
	writeState,
} from "./cluster.mjs";
import { clusterSync, GIT_PRELUDE } from "./git.mjs";
import { refuse } from "./look.mjs";
import { memFlag, nextStep, slurmHandlers } from "./slurm-tool.mjs";

export const HANDLERS = {
	"cluster_limits": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const limits = await readLimits({ refresh: args?.refresh === true });
			return { text: limits.error ?? limitsSummary(limits) };
		},
	"cluster_check": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			return checkJob(args);
		},
	"cluster_submit": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const inspect = await inspectRemoteScript(args.script, args.workdir, args.args ?? []);
			if (inspect.error) return { text: inspect.error, isError: true };
			if (inspect.block) {
				return { text: `Not submitted — pre-flight failed.\n\n${inspect.block}`, isError: true };
			}

			const headers = inspect.headers ?? {};
			const cpus = args.cpus ?? headers.cpus ?? 1;
			const memMiB =
				args.memGiB !== undefined
					? Math.round(Number(args.memGiB) * 1024)
					: headers.memMiB ?? (headers.memPerCpuMiB ? headers.memPerCpuMiB * cpus : 0);
			const timeMinutes = args.timeMinutes ?? headers.timeMinutes ?? 60;
			const arraySpec = args.array ?? headers.array;
			const arrayCount = arraySpec ? countArray(arraySpec) : 1;

			const pre = argumentChecks({
				script: args.script,
				args: args.args ?? [],
				array: arraySpec,
				body: inspect.body,
				paths: inspect.paths,
				missingPyMods: inspect.missingPyMods,
			});
			if (pre.blocks.length) {
				return {
					text: [
						"Not submitted — argument pre-flight failed.",
						"",
						...pre.blocks.map((b) => `- ${b}`),
						...(pre.notes.length ? ["", ...pre.notes.map((n) => `Note: ${n}`)] : []),
					].join("\n"),
					isError: true,
				};
			}
			const check = await checkJob({
				partition: args.partition ?? headers.partition,
				cpus,
				memMiB,
				memGiB: memMiB ? mibToGiB(memMiB) : 0,
				timeMinutes,
				arrayCount,
				nodes: headers.nodes ?? 1,
			});
			if (check.error) return { text: check.error };
			if (!check.ok) {
				return { text: `Not submitted — pre-flight failed.\n\n${check.text}`, isError: true };
			}

			const dependency = args.dependency === undefined || args.dependency === null ? "" : String(args.dependency).trim();
			if (dependency && !/^[A-Za-z][A-Za-z0-9_:-]*(?:[?,][A-Za-z0-9_:,-]+)*$/.test(dependency)) {
				return {
					text: `Not submitted — invalid dependency ${JSON.stringify(dependency)}. Use Slurm form such as afterok:198625 or afterok:198625:198626.`,
					isError: true,
				};
			}
			const env = Object.entries(args.env ?? {});
			const badName = env.find(([name]) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(name) || /^(SBATCH_|SLURM_|PATH$)/.test(name));
			if (badName) return { text: `Not submitted — env cannot set ${JSON.stringify(badName[0])}. Use the options of this tool for what the job asks for.`, isError: true };
			const variables = env.map(([name, value]) => `export ${name}=${shellQuote(String(value))} && `).join("");
			const quoted = [args.script, ...(args.args ?? [])].map(shellQuote).join(" ");
			const sbatchFlags = [
				`--partition=${check.partition}`,
				args.cpus ? `--cpus-per-task=${Number(args.cpus)}` : null,
				args.memGiB ? memFlag(args.memGiB) : null,
				args.timeMinutes ? `--time=${minutesToSlurm(Number(args.timeMinutes))}` : null,
				args.array ? `--array=${args.array.replace(/[^0-9,%:-]/g, "")}` : null,
				args.jobName ? `--job-name=${shellQuote(args.jobName)}` : null,
				`--comment=${shellQuote(["agent", String(args.note ?? "").replace(/\s+/g, " ").trim().slice(0, 120)].filter(Boolean).join(": "))}`,
				dependency ? `--dependency=${dependency}` : null,
				"--parsable",
			]
				.filter(Boolean)
				.join(" ");

			// `slurm submit` (cluster-jobs) is sbatch that refuses a job that must fail and saves the command for cluster_rerun.
			const submit = '$([ -x ~/.local/bin/slurm ] && echo ~/.local/bin/slurm submit || echo sbatch)';
			const command = `${args.workdir ? `cd ${shellQuote(args.workdir)} && ` : ""}${variables}${submit} ${sbatchFlags} ${quoted}`;
			const result = await ssh(command, 30_000);
			const failure = unreachable(result);
			if (failure) return { text: failure };
			const jobId = result.out.trim().split(";")[0].trim();
			if (result.code !== 0 || !/^\d+$/.test(jobId)) {
				return { text: `sbatch failed (exit ${result.code}): ${(result.err || result.out).trim().slice(0, 800)}`, isError: true };
			}

			const state = readState();
			state.jobs[jobId] = {
				jobId,
				script: args.script,
				args: args.args ?? [],
				partition: check.partition,
				cpus,
				memGiB: memMiB ? mibToGiB(memMiB) : undefined,
				timeMinutes,
				array: arraySpec,
				dependency: dependency || undefined,
				submittedAt: new Date().toISOString(),
			};
			writeState(state);

			const scriptWarnings = inspect.warnings ?? [];
			return {
				text: [
					`Submitted ${jobId}.`,
					dependency ? `Dependency: ${dependency} (starts only after the dependency is satisfied).` : null,
					"Argument pre-flight passed.",
					...pre.notes.map((n) => `Note: ${n}`),
					...(scriptWarnings.length ? ["", ...scriptWarnings.map((w) => `Warning: ${w}`)] : []),
					"",
					check.text,
					"",
					nextStep(jobId),
				].filter((line) => line !== null).join("\n"),
				jobId,
			};
		},
	"cluster_status": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const id = args.jobId ? String(args.jobId).replace(/[^0-9_\[\]]/g, "") : "";
			const script = [
				id
					? `squeue -h -j ${id} -o '%i|%T|%C|%m|%l|%r|%P' 2>/dev/null`
					: "squeue -h -u $(whoami) -o '%i|%T|%C|%m|%l|%r|%P' 2>/dev/null",
				"echo '###SACCT'",
				id
					? `sacct -n -P -X -j ${id} -o JobID,JobName,State,ExitCode,Elapsed,MaxRSS,ReqMem,Partition,TotalCPU,AllocCPUS 2>/dev/null`
					: "sacct -n -P -X -u $(whoami) -S now-3days -o JobID,JobName,State,ExitCode,Elapsed,MaxRSS,ReqMem,Partition,TotalCPU,AllocCPUS 2>/dev/null | tail -40",
			].join("\n");
			const result = await ssh(script);
			const failure = unreachable(result);
			if (failure) return { text: failure };
			const [queuePart, sacctPart] = result.out.split("###SACCT");
			const jobs = parseSqueue(queuePart ?? "");
			const lines = [];
			if (jobs.length) {
				lines.push("Queue:");
				for (const job of jobs) {
					const mem = job.memMiB ? `${mibToGiB(job.memMiB)} GiB` : "default mem";
					lines.push(
						`  ${job.jobId.padEnd(12)} ${job.state.padEnd(10)} ${String(job.cpus).padStart(3)} cpu  ${mem.padEnd(11)} ${humanDuration(job.timeLimitMinutes).padEnd(7)} ${job.reason && job.reason !== "None" ? `reason: ${job.reason}` : ""}`,
					);
				}
			} else {
				lines.push("Queue: no jobs of yours are queued or running.");
			}
			const hints = pendingHints(sacctPart ?? "");
			if (hints.length) lines.push("", ...hints);
			const finished = formatSacctLines(sacctPart ?? "");
			if (finished.length) {
				lines.push("", "sacct:");
				lines.push(...finished.slice(-15).map((l) => `  ${l}`));
			}
			return { text: lines.join("\n") };
		},
	"cluster_logs": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const count = Math.min(Math.max(Number(args.lines ?? 60), 5), 400);
			let path = args.path ? shellQuote(args.path) : null;
			if (!path && args.jobId) {
				const id = String(args.jobId).replace(/[^0-9_]/g, "");
				path = `$(ls -t cluster/slurm/logs/*_${id}*.out cluster/slurm/logs/*${id}*.out 2>/dev/null | head -1)`;
			}
			if (!path) return { text: "Give either path or jobId." };
			const script = args.grep
				? `f=${path}; [ -f "$f" ] || { echo NOFILE; exit 0; }; grep -E ${shellQuote(args.grep)} "$f" | tail -${Math.min(count, 60)}`
				: `f=${path}; [ -f "$f" ] || { echo NOFILE; exit 0; }; tail -${count} "$f"`;
			const result = await ssh(script, 20_000);
			const failure = unreachable(result);
			if (failure) return { text: failure };
			if (result.out.trim() === "NOFILE") return { text: "No log file found at that path." };
			if (!result.out.trim()) return { text: "Log is empty (job may not have started)." };
			return { text: result.out.trim().slice(-12_000) };
		},
	"cluster_wait": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const rawId = args.jobId === undefined || args.jobId === null ? "" : String(args.jobId);
			const ids = rawId
				.split(/[,\s]+/)
				.map((part) => part.replace(/[^0-9_]/g, ""))
				.filter((part) => part.length > 0);
			const id = ids[0] ?? "";
			// The client kills an MCP tool call at its own per-server timeout (Agy: 180s
			// by default, T3 Code: 180s). Wait less than that so the call always returns
			// a result instead of being cut off with nothing to show. Agy's cluster entry
			// raises its timeoutSeconds and sets CLUSTER_WAIT_MAX_SECONDS to match.
			const maxWait = Math.max(Number(process.env.CLUSTER_WAIT_MAX_SECONDS) || 160, 30);
			const timeout = Math.min(Math.max(Number(args.timeoutSeconds ?? maxWait), 30), maxWait);
			const tail = Math.min(Math.max(Number(args.tailLines ?? 40), 0), 200);

			// Several jobs at once: wait until ALL of them leave the queue, then
			// report each one's final state. This is what a batch submission wants,
			// and it replaces one wait per job.
			if (ids.length > 1) {
				const list = ids.join(",");
				const batchScript = `
deadline=$((SECONDS + ${timeout}))
while [ $SECONDS -lt $deadline ]; do
  left=$(squeue -h -j "${list}" -o '%i' 2>/dev/null | wc -l | tr -d ' ')
  [ "$left" -eq 0 ] && break
  pause=20; rem=$((deadline - SECONDS)); [ "$pause" -gt "$rem" ] && pause=$rem
  sleep "$pause"
done
echo '###STILL'
squeue -h -j "${list}" -o '%i|%T|%r|%M' 2>/dev/null
echo '###SACCT'
sacct -n -P -X -j "${list}" -o JobID,JobName,State,ExitCode,Elapsed,MaxRSS,ReqMem,Partition,TotalCPU,AllocCPUS 2>/dev/null
exit 0`;
				const batchResult = await ssh(batchScript, (timeout + 90) * 1000);
				const batchFailure = unreachable(batchResult);
				if (batchFailure) {
					return {
						text: `${batchFailure}\n\nThe jobs keep running on the cluster; only the wait was lost. Call cluster_status without a jobId later.`,
					};
				}
				const [stillPart, sacctPart] = batchResult.out.split("###SACCT");
				const still = (stillPart ?? "").split("###STILL").pop().trim();
				if (still) {
					const rows = still.split("\n").map((line) => {
						const [jid, state, reason, elapsed] = line.split("|");
						const why = reason && reason !== "None" ? `  reason: ${reason}` : "";
						return `  ${(jid ?? "").padEnd(10)} ${(state ?? "").padEnd(10)} ${elapsed ?? ""}${why}`;
					});
					return {
						text: [
							`${ids.length} jobs still not finished after ${timeout}s:`,
							...rows,
							"",
							"Call cluster_wait again with the same id list to block further; do not poll individually.",
						].join("\n"),
					};
				}
				const finished = formatSacctLines((sacctPart ?? "").trim());
				return {
					text: [
						`All ${ids.length} jobs finished within ${timeout}s:`,
						...finished.map((line) => `  ${line}`),
					].join("\n"),
				};
			}

			// No jobId: wait for the whole queue. This is the form to use for
			// "how are my jobs doing", so one call covers minutes instead of
			// hundreds of cluster_status polls.
			if (!id) {
				const queueScript = `
deadline=$((SECONDS + ${timeout}))
base=$(squeue -h -u "$(whoami)" -o '%i|%T|%r' 2>/dev/null | sort)
while [ $SECONDS -lt $deadline ]; do
  now=$(squeue -h -u "$(whoami)" -o '%i|%T|%r' 2>/dev/null | sort)
  if [ "$now" != "$base" ] || [ -z "$now" ]; then
    echo "CHANGED"
    echo "$now"
    exit 0
  fi
  pause=15; rem=$((deadline - SECONDS)); [ "$pause" -gt "$rem" ] && pause=$rem
  sleep "$pause"
done
echo "UNCHANGED"
echo "$now"
exit 0`;
				const queueResult = await ssh(queueScript, (timeout + 90) * 1000);
				const queueFailure = unreachable(queueResult);
				if (queueFailure) return { text: queueFailure };
				const qLines = queueResult.out.trim().split("\n");
				const verdict = (qLines[0] || "UNCHANGED").trim();
				const queue = qLines.slice(1).join("\n").trim();
				const waited = `${timeout}s`;
				if (verdict === "CHANGED") {
					return {
						text: [
							`Queue changed within ${waited}.`,
							queue ? `\n${queue}` : "Queue is now empty.",
							"",
							"Next: cluster_status for detail, or cluster_logs with a finished job id.",
						].filter(Boolean).join("\n"),
					};
				}
				return {
					text: [
						`No change in your queue after ${waited}.`,
						queue ? `\n${queue}` : "Queue is empty.",
						"",
						"The state is unchanged by definition - do not poll again right away. Do other work or end the turn, then call cluster_wait again later if you still need the result.",
					].filter(Boolean).join("\n"),
				};
			}
			const script = `
id=${id}; deadline=$((SECONDS + ${timeout}))
while [ $SECONDS -lt $deadline ]; do
  line=$(squeue -h -j "$id" -o '%T|%r|%M' 2>/dev/null | head -1)
  [ -z "$line" ] && break
  case "$line" in
    PENDING*|CONFIGURING*) pause=20 ;;
    *) pause=30 ;;
  esac
  rem=$((deadline - SECONDS)); [ "$pause" -gt "$rem" ] && pause=$rem
  sleep "$pause"
done
state=$(squeue -h -j "$id" -o '%T|%r|%M' 2>/dev/null | head -1)
if [ -n "$state" ]; then
  echo "STILL:$state"
else
  echo "FINAL"
  sacct -n -P -X -j "$id" -o JobID,JobName,State,ExitCode,Elapsed,MaxRSS,ReqMem,Partition,TotalCPU,AllocCPUS 2>/dev/null | head -1
fi
echo '###LOG'
f=$(ls -t cluster/slurm/logs/*_${id}*.out cluster/slurm/logs/*${id}*.out 2>/dev/null | head -1)
[ -n "$f" ] && tail -${tail} "$f"
exit 0`;
			const result = await ssh(script, (timeout + 90) * 1000);
			const failure = unreachable(result);
			if (failure) {
				return {
					text: `${failure}\n\nThe job itself keeps running on the cluster; this only lost the wait. Call cluster_status jobId=${id} later.`,
				};
			}
			const [head, log] = result.out.split("###LOG");
			const lines = head.trim().split("\n");
			if (lines[0].startsWith("STILL:")) {
				const [, state, reason, elapsed] = lines[0].split(":");
				const [jobState, pendingReason, runtime] = (state === undefined ? "" : lines[0].slice(6)).split("|");
				return {
					text: [
						`Still ${jobState} after ${timeout}s${runtime ? ` (elapsed ${runtime})` : ""}.`,
						pendingReason && pendingReason !== "None" ? `Pending reason: ${pendingReason}` : "",
						"",
						suggestForReason(pendingReason || ""),
					]
						.filter(Boolean)
						.join("\n"),
				};
			}
			const final = lines[1] ?? "";
			const state = final.split("|")[2] ?? "UNKNOWN";
			const formatted = final ? formatSacctLines(final)[0] : "";
			const hints = pendingHints(final);
			return {
				text: [
					`Job ${id}: ${state}`,
					formatted ? ` ${formatted}` : "",
					...(hints.length ? ["", ...hints] : []),
					"",
					log?.trim() ? `Last ${tail} log lines:\n${log.trim().slice(-8000)}` : "No log output yet.",
				]
					.filter(Boolean)
					.join("\n"),
			};
		},
	"cluster_cancel": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const id = String(args.jobId).replace(/[^0-9_\[\]]/g, "");
			const result = await ssh(`scancel ${id} 2>&1`, 15_000);
			const failure = unreachable(result);
			if (failure) return { text: failure };
			return { text: result.out.trim() || `scancel ${id} returned exit ${result.code}.`, isError: result.code !== 0 };
		},
	"cluster_ls": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const dir = args.path ? String(args.path) : ".";
			const limit = Math.min(Math.max(Number(args.limit ?? 100), 1), 200);
			const q = `'${dir.replace(/'/g, `'\\''`)}'`;
			const script = `d=${q}; [ -d "$d" ] || { echo "NOT_A_DIR:$d"; exit 1; }; ls -lhA -- "$d" | head -n ${limit + 2}`;
			const result = await ssh(script, 15_000);
			const failure = unreachable(result);
			if (failure) return { text: failure, isError: true };
			if (result.code !== 0 || result.out.startsWith("NOT_A_DIR:")) {
				return { text: `Directory not found: ${dir}`, isError: true };
			}
			const lines = result.out.trimEnd().split("\n");
			if (lines.length > limit + 1) {
				return { text: `${lines.slice(0, limit + 1).join("\n")}\n... (truncated at ${limit} entries)` };
			}
			return { text: result.out.trimEnd() || "(empty)" };
		},
	"cluster_upload": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const result = await rsyncUpload({
				source: args.source,
				dest: args.dest,
				dryRun: args.dryRun === true,
				timeoutSeconds: args.timeoutSeconds,
				exclude: args.exclude,
				ignoreExisting: args.ignoreExisting === true,
			});
			if (result.error) return { text: result.error, isError: true };
			return { text: result.text };
		},
	"cluster_download": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const result = await rsyncDownload({ ...args, dryRun: args.dryRun === true, ignoreExisting: args.ignoreExisting === true });
			return result.error ? { text: result.error, isError: true } : { text: result.text };
		},
	"cluster_sync": clusterSync,
	"cluster_run": async (args) => {
			const command = String(args.command ?? "").trim();
			if (!command) return { text: "command is required.", isError: true };
			const reason = refuse(command);
			if (reason) {
				return {
					text: `Not run: ${reason}. cluster_run only looks (ls, find, grep, du, head, wc, sort, stat, git status/log/diff/show, ...) and makes folders (mkdir). Anything else, such as Python, moving or deleting files, goes into a script that you submit with cluster_submit. Files: cluster_upload and cluster_download. New commits: cluster_sync. If the user has to do it, ask them.`,
					isError: true,
				};
			}
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const seconds = Math.round(Math.min(Math.max(Number(args.timeoutSeconds) || 60, 5), 120));
			const enter = args.workdir ? `cd ${shellQuote(args.workdir)} || exit 1; ` : "";
			const result = await ssh(`${enter}timeout -k 5 ${seconds} nice -n 10 bash -c ${shellQuote(GIT_PRELUDE + command)} 2>&1`, (seconds + 15) * 1000);
			const failure = unreachable(result);
			if (failure) return { text: failure, isError: true };
			const most = 20_000;
			const text = result.out.length > most ? `${result.out.slice(0, most / 2)}\n... (${result.out.length - most} characters left out) ...\n${result.out.slice(-most / 2)}` : result.out.trimEnd();
			if (result.code === 124) return { text: `${text}\nStopped after ${seconds} s. The login node is for short commands: submit a job.`.trim(), isError: true };
			return { text: result.code ? `${text}\nexit ${result.code}`.trim() : text || "(no output)", isError: result.code !== 0 };
		},
	"cluster_read": async (args) => {
			const gate = await ensureConnection();
			if (gate.error) return { text: gate.error, isError: true };
			const file = String(args.path);
			const maxBytes = Math.min(Math.max(Number(args.maxBytes ?? 32768), 1), 65536);
			const offset = Math.max(Number(args.offset ?? 0), 0);
			const q = `'${file.replace(/'/g, `'\\''`)}'`;
			const script = `f=${q}; [ -f "$f" ] || { echo "NOT_FOUND"; exit 1; }; n=$(head -c 4096 "$f" | tr -dc '\\0' | wc -c); [ "$n" -gt 0 ] && { echo "BINARY_FILE"; exit 2; }; tail -c +${offset + 1} "$f" | head -c ${maxBytes}`;
			const result = await ssh(script, 15_000);
			const failure = unreachable(result);
			if (failure) return { text: failure, isError: true };
			if (result.code === 1 || result.out.startsWith("NOT_FOUND")) {
				return { text: `File not found: ${file}`, isError: true };
			}
			if (result.code === 2 || result.out.startsWith("BINARY_FILE")) {
				return { text: `Refusing to read binary file: ${file}`, isError: true };
			}
			return { text: result.out };
		},
};

Object.assign(HANDLERS, slurmHandlers({ ...HANDLERS }));
