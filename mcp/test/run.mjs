#!/usr/bin/env node
/**
 * Offline test: drives the MCP server over stdio with a fake `ssh` on PATH, so
 * every parser and every tool path is exercised without touching the queue.
 */
import { spawn, spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { chmodSync, existsSync, readFileSync } from "node:fs";

const here = dirname(fileURLToPath(import.meta.url));
chmodSync(join(here, "fake-ssh", "ssh"), 0o755);

import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";

const sshLog = join(mkdtempSync(join(tmpdir(), "cluster-mcp-test-")), "ssh.log");
// Remote folder for the argument pre-flight (the fake ssh runs it here). Empty by
// default: no repository hook, so only the generic checks apply.
process.env.FAKE_WORKDIR = mkdtempSync(join(tmpdir(), "cluster-mcp-workdir-"));
const socketDir = join(mkdtempSync(join(tmpdir(), "cluster-mcp-sockets-")), "sockets");
mkdirSync(socketDir, { recursive: true });
writeFileSync(join(socketDir, "tester@hub1.example:22"), "");
await new Promise((r) => setTimeout(r, 20));
writeFileSync(join(socketDir, "tester@hub2.example:22"), "");

const server = spawn(process.execPath, [join(here, "..", "server.mjs")], {
	env: {
		...process.env,
		PATH: `${join(here, "fake-ssh")}:${join(here, "fake-rsync")}:${process.env.PATH}`,
		CLUSTER_SOCKET_DIR: socketDir,
		FAKE_SSH_LOG: sshLog,
	},
	stdio: ["pipe", "pipe", "pipe"],
});

let buffer = "";
const pending = new Map();
let nextId = 1;

server.stdout.on("data", (chunk) => {
	buffer += chunk.toString();
	let index;
	while ((index = buffer.indexOf("\n")) >= 0) {
		const line = buffer.slice(0, index).trim();
		buffer = buffer.slice(index + 1);
		if (!line) continue;
		const message = JSON.parse(line);
		const resolve = pending.get(message.id);
		if (resolve) {
			pending.delete(message.id);
			resolve(message);
		}
	}
});

function request(method, params) {
	const id = nextId++;
	return new Promise((resolve) => {
		pending.set(id, resolve);
		server.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
	});
}

function call(name, args) {
	return request("tools/call", { name, arguments: args });
}

function readFileSyncSafe(path) {
	try {
		return readFileSync(path, "utf8");
	} catch {
		return "";
	}
}
function existsSyncOrEmpty(path) {
	return existsSync(path) && readFileSyncSafe(path).trim().length > 0;
}

const failures = [];
function check(label, condition, detail = "") {
	if (condition) console.log(`  ok   ${label}`);
	else {
		console.log(`  FAIL ${label}${detail ? `\n       ${detail.replace(/\n/g, "\n       ")}` : ""}`);
		failures.push(label);
	}
}

// --- guard: no configured host must refuse without touching ssh
const noHostDir = mkdtempSync(join(tmpdir(), "cluster-mcp-nohost-"));
const noHostLog = join(noHostDir, "ssh.log");
const noHost = spawn(process.execPath, [join(here, "..", "server.mjs")], {
	env: {
		...process.env,
		HOME: noHostDir,
		PATH: `${join(here, "fake-ssh")}:${join(here, "fake-rsync")}:${process.env.PATH}`,
		CLUSTER_SOCKET_DIR: join(noHostDir, "empty-sockets"),
		FAKE_SSH_LOG: noHostLog,
	},
	stdio: ["pipe", "pipe", "pipe"],
});
const noHostReply = await new Promise((resolve) => {
	noHost.stdout.on("data", (chunk) => resolve(chunk.toString().trim()));
	noHost.stdin.write(
		`${JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "cluster_limits", arguments: {} } })}\n`,
	);
});
noHost.kill();
const noHostText = JSON.parse(noHostReply).result?.content?.[0]?.text ?? "";
check("refuses when no ssh socket exists", /no live authenticated ssh session/.test(noHostText), noHostText);
check("did not call ssh when no socket exists", !existsSyncOrEmpty(noHostLog), noHostLog);
check("refusal is one curated message, not a truncated paste", !/Do n[A-Z]/.test(noHostText) && (noHostText.match(/Nothing was submitted/g) ?? []).length === 1, noHostText);

// --- guard: no live socket must refuse and never dial
const blockedLog = join(mkdtempSync(join(tmpdir(), "cluster-mcp-blocked-")), "ssh.log");
const blocked = spawn(process.execPath, [join(here, "..", "server.mjs")], {
	env: {
		...process.env,
		PATH: `${join(here, "fake-ssh")}:${join(here, "fake-rsync")}:${process.env.PATH}`,
		CLUSTER_SOCKET_DIR: socketDir,
		FAKE_NO_CONN: "1",
		FAKE_SSH_LOG: blockedLog,
	},
	stdio: ["pipe", "pipe", "pipe"],
});
const blockedReply = await new Promise((resolve) => {
	blocked.stdout.on("data", (chunk) => resolve(chunk.toString().trim()));
	blocked.stdin.write(
		`${JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "cluster_submit", arguments: { script: "x.sh" } } })}\n`,
	);
});
blocked.kill();
const blockedText = JSON.parse(blockedReply).result?.content?.[0]?.text ?? "";
const dialed = existsSyncOrEmpty(blockedLog) ? readFileSyncSafe(blockedLog).trim().split("\n") : [];
check("refuses without a live connection", /no live authenticated ssh session/.test(blockedText), blockedText);
check("refusal mentions nothing was submitted", /nothing was submitted/i.test(blockedText), blockedText);
check("refusal is not truncated or doubled", !/Do n[A-Z]/.test(blockedText) && (blockedText.match(/Nothing was submitted/g) ?? []).length === 1, blockedText);
check("a failing tool never prints [object Object]", !blockedText.includes("[object Object]"), blockedText);
check("only ssh -O check ran, nothing dialed", dialed.length > 0 && dialed.every((l) => l.includes("-O check")), dialed.join("\n"));

const init = await request("initialize", { protocolVersion: "2025-06-18", clientInfo: { name: "test" } });
check("initialize", init.result?.serverInfo?.name === "cluster");
check("instructions mention GiB", /GiB/.test(init.result?.instructions ?? ""));
check("instructions mention $TMPDIR", /\$TMPDIR/.test(init.result?.instructions ?? ""));

const list = await request("tools/list", {});
const names = (list.result?.tools ?? []).map((t) => t.name).sort();
check("tools listed", names.length === 17, names.join(","));
check("has cluster_check", names.includes("cluster_check"));
check("has cluster_upload", names.includes("cluster_upload"));
const submitTool = (list.result?.tools ?? []).find((t) => t.name === "cluster_submit");
check("submit tool mentions $TMPDIR", /\$TMPDIR/.test(submitTool?.description ?? ""));

check("other clients get cluster_wait", names.includes("cluster_wait") && /cluster_wait/.test(init.result?.instructions ?? ""));
const asClient = (extra, messages) => {
	const run = spawnSync(process.execPath, [join(here, "..", "server.mjs")], {
		env: { ...process.env, CLUSTER_SOCKET_DIR: socketDir, ...extra },
		input: messages.map((message, i) => `${JSON.stringify({ jsonrpc: "2.0", id: i + 1, ...message })}\n`).join(""),
		encoding: "utf8",
	});
	return run.stdout.trim().split("\n").map((line) => JSON.parse(line)).filter((message) => message.id);
};
const claudeInit = { method: "initialize", params: { clientInfo: { name: "claude-code" } } };
const waitCall = { method: "tools/call", params: { name: "cluster_wait", arguments: {} } };
const claude = asClient({}, [claudeInit, { method: "tools/list" }, waitCall]);
const agy = asClient({}, [{ method: "initialize", params: { clientInfo: { name: "antigravity-client" } } }, { method: "tools/list" }]);
check("Antigravity never reads about cluster_wait", agy.length === 2 && !/cluster_wait/.test(JSON.stringify(agy)), agy);
check("Claude Code never reads about cluster_wait", claude.length === 3 && !/cluster_wait/.test(JSON.stringify(claude.slice(0, 2))), claude);
check("Claude Code cannot call cluster_wait", /unknown tool/.test(claude[2]?.error?.message ?? ""), claude[2]);
const reloaded = asClient({ CLUSTER_MCP_RELOADED: "1", CLUSTER_MCP_CLIENT: "claude-code" }, [{ method: "tools/list" }]);
check("a reload keeps it hidden", reloaded[0]?.result?.tools?.length === 16 && !/cluster_wait/.test(JSON.stringify(reloaded)), reloaded);

const limits = await call("cluster_limits", {});
const limitsText = limits.result?.content?.[0]?.text ?? "";
check("limits read partitions", limitsText.includes("16GBSppc"));
check("picks the most recent session when both hubs are live", /Cluster hub2\.example/.test(limitsText), limitsText.split("\n")[0]);
check("reports the other live session", /also live: hub1\.example/.test(limitsText), limitsText.split("\n")[0]);
check("limits show GiB/node", /mem\/node\s+16\s+GiB/.test(limitsText), limitsText.split("\n").slice(3, 8).join("\n"));
check("limits show QOS cap", /jobs\/user 8/.test(limitsText), limitsText);
check("limits show 32G partition wall capped by QOS", /32GBMppc\s+wall 3d/.test(limitsText), limitsText);

const tooMuchMem = await call("cluster_check", { partition: "8GBSppc", cpus: 1, memGiB: 200, timeMinutes: 60 });
const tmText = tooMuchMem.result?.content?.[0]?.text ?? "";
check("check rejects memory over node cap", /does not fit 8GBSppc/.test(tmText) && /memory 200 GiB > 4 GiB per node/.test(tmText), tmText);

const tooLong = await call("cluster_check", { partition: "16GBSppc", cpus: 2, memGiB: 8, timeMinutes: 60 * 72 });
check("check rejects walltime over partition cap", /FAIL/.test(tooLong.result?.content?.[0]?.text ?? ""), tooLong.result?.content?.[0]?.text);

const qosMem = await call("cluster_check", { partition: "16GBSppc", cpus: 4, memGiB: 300, timeMinutes: 120 });
check("check rejects QOS per-job memory", /caps memory\/job at 256 GiB/.test(qosMem.result?.content?.[0]?.text ?? ""), qosMem.result?.content?.[0]?.text);

const arrayTooBig = await call("cluster_check", { partition: "16GBSppc", cpus: 1, memGiB: 4, timeMinutes: 60, arrayCount: 12 });
check("check rejects an array over the job cap", /would make 14/.test(arrayTooBig.result?.content?.[0]?.text ?? ""), arrayTooBig.result?.content?.[0]?.text);
check("check shows a per-partition table", /partition\s+wall\s+cpu\s+mem\/node\s+verdict/.test(tooLong.result?.content?.[0]?.text ?? ""), tooLong.result?.content?.[0]?.text);
check("check names an alternative that fits", /Fits instead:/.test(tooLong.result?.content?.[0]?.text ?? "") || /No partition fits/.test(tooLong.result?.content?.[0]?.text ?? ""), tooLong.result?.content?.[0]?.text);
check("check lists solutions by limit", /Solutions by limit:\n- walltime:/.test(tooLong.result?.content?.[0]?.text ?? ""), tooLong.result?.content?.[0]?.text);

const good = await call("cluster_check", { partition: "16GBSppc", cpus: 2, memGiB: 8, timeMinutes: 360, arrayCount: 2 });
const goodText = good.result?.content?.[0]?.text ?? "";
check("check passes a fitting job", /^PASS/.test(goodText), goodText);
check("check emits binary G flags", /--mem=8G/.test(goodText), goodText);
check("check emits slurm time", /--time=06:00:00/.test(goodText), goodText);

const refused = await call("cluster_submit", { script: "cluster/slurm/decoding.sh", partition: "128GBSppc", cpus: 8, memGiB: 48, timeMinutes: 360, array: "0-3" });
check("submit refuses a job that fails pre-flight", /Not submitted/.test(refused.result?.content?.[0]?.text ?? ""), refused.result?.content?.[0]?.text);

const submitted = await call("cluster_submit", { script: "cluster/slurm/decoding.sh", args: ["ridge"], partition: "16GBSppc", cpus: 1, memGiB: 12, timeMinutes: 360, array: "0-1" });
const subText = submitted.result?.content?.[0]?.text ?? "";
check("submit returns job id", /Submitted 12345/.test(subText), subText);
check("submit records structured jobId", submitted.result?.structuredContent?.jobId === "12345", JSON.stringify(submitted.result?.structuredContent));

const status = await call("cluster_status", { jobId: "1001" });
const statusText = status.result?.content?.[0]?.text ?? "";
check("status shows queue state", /PENDING/.test(statusText), statusText);
check("status shows sacct history", /OUT_OF_MEMORY/.test(statusText), statusText);
check("status hints OOM", /raise --mem/.test(statusText), statusText);
check("status computes cpu/mem efficiency", /cpu \d+%/.test(statusText) && /mem \d+%/.test(statusText), statusText);
check("status warns on slow low-CPU job", /<50% CPU efficiency/.test(statusText), statusText);

const waitFinal = await call("cluster_wait", { jobId: "1002", timeoutSeconds: 60 });
check("wait reports final state", /Job 1002: COMPLETED/.test(waitFinal.result?.content?.[0]?.text ?? ""), waitFinal.result?.content?.[0]?.text);
check("wait includes log tail", /peak RSS/.test(waitFinal.result?.content?.[0]?.text ?? ""), waitFinal.result?.content?.[0]?.text);

const stillServer = spawn(process.execPath, [join(here, "..", "server.mjs")], {
	env: {
		...process.env,
		PATH: `${join(here, "fake-ssh")}:${join(here, "fake-rsync")}:${process.env.PATH}`,
		CLUSTER_SOCKET_DIR: socketDir,
		FAKE_WAIT: "still",
	},
	stdio: ["pipe", "pipe", "pipe"],
});
const stillReply = await new Promise((resolve) => {
	let out = "";
	stillServer.stdout.on("data", (chunk) => {
		out += chunk.toString();
		if (out.includes("\n")) resolve(out.trim());
	});
	stillServer.stdin.write(
		`${JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "cluster_wait", arguments: { jobId: "1001", timeoutSeconds: 30 } } })}\n`,
	);
});
stillServer.kill();
const stillText = JSON.parse(stillReply).result?.content?.[0]?.text ?? "";
check("wait returns pending reason on timeout", /Still PENDING/.test(stillText) && /QOSMaxJobsPerUser/.test(stillText), stillText);
check("wait suggests a fix", /QOS job cap/.test(stillText), stillText);

const logs = await call("cluster_logs", { jobId: "1002", lines: 20 });
check("logs returns tail", /peak RSS/.test(logs.result?.content?.[0]?.text ?? ""), logs.result?.content?.[0]?.text);

const scratchServer = spawn(process.execPath, [join(here, "..", "server.mjs")], {
	env: {
		...process.env,
		PATH: `${join(here, "fake-ssh")}:${join(here, "fake-rsync")}:${process.env.PATH}`,
		CLUSTER_SOCKET_DIR: socketDir,
		FAKE_SCRATCH_WARN: "1",
	},
	stdio: ["pipe", "pipe", "pipe"],
});
let scratchBuf = "";
const scratchReplies = new Map();
scratchServer.stdout.on("data", (chunk) => {
	scratchBuf += chunk.toString();
	let idx;
	while ((idx = scratchBuf.indexOf("\n")) >= 0) {
		const line = scratchBuf.slice(0, idx).trim();
		scratchBuf = scratchBuf.slice(idx + 1);
		if (!line) continue;
		const msg = JSON.parse(line);
		const res = scratchReplies.get(msg.id);
		if (res) {
			scratchReplies.delete(msg.id);
			res(msg);
		}
	}
});
const scratchReply = await new Promise((resolve) => {
	scratchReplies.set(1, resolve);
	scratchServer.stdin.write(
		`${JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "cluster_submit", arguments: { script: "cluster/slurm/no_tmp.sh", partition: "16GBSppc", cpus: 1, memGiB: 12, timeMinutes: 60 } } })}\n`,
	);
});
scratchServer.kill();
const scratchText = scratchReply.result?.content?.[0]?.text ?? "";
check("submit still returns job id with scratch warning", /Submitted 12345/.test(scratchText), scratchText);
check("submit warns when script skips $TMPDIR", /does not reference \$TMPDIR/.test(scratchText), scratchText);

async function runOneCall(envExtra, methodParams) {
	const child = spawn(process.execPath, [join(here, "..", "server.mjs")], {
		env: {
			...process.env,
			PATH: `${join(here, "fake-ssh")}:${join(here, "fake-rsync")}:${process.env.PATH}`,
			CLUSTER_SOCKET_DIR: socketDir,
			...envExtra,
		},
		stdio: ["pipe", "pipe", "pipe"],
	});
	let out = "";
	const msg = await new Promise((resolve) => {
		child.stdout.on("data", (chunk) => {
			out += chunk.toString();
			if (out.includes("\n")) resolve(JSON.parse(out.split("\n")[0]));
		});
		child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: methodParams })}\n`);
	});
	child.kill();
	return msg.result?.content?.[0]?.text ?? "";
}

// --- cluster_upload: rsync rides the same ControlMaster socket.
const uploadDir = mkdtempSync(join(tmpdir(), "cluster-mcp-upload-"));
const uploadSrc = join(uploadDir, "data.bin");
writeFileSync(uploadSrc, "payload");
const uploadLog = join(uploadDir, "rsync.log");
const uploadText = await runOneCall(
	{ FAKE_RSYNC_LOG: uploadLog },
	{ name: "cluster_upload", arguments: { source: uploadSrc, dest: "/work/pilot/" } },
);
check("upload reports success and stats", /Uploaded .*data\.bin -> hub2\.example:\/work\/pilot\//.test(uploadText) && /Number of files/.test(uploadText), uploadText);
const uploadArgs = readFileSyncSafe(uploadLog).trim();
const expectedSocket = join(socketDir, "tester@hub2.example:22");
check("upload uses rsync over the live ControlMaster socket", uploadArgs.includes(`ControlPath='${expectedSocket}'`) && uploadArgs.includes("--partial") && uploadArgs.includes("--protect-args") && uploadArgs.endsWith(`hub2.example:/work/pilot/`), uploadArgs);

const dryLog = join(uploadDir, "dry.log");
const dryText = await runOneCall(
	{ FAKE_RSYNC_LOG: dryLog },
	{ name: "cluster_upload", arguments: { source: uploadSrc, dest: "/work/pilot/", dryRun: true } },
);
check("upload dryRun passes -n and says dry run", /Dry run: would upload/.test(dryText) && /(^| )-n( |$)/.test(readFileSyncSafe(dryLog)), dryText);

const downLog = join(uploadDir, "down.log");
const downText = await runOneCall(
	{ FAKE_RSYNC_LOG: downLog },
	{ name: "cluster_download", arguments: { source: "/work/a b/", dest: `${uploadDir}/new`, exclude: ["*.partial*"], ignoreExisting: true } },
);
const downArgs = readFileSyncSafe(downLog).trim();
check("download goes from the cluster to this machine", /^Downloaded .*\/work\/a b\/ -> /.test(downText) && downArgs.endsWith(`-- hub2.example:/work/a b/ ${uploadDir}/new`) && downArgs.includes("--ignore-existing --exclude=*.partial*"), downArgs);
const openLog = join(uploadDir, "open.log");
const openText = await runOneCall(
	{ FAKE_RSYNC_LOG: openLog, PATH: `${join(here, "fake-ssh")}:${join(here, "fake-openrsync")}:${join(here, "fake-rsync")}:${process.env.PATH}` },
	{ name: "cluster_download", arguments: { source: "/work/a", dest: `${uploadDir}/open` } },
);
check("download skips macOS openrsync", /^Downloaded /.test(openText) && readFileSyncSafe(openLog).includes("--protect-args"), openText);
const downNowhere = await runOneCall({}, { name: "cluster_download", arguments: { source: "/work/a", dest: `${uploadDir}/no/such/x` } });
check("download needs an existing folder", /does not exist here/.test(downNowhere), downNowhere);
const downRelative = await runOneCall({}, { name: "cluster_download", arguments: { source: "/work/a", dest: "x" } });
check("download needs an absolute path", /absolute local path/.test(downRelative), downRelative);
const runText = await runOneCall({}, { name: "cluster_run", arguments: { command: "echo \"it's 2\"; pwd", workdir: "/" } });
check("run gives the output of a quoted command", runText === "it's 2\n/", runText);
const runFail = await runOneCall({}, { name: "cluster_run", arguments: { command: "echo no; test 1 -gt 2" } });
check("run reports the exit status", runFail === "no\nexit 1", runFail);
for (const command of ["sbatch job.sh", "cd x && /usr/bin/sbatch job.sh", "srun -c 4 x", "salloc", "scontrol update job 1 NumCPUs=2", "nohup python x.py &"]) {
	const refusedRun = await runOneCall({}, { name: "cluster_run", arguments: { command } });
	check(`run refuses ${command}`, /^Not run/.test(refusedRun), refusedRun);
}

const slowText = await runOneCall({ FAKE_RSYNC_SLOW: "1" }, { name: "cluster_download", arguments: { source: "/work/a", dest: `${uploadDir}/slow`, timeoutSeconds: 10 } });
check("a copy that needs more time is no error and says how to go on", /^NOT FINISHED, but no error: 2 files copied/.test(slowText), slowText);
const loginText = await runOneCall({}, { name: "cluster_upload", arguments: { source: uploadSrc, dest: "~/.ssh/authorized_keys" } });
check("upload refuses login files", /login setup/.test(loginText), loginText);

const noRsyncLog = join(uploadDir, "none.log");
const missingSrcText = await runOneCall(
	{ FAKE_RSYNC_LOG: noRsyncLog },
	{ name: "cluster_upload", arguments: { source: join(uploadDir, "missing"), dest: "/work/" } },
);
check("upload rejects a missing local source before rsync", /local source not found/.test(missingSrcText) && !existsSyncOrEmpty(noRsyncLog), missingSrcText);

const macDestText = await runOneCall(
	{ FAKE_RSYNC_LOG: noRsyncLog },
	{ name: "cluster_upload", arguments: { source: uploadSrc, dest: "/Volumes/SSD/data/" } },
);
check("upload rejects a macOS dest path", /is a macOS path/.test(macDestText) && !existsSyncOrEmpty(noRsyncLog), macDestText);

const failLog = join(uploadDir, "fail.log");
const failText = await runOneCall(
	{ FAKE_RSYNC_LOG: failLog, FAKE_RSYNC_FAIL: "1" },
	{ name: "cluster_upload", arguments: { source: uploadSrc, dest: "/work/" } },
);
check("upload reports an rsync failure", /rsync failed \(exit 23\)/.test(failText), failText);

const blockedUploadLog = join(uploadDir, "blocked.log");
const blockedUploadText = await runOneCall(
	{ FAKE_NO_CONN: "1", FAKE_RSYNC_LOG: blockedUploadLog },
	{ name: "cluster_upload", arguments: { source: uploadSrc, dest: "/work/" } },
);
check("upload refuses without a live connection and does not run rsync", /no live authenticated ssh session/.test(blockedUploadText) && !existsSyncOrEmpty(blockedUploadLog), blockedUploadText);

const blockedOutDir = await runOneCall(
	{ FAKE_PREFLIGHT_ERR: "--output directory missing: /missing/logs" },
	{ name: "cluster_submit", arguments: { script: "cluster/slurm/bad_out.sh" } },
);
check("submit blocks on missing --output directory", /Not submitted/.test(blockedOutDir) && /--output directory missing/.test(blockedOutDir), blockedOutDir);

const sbatchWarnText = await runOneCall(
	{ FAKE_SBATCH_BAD: "1" },
	{ name: "cluster_submit", arguments: { script: "cluster/slurm/serial_bad.sh" } },
);
check("submit reads #SBATCH headers and warns on --error", /separate --error/.test(sbatchWarnText), sbatchWarnText);
check("submit warns on missing OMP_NUM_THREADS", /OMP_NUM_THREADS/.test(sbatchWarnText), sbatchWarnText);
check("submit warns on >30m job without --array", />30m without --array/.test(sbatchWarnText), sbatchWarnText);

// --- argument pre-flight: the five failure modes that reached sbatch before.
const repo = mkdtempSync(join(tmpdir(), "cluster-mcp-repo-"));
mkdirSync(join(repo, "cluster", "slurm"), { recursive: true });
mkdirSync(join(repo, "tg_empty"));
mkdirSync(join(repo, "tg_full"));
writeFileSync(join(repo, "tg_full", "sub-01_desc-paper-tg.npz"), "");
mkdirSync(join(repo, "input_root"));
const bodies = {
	decode: "#!/usr/bin/env bash\n#SBATCH --array=0-29\nestimator=${1:?Give the estimator}\nshift || true\n: \"${SLURM_ARRAY_TASK_ID:?array}\"\n\"${python_bin}\" -m analysis decoding --estimator \"${estimator}\" \"$@\"\n",
	groupTg: "#!/usr/bin/env bash\noutput_dir=${1:?Give the TG folder}\n\"${python_bin}\" -m analysis decoding --group-tg-dir \"${output_dir}\" --figures\n",
	runPython: "#!/usr/bin/env bash\n: \"${1:?Give the Python script}\"\ncd \"${project_dir}\"\n\"${python_bin}\" \"$@\"\n",
};
for (const [name, text] of Object.entries(bodies)) writeFileSync(join(repo, `${name}.sh`), text);
const resources = { partition: "16GBSppc", cpus: 1, memGiB: 12, timeMinutes: 60, workdir: repo };
const submitWith = (body, args) =>
	runOneCall({ FAKE_SCRIPT_BODY: join(repo, `${body}.sh`), FAKE_WORKDIR: repo }, { name: "cluster_submit", arguments: { ...resources, ...args } });

const submitLog = join(mkdtempSync(join(tmpdir(), "cluster-mcp-sshlog-")), "ssh.log");
const tgOkText = await runOneCall(
	{ FAKE_SCRIPT_BODY: join(repo, "decode.sh"), FAKE_WORKDIR: repo, FAKE_SSH_LOG: submitLog },
	{ name: "cluster_submit", arguments: { ...resources, script: "cluster/slurm/decoding.sh", args: ["ridge", "--tg", "-0.2", "3.5", "--labels", "target"], array: "0" } },
);
check("valid submission passes the argument pre-flight and is submitted", /Submitted 12345/.test(tgOkText) && /Argument pre-flight passed/.test(tgOkText), tgOkText);
const remoteCalls = readFileSyncSafe(submitLog).split("\n").filter((l) => l.startsWith("-o ControlMaster=no -o BatchMode=yes"));
check("a submission makes one inspection call, one limits read and sbatch", remoteCalls.length === 3, remoteCalls.join("\n"));

const tgMissing = await submitWith("groupTg", { script: "cluster/slurm/decoding_group_tg.sh", args: ["tg_missing"] });
check("3: group TG folder that does not exist is refused", /Not submitted/.test(tgMissing) && /positional \$1 \(→ --group-tg-dir\) tg_missing does not exist/.test(tgMissing), tgMissing);
const tgEmpty = await submitWith("groupTg", { script: "cluster/slurm/decoding_group_tg.sh", args: ["tg_empty"] });
check("3: group TG folder without participant files is refused", /Not submitted/.test(tgEmpty) && /tg_empty has no participant files \(sub-\*\)/.test(tgEmpty), tgEmpty);
const tgFull = await submitWith("groupTg", { script: "cluster/slurm/decoding_group_tg.sh", args: ["tg_full"] });
check("3: group TG folder with participant files is submitted", /Submitted 12345/.test(tgFull), tgFull);
const groupFlag = await submitWith("groupTg", { script: "cluster/slurm/decoding_group_tg.sh", args: ["tg_full", "--group-dir", `${repo}/tg_empty`] });
check("3: explicit --group-dir is checked for participant files", /--group-dir .*tg_empty has no participant files/.test(groupFlag), groupFlag);

const fitRoot = join(repo, "nested-stats");
mkdirSync(join(fitRoot, "cue", "alpha", "sub-01"), { recursive: true });
const fitHome = mkdtempSync(join(tmpdir(), "cluster-mcp-home-"));
mkdirSync(join(fitHome, ".config"));
writeFileSync(join(fitHome, ".config", "cluster-mcp.json"), JSON.stringify({ nestedGroupScripts: ["nested_stats"] }));
const submitFit = (home, ...script) =>
	runOneCall(
		{ FAKE_SCRIPT_BODY: join(repo, "runPython.sh"), FAKE_WORKDIR: repo, HOME: home },
		{ name: "cluster_submit", arguments: { ...resources, script: "cluster/slurm/run_python_script.sh", args: [...script, "--group", "--output-dir", fitRoot] } },
	);
const fitReady = await submitFit(fitHome, "python/analysis/nested_stats.py");
const fitModule = await submitFit(fitHome, "-m", "analysis.nested_stats");
check("nested group given as a module is submitted", /Submitted 12345/.test(fitModule), fitModule);
const fitUnlisted = await submitFit(mkdtempSync(join(tmpdir(), "cluster-mcp-home-")), "python/analysis/nested_stats.py");
check("nested group that the config does not list is blocked", /Not submitted/.test(fitUnlisted) && /no participant files/.test(fitUnlisted), fitUnlisted);
check("nested group with nested inputs is submitted", /Submitted 12345/.test(fitReady), fitReady);
const fitNoRoot = await submitWith("runPython", {
	script: "cluster/slurm/run_python_script.sh",
	args: ["python/analysis/nested_stats.py", "--group", "--output-dir", join(repo, "no-fit"), "--feature", "cue", "--signal-mode", "alpha"],
});
check("nested group with a missing output folder is blocked", /Not submitted/.test(fitNoRoot) && /no-fit does not exist/.test(fitNoRoot), fitNoRoot);

const arrayText = await submitWith("runPython", { script: "cluster/slurm/run_python_script.sh", args: ["-m", "analysis", "stage-a"], array: "0-29" });
check("4: array against a script without SLURM_ARRAY_TASK_ID is refused", /Not submitted/.test(arrayText) && /never references SLURM_ARRAY_TASK_ID/.test(arrayText), arrayText);
const varText = await submitWith("runPython", { script: "cluster/slurm/run_python_script.sh", args: ["-m", "analysis", "stage-a", "--subject-index", "$SLURM_ARRAY_TASK_ID"] });
check("4: an unexpanded shell variable in the arguments is refused", /Not submitted/.test(varText) && /contains a shell variable/.test(varText), varText);

const macText = await submitWith("runPython", { script: "cluster/slurm/run_python_script.sh", args: ["-m", "analysis.model", "--input-root", "/Volumes/SSD/data/bids/demo/derivatives/preprocessed"] });
check("5: a macOS path argument is refused", /Not submitted/.test(macText) && /is a macOS path/.test(macText), macText);
const missingInput = await submitWith("decode", { script: "cluster/slurm/decoding.sh", args: ["ridge", "--input-root", `${repo}/no_such_root`], array: "0" });
check("an absolute --input-root that does not exist is refused", /--input-root .*no_such_root does not exist on the cluster/.test(missingInput), missingInput);
const relInput = await submitWith("runPython", { script: "cluster/slurm/run_python_script.sh", args: ["x.py", "--input-root", "rel/root"] });
check("relative paths are not checked when the job changes directory", /Submitted 12345/.test(relInput) && /relative path not checked/.test(relInput), relInput);

mkdirSync(join(repo, "src", "preprocess"), { recursive: true });
const nomodBody = "#!/usr/bin/env bash\npython -m preprocess -d demo -s sub-01\n";
writeFileSync(join(repo, "nomod.sh"), nomodBody);
writeFileSync(join(repo, "cluster", "slurm", "preprocess.sh"), nomodBody);
const nomod = await submitWith("nomod", { script: "cluster/slurm/preprocess.sh" });
check("6: python -m <pkg> without PYTHONPATH is refused", /Not submitted/.test(nomod) && /python -m preprocess.*never sets PYTHONPATH/.test(nomod), nomod);
const modOkBody = "#!/usr/bin/env bash\nexport PYTHONPATH=\"$(pwd)/src\"\npython -m preprocess -d demo -s sub-01\n";
writeFileSync(join(repo, "mod_ok.sh"), modOkBody);
writeFileSync(join(repo, "cluster", "slurm", "preprocess.sh"), modOkBody);
const modOk = await submitWith("mod_ok", { script: "cluster/slurm/preprocess.sh" });
check("6: python -m <pkg> with PYTHONPATH is submitted", /Submitted 12345/.test(modOk), modOk);

const skipped = await submitWith("runPython", { script: "cluster/slurm/run_python_script.sh", args: ["--input-root", "/Volumes/SSD/x"], array: "0-29", skipCheck: true });
check("legacy skipCheck cannot bypass argument pre-flight", /Not submitted/.test(skipped) && /is a macOS path/.test(skipped), skipped);

const depLog = join(repo, "dep-ssh.log");
const dep = await runOneCall({ FAKE_SCRIPT_BODY: join(repo, "runPython.sh"), FAKE_WORKDIR: repo, FAKE_SSH_LOG: depLog }, { name: "cluster_submit", arguments: { ...resources, script: "cluster/slurm/run_python_script.sh", args: [], dependency: "afterok:198625" } });
check("7: dependency afterok is passed to sbatch", /Submitted 12345/.test(dep) && /--dependency=afterok:198625/.test(readFileSyncSafe(depLog)), dep);
const envLog = join(repo, "env-ssh.log");
const withEnv = await runOneCall({ FAKE_SCRIPT_BODY: join(repo, "runPython.sh"), FAKE_WORKDIR: repo, FAKE_SSH_LOG: envLog }, { name: "cluster_submit", arguments: { ...resources, script: "cluster/slurm/run_python_script.sh", args: [], env: { GIT_COMMIT: "a'b" } } });
check("8: variables reach the job, quoted", /Submitted 12345/.test(withEnv) && readFileSyncSafe(envLog).includes("export GIT_COMMIT='a'\\''b' && "), withEnv);
const badEnv = await submitWith("runPython", { script: "cluster/slurm/run_python_script.sh", args: [], env: { SBATCH_PARTITION: "x" } });
check("8: variables cannot change what the job asks for", /env cannot set/.test(badEnv), badEnv);
const badDep = await submitWith("runPython", { script: "cluster/slurm/run_python_script.sh", args: [], dependency: "afterok:1;rm -rf /" });
check("7: invalid dependency is refused", /invalid dependency/.test(badDep), badDep);

server.kill();
console.log(failures.length ? `\n${failures.length} failure(s)` : "\nall checks passed");
process.exit(failures.length ? 1 : 0);
