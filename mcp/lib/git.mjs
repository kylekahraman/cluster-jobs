/**
 * Git on the cluster: read-only commands for cluster_run, and cluster_sync.
 *
 * cluster_sync pushes from this machine over the open connection, so the cluster
 * needs no GitHub login. Git itself refuses the push if it is no fast-forward, if
 * tracked files on the cluster were changed, or if an untracked file is in the way.
 */
import { spawn } from "node:child_process";
import { homedir } from "node:os";
import { ensureConnection, shellQuote, ssh, unreachable } from "./cluster.mjs";

/**
 * Put before every cluster_run command. The settings of a repository can name programs
 * that `git diff` or `git status` start; these options switch them off.
 */
export const GIT_PRELUDE = [
	"export GIT_OPTIONAL_LOCKS=0 GIT_NO_LAZY_FETCH=1 GIT_TERMINAL_PROMPT=0",
	'git() { local sub=$1; shift; case $sub in diff|log|show) set -- --no-ext-diff --no-textconv "$@";; esac; ' +
		'command git --no-pager -c core.fsmonitor=false -c core.hooksPath=/dev/null -c gpg.program=false -c gpg.ssh.program=false -c gpg.x509.program=false -c safe.bareRepository=explicit "$sub" "$@"; }',
	"",
].join("\n");

const READS = new Set(["status", "log", "diff", "show", "rev-parse", "ls-files"]);

/** The word that makes a git command more than a look, or undefined. */
export function badGit(words) {
	if (!READS.has(words[0])) return words[0] ?? "without a command";
	// Git accepts shortened options: --outp is --output, which writes a file.
	return words.slice(1).find((w) => /^--(o$|o=|ou|ext|textc)/.test(w));
}

function git(cwd, args, { env = {}, timeoutMs = 20_000 } = {}) {
	return new Promise((finish) => {
		const child = spawn("git", ["-C", cwd, ...args], { stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, GIT_TERMINAL_PROMPT: "0", ...env } });
		let out = "";
		let err = "";
		let timedOut = false;
		const timer = setTimeout(() => {
			timedOut = true;
			child.kill("SIGTERM");
		}, timeoutMs);
		child.stdout.on("data", (b) => (out += b));
		child.stderr.on("data", (b) => (err += b));
		child.on("error", (e) => {
			clearTimeout(timer);
			finish({ code: 255, out, err: e.message, timedOut });
		});
		child.on("close", (code) => {
			clearTimeout(timer);
			finish({ code: code ?? 255, out: out.trim(), err: err.trim(), timedOut });
		});
	});
}

const no = (text) => ({ text, isError: true });
const count = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;

/** Branch, commit, changed files and unfinished jobs of the cluster copy. */
function lookScript(dest) {
	const path = dest.startsWith("~/") ? `"$HOME"/${shellQuote(dest.slice(2))}` : shellQuote(dest);
	return [
		": CLUSTER_SYNC_LOOK",
		`cd ${path} || exit 1`,
		"here=$(pwd -P)",
		"top=$(git rev-parse --show-toplevel) || exit 1",
		'[ "$top" = "$here" ] || { echo "the repository starts at $top, pass that folder" >&2; exit 1; }',
		'echo "BRANCH $(git symbolic-ref --short -q HEAD)"',
		'echo "HEAD $(git rev-parse -q --verify HEAD)"',
		"git status --porcelain --untracked-files=no | head -50 | sed 's/^/CHANGED /'",
		// If the queue cannot be read, waiting jobs must not go unnoticed.
		"jobs=$(squeue -h -u \"$(whoami)\" -o '%i|%T|%j|%Z') || { echo 'squeue failed' >&2; exit 1; }",
		'printf \'%s\\n\' "$jobs" | while IFS="|" read -r id state name dir; do [ -n "$dir" ] || continue; real=$(cd "$dir" 2>/dev/null && pwd -P || echo "$dir"); case "$real/" in "$here"/*) echo "JOB $id $state $name";; esac; done',
	].join("\n");
}

export async function clusterSync(args) {
	const source = String(args.source ?? "").trim().replace(/^~(?=\/)/, homedir());
	const dest = String(args.dest ?? "").trim().replace(/(.)\/+$/, "$1");
	if (!source.startsWith("/")) return no("source must be an absolute path to the repository on this machine.");
	if (!/^(\/|~\/)[^\0\r\n]+$/.test(dest) || /^\/(Volumes|Users)\//.test(dest)) return no("dest must be the absolute path of the repository on the cluster.");

	const top = await git(source, ["rev-parse", "--show-toplevel"]);
	if (top.code) return no(`${source} is no Git repository: ${top.err}`);
	const root = top.out;
	const branch = (await git(root, ["symbolic-ref", "--short", "-q", "HEAD"])).out;
	if (!branch) return no("The local repository is on no branch. Check one out first.");
	const commit = (await git(root, ["rev-parse", "-q", "--verify", "HEAD"])).out;
	if (!commit) return no("The local repository has no commit yet.");
	const uncommitted = (await git(root, ["status", "--porcelain"])).out.split("\n").filter(Boolean).length;

	const gate = await ensureConnection();
	if (gate.error) return no(gate.error);
	const conn = gate.connection;
	const look = await ssh(lookScript(dest), 60_000);
	const failure = unreachable(look);
	if (failure) return no(failure);
	if (look.code) return no(`Not synced: ${look.err.trim() || `exit ${look.code}`}`);
	const lines = look.out.split("\n");
	const values = (key) => lines.filter((l) => l.startsWith(`${key} `)).map((l) => l.slice(key.length + 1).trimEnd());
	const [there] = values("BRANCH");
	const [before] = values("HEAD");
	if (!before)
		return no(
			`Not synced: the repository on the cluster has no commit yet. The user has to connect its files with the history once. In their own terminal, on this machine: git push <cluster>:${dest} ${branch}:refs/remotes/origin/${branch}. Then on the cluster, in ${dest}: git reset origin/${branch} (changes no file), and git status shows what differs.`,
		);
	if (there !== branch) return no(`Not synced: the cluster is on branch ${there || "(none)"}, this machine on ${branch}. Ask the user which one is right.`);
	const changed = values("CHANGED");
	if (changed.length)
		return no(`Not synced: files on the cluster differ from its last commit, and a sync could lose those changes. Ask the user what to do with them.\n${changed.slice(0, 20).join("\n")}${changed.length > 20 ? "\n..." : ""}`);

	const note = uncommitted ? `\nNot included: ${count(uncommitted, "uncommitted file")} on this machine. Only commits are synced.` : "";
	if (before === commit) return { text: `Already the same: ${branch} at ${commit.slice(0, 8)}.${note}` };
	if ((await git(root, ["merge-base", "--is-ancestor", before, commit])).code)
		return no(`Not synced: the cluster is at ${before.slice(0, 8)}, which is not part of the local ${branch}. Someone committed there or history was rewritten. Ask the user.`);

	const summary = `${(await git(root, ["rev-list", "--count", `${before}..${commit}`])).out} commit(s), ${(await git(root, ["diff", "--no-ext-diff", "--shortstat", before, commit])).out || "no file changes"}`;
	const jobs = values("JOB");
	if (jobs.length && args.duringJobs !== true)
		return no(
			`Not synced: ${count(jobs.length, "unfinished job entry").replace("entrys", "entries")} in this folder would change to the new code midway.\n${jobs.slice(0, 10).join("\n")}${jobs.length > 10 ? "\n..." : ""}\nWait for them, or call again with duringJobs=true if the user agrees. To sync: ${summary}.`,
		);
	if (args.dryRun === true) return { text: `Dry run: would move ${branch} on the cluster from ${before.slice(0, 8)} to ${commit.slice(0, 8)}: ${summary}.${note}` };

	const push = await git(
		root,
		[
			"push", "--porcelain", "--no-verify", "--no-follow-tags", "--recurse-submodules=no",
			"--receive-pack=git -c receive.denyCurrentBranch=updateInstead -c receive.denyNonFastForwards=true -c core.hooksPath=/dev/null receive-pack",
			// The checked commit, not the branch: it may move while this runs.
			`${conn.user}@${conn.hostName}:${dest}`, `${commit}:refs/heads/${branch}`,
		],
		{
			env: { GIT_SSH_COMMAND: `ssh -o ControlMaster=no -o BatchMode=yes -o ConnectTimeout=5 -o LogLevel=ERROR -o ControlPath=${shellQuote(conn.path)} -p ${conn.port}`, GIT_SSH_VARIANT: "ssh" },
			timeoutMs: 120_000,
		},
	);
	if (push.code) return no(`Not synced${push.timedOut ? " within 120 s; call again to check the state" : ""}: ${`${push.err}\n${push.out}`.trim().slice(0, 1500)}`);
	return { text: `Synced ${branch} on ${conn.label}:${dest} from ${before.slice(0, 8)} to ${commit.slice(0, 8)}: ${summary}.${note}` };
}
