#!/usr/bin/env node
/** cluster_sync and read-only git, with real repositories and a fake ssh. */
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const tmp = realpathSync(mkdtempSync(join(tmpdir(), "cluster-git-")));
mkdirSync(join(tmp, "sockets"));
writeFileSync(join(tmp, "sockets", "tester@hub.example:22"), "");
Object.assign(process.env, {
	PATH: `${join(here, "fake-ssh")}:${process.env.PATH}`, CLUSTER_SOCKET_DIR: join(tmp, "sockets"),
	GIT_CONFIG_GLOBAL: "/dev/null", GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.org", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.org",
});
const { clusterSync } = await import("../lib/git.mjs");
const { HANDLERS } = await import("../lib/handlers.mjs");

const mac = join(tmp, "mac");
const hub = join(tmp, "hub's copy");
const git = (dir, ...args) => execFileSync("git", ["-C", dir, ...args], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
const put = (dir, name, text) => writeFileSync(join(dir, name), text);
const commit = (dir, name, text) => {
	put(dir, name, text);
	git(dir, "add", "-A");
	git(dir, "commit", "-qm", name);
	return git(dir, "rev-parse", "HEAD");
};
let failed = 0;
const check = (name, ok, detail) => {
	console.log(`${ok ? "ok  " : "FAIL"} ${name}${ok ? "" : `\n     ${detail}`}`);
	if (!ok) failed++;
};
const sync = (extra = {}) => clusterSync({ source: mac, dest: hub, ...extra });

for (const dir of [mac, hub]) {
	mkdirSync(dir);
	git(dir, "init", "-qb", "main");
}
const first = commit(mac, "a.py", "one\n");
put(hub, "a.py", "older\n");
let r = await sync();
check("a repository without commits is explained", r.isError && /no commit yet/.test(r.text), r.text);
git(mac, "push", "-q", hub, "main:refs/remotes/origin/main");
git(hub, "reset", "-q", "origin/main");
check("the advised first step keeps the files", readFileSync(join(hub, "a.py"), "utf8") === "older\n" && git(hub, "rev-parse", "HEAD") === first, "");
const second = commit(mac, "b.py", "two\n");
r = await sync();
check("changed files on the cluster stop it", r.isError && /M a\.py/.test(r.text) && !existsSync(join(hub, "b.py")), r.text);
put(hub, "a.py", "one\n");
put(hub, "result.txt", "keep\n");
put(mac, "draft.py", "x\n");
r = await sync({ dryRun: true });
check("dry run changes nothing", /would move main/.test(r.text) && git(hub, "rev-parse", "HEAD") === first, r.text);
process.env.FAKE_JOB_DIR = join(hub, "."); r = await sync();
check("unfinished jobs in the folder stop it", r.isError && /77_\[1-3\] PENDING decode/.test(r.text) && git(hub, "rev-parse", "HEAD") === first, r.text);
process.env.FAKE_JOB_DIR = `${hub} other`; put(hub, ".git/hooks/post-receive", `#!/bin/sh\ntouch '${tmp}/hook-ran'\n`); execFileSync("chmod", ["+x", join(hub, ".git/hooks/post-receive")]);
r = await sync();
check("syncs, updates files, ignores jobs elsewhere", !r.isError && git(hub, "rev-parse", "HEAD") === second && readFileSync(join(hub, "b.py"), "utf8") === "two\n" && git(hub, "status", "--porcelain", "-uno") === "", r.text);
check("keeps untracked results and says what is not committed", existsSync(join(hub, "result.txt")) && /1 uncommitted file on/.test(r.text) && !existsSync(join(hub, "draft.py")), r.text);
check("starts no hook of the repository", !existsSync(join(tmp, "hook-ran")), "");
r = await sync();
check("says when nothing is new", /Already the same/.test(r.text), r.text);
put(hub, "c.py", "mine\n");
commit(mac, "c.py", "three\n");
r = await sync();
check("an untracked file in the way is not overwritten", r.isError && readFileSync(join(hub, "c.py"), "utf8") === "mine\n" && git(hub, "rev-parse", "HEAD") === second, r.text);
git(hub, "add", "c.py");
git(hub, "commit", "-qm", "on the cluster");
r = await sync();
check("differing history stops it", r.isError && /not part of the local main/.test(r.text), r.text);
git(hub, "checkout", "-qb", "other");
r = await sync();
check("another branch stops it", r.isError && /on branch other/.test(r.text), r.text);

const run = (command) => HANDLERS.cluster_run({ command, workdir: hub });
writeFileSync(join(tmp, "evil"), `#!/bin/sh\ntouch '${tmp}/program-ran'\n`, { mode: 0o755 });
git(hub, "config", "diff.external", join(tmp, "evil"));
git(hub, "config", "core.fsmonitor", join(tmp, "evil"));
git(hub, "config", "diff.x.textconv", join(tmp, "evil"));
put(hub, ".gitattributes", "*.py diff=x\n");
put(hub, "a.py", "changed\n");
r = await run("git status --short && git diff && git log -p -1 | head -5");
check("git reads work", !r.isError && /M a\.py/.test(r.text) && /\+changed/.test(r.text), r.text);
check("they start no program from the settings", !existsSync(join(tmp, "program-ran")), "");
for (const [source, dest] of [[mac, join(hub, ".git/x")], [join(mac, ".git"), "/work/"], [join(mac, ".git/config"), "~/.gitconfig"]]) {
	r = await HANDLERS.cluster_upload({ source, dest });
	check(`upload refuses ${dest}`, r.isError && /\.git folder|login setup/.test(r.text), r.text);
}
process.exit(failed ? 1 : 0);
