# cluster-mcp

Slurm tools for coding agents, over stdio MCP. One server, same tools in Claude Code, Codex, OpenCode, Antigravity and pi. It runs on your own machine and calls the `slurm` program of this repository on the cluster.

The point is that an agent stops guessing. It asks the cluster what the limits are, pre-flights a job against them, and only then submits. Waiting happens in one bounded call that returns the *reason* a job is pending, not a boolean.

## Starting a session

One command, one MFA prompt, then twelve hours of silent agent access:

```sh
cluster-up            # default host from config, else cobic2
cluster-up cobic1     # the other hub
cluster-up --status   # up/down per hub, no network
cluster-up --down     # close it
```

The stock ssh config sets `ControlPersist 10m`, so a socket you create by hand
dies ten minutes after you stop typing and every agent call afterwards fails.
`cluster-up` creates the master with `-o ControlPersist=12h`; no ssh config was
changed. It refuses to dial when TCP 22 is unreachable, so a missing VPN costs
zero auth attempts.

Connection policy: reuse, or refuse

This server never opens an SSH connection of its own.

- It finds live ControlMaster sockets by reading the ControlPath directory (`~/.ssh/sockets` by default), without knowing any alias. `ssh -O check` on a socket only inspects the local file; it never contacts the cluster.
- The command then runs with `-o ControlPath=<that socket>`, so it rides the master you already authenticated — no new login, no new sshd session, and it works whether you are connected to hub1 or hub2.
- If no live socket exists, the call refuses, writes one line to `~/.local/state/cluster-mcp.log`, and does nothing.

That matches how the connection actually exists on this machine: one `ssh <host>` in a tmux pane, with `ControlMaster auto` + `ControlPersist 10m` producing a socket that outlives the shell. `CLUSTER_HOST`/`CLUSTER_SOCKET_DIR` only narrow the search; neither is required.

This is the same rule as `~/.local/share/mutagen-ssh-guard/ssh`, which exists precisely because background retries and connection churn get accounts banned by fail2ban. Set `CLUSTER_ALLOW_NEW_CONNECTION=1` only if you deliberately want a cold call.

## Configuration

No cluster name is baked in, and every socket in the ControlPath directory is checked — both login hubs, whichever you happen to be on.

Order of preference:

1. `CLUSTER_HOST`, if set.
2. `hosts` (a list) or `host` in `~/.config/cluster-mcp.json`.
3. Otherwise the **most recently created live socket** — which is the hub you opened last, since `ControlPersist` keeps the previous one alive for 10 minutes.

```json
{ "hosts": ["cobic2", "cobic1"] }
```

`nestedGroupScripts` in the same file lists scripts, without folder and ending, whose `--group` inputs sit in subfolders. For these the argument pre-flight checks only that the folder exists.

`cluster_limits` reports which session it used and names any other live session. Optional: `CLUSTER_DEFAULT_PARTITION`, `CLUSTER_SOCKET_DIR`, `CLUSTER_SSH_TIMEOUT_MS` (default 20000). Without a default partition the server uses the partition Slurm marks `Default=YES`.

## Tools

| Tool | Purpose |
|---|---|
| `cluster_limits` | Partitions (walltime, CPUs/node, GiB/node, node states), QOS caps (jobs/user, submit/user, CPUs, memory, cpu-minutes), your association. Cached for a minute, together with your queue. |
| `cluster_check` | Asks `slurm check` on the cluster, which compares the job with every limit of partition, QOS and account. Names the limits it breaks and partitions that take it. Without that tool, an older check covers walltime, CPUs, memory and QOS caps. |
| `cluster_submit` | Runs the same pre-flight first and **refuses to submit if it fails**, then the argument pre-flight below. Otherwise `sbatch --parsable`, records the job locally. `env` sets variables for the job, such as the local Git commit. Supports `dependency` (e.g. `afterok:<jobId>`) so a downstream stage such as LCMV weights can be chained to an upstream sensor-bands job in the same turn. |
| `cluster_status` | Queue row (state, pending reason, elapsed) plus `sacct` history with exit code, walltime, peak RSS. Hints for OOM, timeouts, preemption. |
| `cluster_logs` | Tail or grep a job log, capped, so a 20k-line file never lands in the context. |
| `cluster_wait` | Not offered to Claude Code and Antigravity, which wait with `notify.mjs` (below). For clients that are not woken by a background command. One SSH with the polling loop running *on the cluster*, bounded by `timeoutSeconds`. On timeout it returns the PENDING reason and what to change. The wait is capped at 160 s by default because clients kill an MCP call at their own per-server timeout (T3 Code: 180 s). If a client allows longer calls, raise the cap with `CLUSTER_WAIT_MAX_SECONDS` in the server's `env`. |
| `cluster_failures` | Failed tasks of the last 24 h or of given jobs, grouped by error, with code line, task ids and one log path. |
| `cluster_tasks` | One array in a few lines: counts, times, subjects that failed, run or wait. |
| `cluster_efficiency` | CPU and memory used of what was reserved, time spent waiting for files, a timeline of the phases, and what to change. Without a job: all jobs of the last day by idle CPU time. |
| `cluster_rerun` | Runs only the failed tasks again with the original command and environment, optionally with more memory or time. The first call shows and checks the plan, `confirm=true` submits it. |
| `cluster_cancel` | `scancel`. |
| `cluster_upload` | Upload a local file or directory with `rsync` over the same ControlMaster socket (`--partial`, `--stats`, no `--delete`). Rejects macOS dest paths and remote-looking sources. Bounded deadline (150 s default, `CLUSTER_UPLOAD_MAX_SECONDS`), rerun resumes a partial file. |
| `cluster_download` | The other way: rsync from the cluster to a local folder. Never deletes local files. Both use the first rsync that is not macOS's openrsync, also when the app that started the server has a bare `PATH`. |
| `cluster_sync` | Brings a Git repository on the cluster to the local commit: `git push` over the same socket with `receive.denyCurrentBranch=updateInstead`, so the cluster needs no GitHub login. Refuses changed files, differing history and folders with unfinished jobs. `test/git.mjs` checks it with real repositories. |
| `cluster_run` | Looks around on the login node, at most 120 s: a fixed list of commands such as `ls`, `find`, `grep` and `du`, the reading commands of `git`, and `mkdir`. `lib/look.mjs` holds the list; `test/look.mjs` checks it. |

Never used: `sbatch --wait` as a blocking submit, `sleep` loops in the agent, repeated `squeue` calls.

### The slurm tool on the cluster

The four tools above, `cluster_limits`, `cluster_status`, `cluster_wait` and `cluster_logs` run `~/.local/bin/slurm`, the program of [this repository](../README.md), on the cluster. `cluster_submit` goes through `slurm submit`, which also refuses jobs with broken project imports, missing sourced files or missing packages. It also records the timeline for `cluster_efficiency`. The `note` of a submission appears below the job in `slurm w`. Without the tool, the older versions answer.

`node mcp/notify.mjs <jobId>...` waits in one SSH call and exits when the jobs end, or when waiting makes no sense. Started as a background command, it tells the agent the result without any polling. Each one holds a session of the shared connection, so give it all job ids at once.

### Argument pre-flight

Before `sbatch`, `cluster_submit` refuses a job whose arguments would fail inside it:

- the script fails `bash -n`;
- `array` is set but the script never references `SLURM_ARRAY_TASK_ID`;
- an argument is a macOS path (`/Volumes/`, `/Users/`) or holds a shell variable such as `$SLURM_ARRAY_TASK_ID` (sbatch passes arguments verbatim);
- a path option in `PATH_RULES` (`lib/cluster.mjs`: `--beamformer-dir`, `--input-root`, `--source-root`, `--group-dir`, `--group-tg-dir`, `--output-dir` with `--group`, `--output` with `--group-only`) does not exist on the cluster, or a group folder holds no `sub-*` entries. A positional argument the script forwards into one of these options (`dir=${1:?...}` … `--group-tg-dir "${dir}"`) gets the same check. Relative paths are skipped when the script `cd`s elsewhere;
One submission makes three SSH calls: one read (workdir, script, `bash -n`, the `#SBATCH --output` folder, every path the arguments name, and the script body), the limits read, and `sbatch`. The limits read is cached for five minutes and shared by concurrent submissions. Which path results block a submission is decided locally once the script body is known. Repository hooks are not run: importing a project's analysis stack on the login node was too slow.

## Memory units

All tool inputs and outputs are **GiB**. `1 GiB = 1024 MiB`. Slurm's `G` suffix is binary too, so `--mem=64G` is 64 GiB; job scripts often write MiB (`--mem=14000M`). Both are accepted and normalized.

## Register

**pi** — the tool set is loaded from the repository, not via MCP:

```json
// ~/.pi/agent/settings.json
"extensions": ["/path/to/cluster-jobs/mcp/pi/cluster.ts"]
```

```sh
# Claude Code
claude mcp add cluster -e CLUSTER_HOST=<alias> -- node "$PWD/server.mjs"

# Codex
codex mcp add cluster --env CLUSTER_HOST=<alias> -- node "$PWD/server.mjs"

# Antigravity
agy mcp add -e CLUSTER_HOST=<alias> cluster node "$PWD/server.mjs"
```

In pi, prefer `"exposure": "deferred"` (or `codemode`) for this server in `~/.pi/agent/mcp.json`, so its ten tool declarations are not resent every turn. Other clients declare every MCP tool every turn, which is why this server keeps to ten narrow tools.

## Layout

```
lib/parse.mjs      Slurm output parsing — pure functions, no I/O
lib/cluster.mjs    connection policy, limits/QOS, pre-flight, job actions
lib/specs.mjs      the ten tool descriptions and input schemas
lib/handlers.mjs   one handler per tool, keyed by spec name
server.mjs         stdio MCP adapter (Claude Code, Codex, Antigravity)
pi/cluster.ts      pi front-end: registers the same specs/handlers as native tools
hooks/             the hook that blocks other ways to the cluster, and its test
bin/cluster-up     opens the shared connection
```

Both front-ends import the same three modules, so there is one implementation of the logic. `server.mjs` is ~95 lines of protocol, `pi/cluster.ts` ~70 lines of registration.

## Editing

One file, no dependencies, no build step. `server.mjs` is plain Node ESM; edit it and run `node --check server.mjs`. A change in `lib/` reloads the running server, which then tells the client to fetch the tool list again (`test/reload.mjs` checks this); a client that ignores that message needs a new session. A change in `server.mjs` alone takes effect with the next `lib/` change or a new session. In pi: `/reload`. `node test/run.mjs` re-checks the parsers and the guard against canned output without touching the cluster.

Everything cluster-specific is data, not code: host from `CLUSTER_HOST` or the config file, partitions and QOS from Slurm at runtime, default partition from `Default=YES`. To teach it a new local rule, extend `evaluatePartition` or `solutionHints` — those two functions decide what the agent is told.

## Test

```sh
node test/run.mjs
```

Runs the server over stdio against a fake `ssh` on `PATH`: canned `scontrol`/`sinfo`/`sacctmgr`/`squeue`/`sacct` output, plus the two refusal paths (no host, no live socket). It also asserts that when the guard refuses, nothing but `ssh -O check` was executed.

## The only way in

`hooks/cluster-only-mcp.py` denies agents `ssh`, `scp`, `sftp` and `rsync` to a cluster
host, also inside scripts and `tmux send-keys`. Other hosts stay open, and your own
terminal is not affected. It is a PreToolUse hook in `~/.claude/settings.json`,
`~/.codex/hooks.json` and `~/.gemini/config/hooks.json`; for pi, `pi/cluster.ts` calls it.
The host names are at the top of the script (`HOST`, `GIT_URL`, `IN_CODE`, `AT_START`); change them for another cluster.
Codex runs a new hook only after you trust it in `/hooks`. Test:
`/usr/bin/python3 mcp/hooks/test_cluster_only_mcp.py`. On the cluster, [`guard/sbatch`](../guard/sbatch)
stands before `sbatch` and checks what still gets there.
