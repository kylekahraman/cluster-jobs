/** Tool metadata only: name, description, input schema. */
import { SLURM_SPECS } from "./slurm-tool.mjs";

export const SPECS = [
	...SLURM_SPECS,
	{
		name: "cluster_limits",
		description:
			"How to choose a partition here: every partition with processor type, longest time, memory per CPU, priority, limits per person and waiting jobs, free CPUs, and the workflow for submitting. Call once before planning. Memory is GiB.",
		inputSchema: {
			type: "object",
			properties: { refresh: { type: "boolean", description: "Re-read instead of using the in-process cache." } },
		}
	},
	{
		name: "cluster_check",
		description:
			"Pre-flight a job before submitting: checks every limit of partition, QOS and account, per job, per node, per person and per group. Returns PASS/FAIL, the limits it breaks, partitions that take it, and the sbatch flags. Memory is GiB (16 GiB = 16384 MiB).",
		inputSchema: {
			type: "object",
			properties: {
				partition: { type: "string", description: "Partition name. Defaults to the cluster's Default=YES partition." },
				cpus: { type: "number", description: "CPUs per task." },
				memGiB: { type: "number", description: "Memory per node in GiB (binary: 16 GiB = 16384 MiB)." },
				timeMinutes: { type: "number", description: "Walltime in minutes." },
				arrayCount: { type: "number", description: "Number of array tasks (default 1)." },
				nodes: { type: "number", description: "Nodes (default 1)." },
			},
			required: ["cpus", "memGiB", "timeMinutes"],
		}
	},
	{
		name: "cluster_submit",
		description:
			"Submit after the same pre-flight plus an argument pre-flight (bash -n, array wiring, macOS paths, input/group folders exist). Fails closed: a failing check submits nothing. Write heavy intermediates/outputs to node-local $TMPDIR first, then copy back. Returns the job id. Never sbatch --wait; run the notify command from the answer in the background. When one job consumes another's outputs (e.g. sensor bands -> LCMV weights), submit the downstream job in the same turn with dependency 'afterok:<jobId>' instead of waiting to submit it later.",
		inputSchema: {
			type: "object",
			properties: {
				script: { type: "string", description: "Cluster-side path to the .sh file, e.g. cluster/slurm/decoding.sh" },
				args: { type: "array", items: { type: "string" }, description: "Arguments passed to the script." },
				partition: { type: "string" },
				cpus: { type: "number" },
				memGiB: { type: "number" },
				timeMinutes: { type: "number" },
				array: { type: "string", description: "Array spec, e.g. 0-29%10" },
				jobName: { type: "string" },
				note: { type: "string", description: "What this job is for, in a few words. The user sees it below the job in the live view." },
				dependency: { type: "string", description: "Slurm dependency passed as --dependency, e.g. 'afterok:198625' or 'afterok:198625:198626' (comma-separate mixed types such as 'afterany:111,afterok:222')." },
				workdir: { type: "string", description: "Remote submit directory (SLURM_SUBMIT_DIR)." },
				env: { type: "object", additionalProperties: { type: "string" }, description: "Variables for the job, e.g. the local Git commit that the project records with its results." },
			},
			required: ["script"],
		}
	},
	{
		name: "cluster_status",
		description:
			"All jobs in the queue and the last ended ones, one line per array: progress, time left, memory and CPU in use, pending reason, notes. With jobId: that job, its subjects and errors. Use instead of squeue and sacct.",
		inputSchema: {
			type: "object",
			properties: {
				jobId: { type: "string", description: "Job id, or omit for all of your jobs." },
				history: { type: "boolean", description: "Also show 3 days of sacct." },
			},
		}
	},
	{
		name: "cluster_logs",
		description:
			"Tail or grep a job's log without pulling the file into context.",
		inputSchema: {
			type: "object",
			properties: {
				path: { type: "string", description: "Remote path, or omit with jobId to guess logs/<jobName>_<jobId>*.out" },
				jobId: { type: "string" },
				lines: { type: "number", description: "Tail size (default 60, max 400)." },
				grep: { type: "string", description: "Only matching lines (max 60)." },
			},
		}
	},
	{
		name: "cluster_wait",
		description:
			"After submitting, do not use this: run the notify command from the cluster_submit answer as a background command, which wakes you when the jobs end, and go on with other work. Use this only when you have nothing else to do and cannot run background commands. Without timeoutSeconds it looks for 30 s and returns. Waits in ONE ssh call that loops on the cluster. jobId accepts one id, a comma-separated list, or nothing. A LIST waits until ALL of them finish and reports each final state - use this for a batch you just submitted. Omitted waits until your queue changes or empties. Returns the final states, the causes of failures and the log path, or the PENDING reason; stops early if a job can never start or an array only fails.",
		inputSchema: {
			type: "object",
			properties: {
				jobId: {
					type: "string",
					description:
						"Optional. One id, a comma-separated list such as '162914,162918' (waits for all), or omit to wait for any change in your own queue.",
				},
				timeoutSeconds: { type: "number", description: "Seconds to wait. Default and max 160 unless the server sets CLUSTER_WAIT_MAX_SECONDS. The wait returns at the deadline even if the job is still pending; do not ask for more than the max, because the client kills the call and the wait is lost." },
				tailLines: { type: "number", description: "Log lines to include on completion (default 40)." },
			},
		}
	},
	{
		name: "cluster_cancel",
		description: "Cancel a job or array that can never start.",
		inputSchema: {
			type: "object",
			properties: { jobId: { type: "string" } },
			required: ["jobId"],
		}
	},
	{
		name: "cluster_ls",
		description: "List a remote directory on the cluster (capped at 200 entries).",
		inputSchema: {
			type: "object",
			properties: {
				path: { type: "string", description: "Remote directory path (default: current directory)." },
				limit: { type: "number", description: "Max entries to return (default 100, max 200)." },
			},
		}
	},
	{
		name: "cluster_upload",
		description:
			"Upload a local file or directory to the cluster with rsync over the existing ControlMaster socket. Trailing slash on dest follows rsync: dest/ copies contents into dest, dest alone copies the folder itself. Never deletes remote files. A large copy stops at the deadline (150 s) and says so: call again with the same arguments to go on. Run one transfer at a time. Login and SSH files (~/.ssh, ~/.bashrc, ...) are refused.",
		inputSchema: {
			type: "object",
			properties: {
				source: { type: "string", description: "Local path on this machine (file or directory)." },
				dest: { type: "string", description: "Remote path on the cluster." },
				dryRun: { type: "boolean", description: "List what would transfer without writing." },
				exclude: { type: "array", items: { type: "string" }, description: "rsync patterns to leave out, e.g. ['.git', '*.partial*']." },
				ignoreExisting: { type: "boolean", description: "Keep files that are already there." },
				timeoutSeconds: { type: "number", description: "Upload deadline in seconds (default and max 150 unless CLUSTER_UPLOAD_MAX_SECONDS is set)." },
			},
			required: ["source", "dest"],
		}
	},
	{
		name: "cluster_download",
		description:
			"Download a file or folder from the cluster with rsync. A trailing slash on source copies its contents, without it the folder itself. Overwrites older or different local files unless ignoreExisting is set; never deletes. A large copy stops at the deadline and says so: call again with the same arguments to go on. Run one transfer at a time.",
		inputSchema: {
			type: "object",
			properties: {
				source: { type: "string", description: "Path on the cluster." },
				dest: { type: "string", description: "Absolute local path. Its parent folder must exist." },
				dryRun: { type: "boolean", description: "Only show what would transfer." },
				exclude: { type: "array", items: { type: "string" }, description: "rsync patterns to leave out." },
				ignoreExisting: { type: "boolean", description: "Keep local files that are already there." },
				timeoutSeconds: { type: "number", description: "Deadline in seconds (default and max 150)." },
			},
			required: ["source", "dest"],
		}
	},
	{
		name: "cluster_sync",
		description:
			"Bring a Git repository on the cluster to the commit of the local one: pushes the current branch over the open connection and updates the files there. Use it instead of cluster_upload for code in a repository; commit first. Refuses, and changes nothing, if files there were changed, if history differs, or if unfinished jobs use the folder. Never forces, deletes only files that a commit deleted.",
		inputSchema: {
			type: "object",
			properties: {
				source: { type: "string", description: "Absolute path of the local repository." },
				dest: { type: "string", description: "Absolute path of the repository on the cluster." },
				dryRun: { type: "boolean", description: "Only say what would change." },
				duringJobs: { type: "boolean", description: "Sync although unfinished jobs use the folder. Only if the user agreed." },
			},
			required: ["source", "dest"],
		}
	},
	{
		name: "cluster_run",
		description:
			"Look around on the login node: ls, find, grep, du, head, wc, sort, stat, git (status, log, diff, show, rev-parse, ls-files) and similar, joined with |, && or ;, and mkdir. Programs, redirection to files, moving and deleting are refused: put them into a script and submit it. Stops after 60 s, 120 s at most.",
		inputSchema: {
			type: "object",
			properties: {
				command: { type: "string", description: "Runs in bash." },
				workdir: { type: "string", description: "Folder on the cluster to run it in." },
				timeoutSeconds: { type: "number", description: "Default 60, at most 120." },
			},
			required: ["command"],
		}
	},
	{
		name: "cluster_read",
		description: "Read a remote text file on the cluster (capped at 64 KB, blocks binary files).",
		inputSchema: {
			type: "object",
			properties: {
				path: { type: "string", description: "Remote file path." },
				maxBytes: { type: "number", description: "Max bytes to read (default 32768, max 65536)." },
				offset: { type: "number", description: "Byte offset to start reading from (default 0)." },
			},
			required: ["path"],
		}
	},
];
