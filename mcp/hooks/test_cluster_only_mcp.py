"""Run: /usr/bin/python3 mcp/hooks/test_cluster_only_mcp.py"""
import json, os, subprocess, sys, tempfile

HOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cluster-only-mcp.py")
work = tempfile.mkdtemp()
open(os.path.join(work, "submit.sh"), "w").write("#!/bin/bash\ncd x\nssh cobic2 \"cd y && sbatch $1\"\n")
open(os.path.join(work, "vps.sh"), "w").write("#!/bin/bash\n# not like ssh cobic2\nssh vps uptime\n")
open(os.path.join(work, "up.py"), "w").write("import subprocess\nsubprocess.run(['rsync', '-a', 'x', 'cobic2:/y'])\n")

DENY = [
    "git push cobic2:/x main", "git -C a clone ssh://u@cobic2/x", "git remote add hpc u@cobic2:/x",
    "ssh cobic2 hostname", "/usr/bin/ssh -o BatchMode=yes cobic2 'ls'", "cd /tmp && ssh user@hub2.cobic.example ls",
    "rsync -a -e 'ssh -o ControlMaster=no' cobic2:/mnt/x ./", "scp a.txt cobic1:/tmp/", "timeout 5 ssh cobic2 ls | head",
    "X=1 ssh cobic2 ls", "bash -c 'ssh cobic2 ls'", "bash -lc \"cd x; ssh cobic2 ls\"", "out=$(ssh cobic2 squeue)", "echo \"$(ssh cobic2 squeue)\"",
    "H=cobic2; ssh $H ls", "for h in cobic1 cobic2; do ssh $h ls; done", "SSH='ssh cobic2'; $SSH ls", "r() { ssh cobic2 \"$@\"; }\nr ls",
    "ssh -S ~/.ssh/sockets/a@b:22 x ls", "./submit.sh job.sh", "bash submit.sh job.sh", f"cd {work} && ./submit.sh a", "python3 up.py",
    "python3 - <<'P'\nimport os\nos.system('ssh cobic2 ls')\nP", "ssh cobic2 'bash -s' <<'E'\nls\nE", "ssh \\\n  cobic2 ls",
    "ls && (ssh cobic2 ls &) ; wait", "cat a | ssh cobic2 'cat > b'", "out=$(./submit.sh a)", "cluster-up",
    "cat > $S/live.sh <<'E'\nssh cobic2 ls\nE\nbash $S/live.sh", "cat > l.sh <<'E'\nssh cobic2 ls\nE\nchmod +x l.sh; ./l.sh",
    "tmux send-keys -t c:2.1 'rsync -a cobic2:/x y' Enter", "/usr/bin/time -p ssh cobic2 true", "find . -name x -exec scp {} cobic2:/ ';'",
    "for d in $(for b in a b; do echo \"x-${b}\"; done); do\n  mkdir -p \"$L/$d\"\n  rsync -a \"cobic2:$R/$d/\" \"$L/$d/\"\ndone",
]
ALLOW = [
    "git push origin cobic-fix", "git commit -m 'cobic2: push fix'", "git push vps:/srv/x main",
    "ssh vps uptime", "ssh otherhost 'ls'", "rsync -a ./ vps:/srv/", "scp x user@192.0.2.10:/tmp", "./vps.sh", "bash vps.sh",
    "grep -rn 'ssh cobic2' .", "git commit -m 'fix: no ssh cobic2 in docs'", "cat submit.sh", "echo ssh cobic2",
    "cat > notes.md <<'E'\nuse ssh cobic2\nE", "rsync -a a/ b/", "ls ~/.ssh/sockets", "node /x/mcp/cluster/notify.mjs 12", "git push origin main",
    "# ssh cobic2\nls", "cat ~/.ssh/config | grep cobic", "python3 -c 'print(1)'", "ssh vps ls; echo cobic2", "",
]


def denied(command, *mode, key="command"):
    event = {"tool_name": "Bash", "tool_input": {key: command}, "cwd": work}
    if mode:
        event = {"toolCall": {"name": "run_command", "args": {"CommandLine": command, "Cwd": work}}}
    p = subprocess.run([sys.executable, HOOK, *mode], input=json.dumps(event), capture_output=True, text=True)
    assert p.returncode == 0, p.stderr
    return '"deny"' in p.stdout


bad = [f"must be denied: {c!r}" for c in DENY if not denied(c)] + [f"must be allowed: {c!r}" for c in ALLOW if denied(c)]
bad += [] if denied(["bash", "-lc", "ssh cobic2 ls"]) and denied("ssh cobic2 ls", key="cmd") else ["Codex shape"]
bad += [] if denied("ssh cobic2 ls", "--mode", "deny") and not denied("ssh vps ls", "--mode", "deny") else ["Antigravity shape"]
print("\n".join(bad) or f"all {len(DENY) + len(ALLOW) + 4} checks passed")
sys.exit(bool(bad))
