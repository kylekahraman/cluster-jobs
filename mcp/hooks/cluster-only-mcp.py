#!/usr/bin/env python3
"""Let agents reach the CoBIC cluster only through the cluster MCP.

A PreToolUse hook. It denies ssh, scp, sftp, rsync and the like when they go to
a cluster host, also inside `bash -c`, a heredoc for an interpreter, or a script
that the command starts. Other hosts, such as the VPS, stay open. Text that only
mentions such a command (grep, git commit, writing a file) passes.

It stops habits and shortcuts, not an agent that hides a command on purpose.

  cluster-only-mcp.py                 Claude Code and Codex
  cluster-only-mcp.py --mode deny     Antigravity
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys

TOOLS = {"ssh", "scp", "sftp", "rsync", "mosh", "sshfs", "autossh", "cluster-up"}
HOST = re.compile(r"cobic|\bbic-sv\w+|\.ssh/sockets\b", re.I)
# Git reaches a host by itself: git push host:path, git clone ssh://host/path.
GIT_REMOTE = {"push", "pull", "fetch", "clone", "ls-remote", "archive", "remote", "submodule"}
GIT_URL = re.compile(r"^(?:--\w+=)?(?:ssh://[^/\s]*(?:cobic|\bbic-sv\w+)|[^/\s:]*(?:cobic|\bbic-sv\w+)[^/\s:]*:)", re.I)
# In code: ssh ... host on one line, also as ["ssh", "host"].
IN_CODE = re.compile(
    r"(?<![\w.-])(?:/usr/bin/)?(?:ssh|scp|sftp|rsync|mosh|sshfs|autossh)(?![\w.-])[^\n]*?(?:cobic|\bbic-sv\w+|\.ssh/sockets\b)", re.I
)
# The same where a command can start, for lines with quotes too nested to split.
AT_START = re.compile(
    r"(?:^|[;&|(`]|\bdo\b|\bthen\b)[ \t]*(?:/usr/bin/)?(?:ssh|scp|sftp|rsync|mosh|sshfs|autossh)[ \t][^\n;|]*?(?:cobic|\bbic-sv\w+|\.ssh/sockets\b)",
    re.I | re.M,
)
# These type or start a command somewhere else.
SENDERS = {"tmux", "screen", "rex", "parallel", "find", "osascript", "expect", "script", "launchctl", "watch"}
INTERPRETERS = re.compile(r"^(?:ba|z|da|k|fi)?sh$|^(?:python|pypy)[\d.]*$|^(?:node|perl|ruby|eval|source|\.|osascript)$")
# Words that stand before the real command.
PREFIX = {"sudo", "env", "nohup", "time", "command", "exec", "builtin", "nice", "caffeinate", "timeout", "gtimeout",
          "xargs", "then", "do", "else", "if", "while", "until", "!", "{", "(", "uv", "run"}
HEREDOC = re.compile(r"<<-?\s*(['\"]?)(\w+)\1")
MAX_SCRIPT = 200_000

REASON = (
    "Blocked: agents reach the cluster only through the `cluster` MCP, not with ssh, scp or rsync, "
    "and not with a script that uses them{where}. Use cluster_submit for jobs (its env option passes the Git "
    "commit), cluster_sync for commits, cluster_upload and cluster_download for files, cluster_status, cluster_logs, cluster_ls and "
    "cluster_read to look, and cluster_run to look around with ls, find or grep. If a tool is missing, reload the MCP "
    "server or ask the user. Do not look for another way in. Other SSH hosts are not affected."
)


def split_heredocs(command: str) -> tuple[str, list[tuple[str, str]]]:
    """The command without heredoc bodies, and each body with the line that reads it."""
    lines, kept, bodies = command.split("\n"), [], []
    i = 0
    while i < len(lines):
        line = lines[i]
        kept.append(line)
        i += 1
        for _, end in HEREDOC.findall(line):
            body = []
            while i < len(lines) and lines[i].strip() != end:
                body.append(lines[i])
                i += 1
            i += 1
            bodies.append((line, "\n".join(body)))
    return "\n".join(kept), bodies


def segments(text: str) -> list[list[str]]:
    """Simple commands as words. Quotes are removed, separators end a command."""
    out: list[list[str]] = []
    for line in join_lines(text):
        lexer = shlex.shlex(line, posix=True, punctuation_chars=";&|()\n")
        lexer.whitespace_split = True
        lexer.commenters = ""
        words: list[str] = []
        try:
            for word in lexer:
                if word and set(word) <= set(";&|()"):
                    out.append(words)
                    words = []
                else:
                    words.append(word)
        except ValueError:  # a quote is open; take what is there
            words += line.split()
        out.append(words)
    return [w for w in out if w]


def join_lines(text: str) -> list[str]:
    """Lines, joined where a quote or a backslash continues them."""
    out, current, quote = [], "", ""
    i = 0
    while i < len(text):
        c = text[i]
        if c == "\\" and quote != "'" and i + 1 < len(text):
            current += " " if text[i + 1] == "\n" else text[i:i + 2]
            i += 2
            continue
        if quote:
            quote = "" if c == quote else quote
        elif c in "'\"":
            quote = c
        elif c == "\n":
            out.append(current)
            current, i = "", i + 1
            continue
        elif c == "#" and (not current or current[-1].isspace()):
            while i < len(text) and text[i] != "\n":
                i += 1
            continue
        current += c
        i += 1
    return out + [current]


def real_command(words: list[str]) -> list[str]:
    """Drops assignments and words such as `env` or `timeout 5`."""
    i = 0
    while i < len(words):
        w = words[i]
        if re.match(r"^\w+=", w) or os.path.basename(w) in PREFIX or w.startswith("-") and i or re.match(r"^\d+[smh]?$", w):
            i += 1
            continue
        break
    return words[i:]


def script_text(path: str, cwd: str) -> str:
    path = os.path.expandvars(os.path.expanduser(path))
    path = path if os.path.isabs(path) else os.path.join(cwd, path)
    try:
        if not os.path.isfile(path) or os.path.getsize(path) > MAX_SCRIPT:
            return ""
        with open(path, "rb") as fh:
            data = fh.read()
    except OSError:
        return ""
    if b"\0" in data:
        return ""
    lines = data.decode("utf8", "replace").split("\n")
    return "\n".join(l for l in lines if not l.lstrip().startswith(("#", "//")))


def uses_cluster(command: str, cwd: str, depth: int = 0) -> str | None:
    """None, or where the call is: "" for the command itself."""
    text, bodies = split_heredocs(command)
    parts = segments(text)
    assigned = any(HOST.search(w) for words in parts for w in words if re.match(r"^\w+=", w))
    tool_assigned = any(IN_CODE.search(w.split("=", 1)[1]) for words in parts for w in words if re.match(r"^\w+=", w))
    if tool_assigned or AT_START.search(text):
        return ""
    for words in parts:
        # $(ssh host) and `ssh host` stay inside a word.
        for w in words:
            for inner in re.findall(r"(?:\$\(|`)\s*((?:ssh|scp|sftp|rsync)\b[^)`]*)", w):
                if HOST.search(inner):
                    return ""
        if words[0] in ("cd", "pushd") and len(words) > 1:
            cwd = os.path.join(cwd, os.path.expandvars(os.path.expanduser(words[1])))
        # A loop variable or function body: `for h in cobic2; do ssh $h`.
        if words[0] == "for" and any(HOST.search(w) for w in words):
            assigned = True
        cmd = real_command(words)
        if not cmd:
            continue
        name = os.path.basename(cmd[0])
        rest = cmd[1:]
        if name in TOOLS:
            line = " ".join(rest)
            if name == "cluster-up" or HOST.search(line) or assigned and "$" in line:
                return ""
            continue
        if name == "git" and GIT_REMOTE & set(rest) and any(GIT_URL.search(w) for w in rest):
            return ""
        if name in SENDERS and IN_CODE.search(" ".join(rest)):
            return ""
        if INTERPRETERS.match(name):
            for i, arg in enumerate(rest):
                inline = name == "eval" or i and re.match(r"^-\w*[ce]$", rest[i - 1])
                if inline and (IN_CODE.search(arg) or depth < 3 and "sh" in name and uses_cluster(arg, cwd, depth + 1) is not None):
                    return ""
                if not inline and not arg.startswith("-"):
                    if IN_CODE.search(script_text(arg, cwd)):
                        return arg
                    break  # what follows are arguments of the script
        elif "/" in cmd[0] and IN_CODE.search(script_text(cmd[0], cwd)):
            return cmd[0]
    for line, body in bodies:
        for words in segments(HEREDOC.sub(" ", line)):
            cmd = real_command(words)
            if cmd and INTERPRETERS.match(os.path.basename(cmd[0])) and IN_CODE.search(body):
                return ""
        # A script that is written here and started in the same call.
        target = re.search(r">\s*['\"]?([^\s'\"<>;|&]+)", line)
        if target and IN_CODE.search(body):
            name = os.path.basename(target.group(1))
            for words in parts:
                cmd = real_command(words)
                run = cmd[1:] if cmd and INTERPRETERS.match(os.path.basename(cmd[0])) else cmd[:1]
                if any(os.path.basename(w) == name for w in run):
                    return target.group(1)
    return None


def main() -> int:
    try:
        event = json.loads(sys.stdin.read() or "{}")
    except json.JSONDecodeError:
        return 0
    call = event.get("toolCall") or {}
    args = event.get("tool_input") or event.get("input") or call.get("args") or {}
    if not isinstance(args, dict):
        return 0
    command = args.get("command") or args.get("cmd") or args.get("CommandLine") or ""
    if isinstance(command, list):  # ["bash", "-lc", "..."]
        command = shlex.join(str(w) for w in command)
    if not isinstance(command, str) or not command.strip():
        return 0
    cwd = args.get("workdir") or args.get("Cwd") or event.get("cwd") or os.getcwd()
    where = uses_cluster(command, str(cwd))
    if where is None:
        return 0
    reason = REASON.format(where=f" ({where})" if where else "")
    if "deny" in sys.argv:
        out = {"decision": "deny", "reason": reason}
    else:
        out = {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny", "permissionDecisionReason": reason}}
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
