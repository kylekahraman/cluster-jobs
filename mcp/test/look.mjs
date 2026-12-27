#!/usr/bin/env node
/** What cluster_run accepts and what it refuses. */
import { refuse } from "../lib/look.mjs";

const allowed = [
	"ls -la", "du -sh * | sort -h | tail -5", "grep -rn 'def x' src | head", "cd a && ls; pwd", "find . -name '*.npz' -printf '%s %p\\n' | sort -k2",
	"find . -type f 2>/dev/null | wc -l", "cat a 2>&1 | tail -3", "mkdir -p data/new", "echo \"$HOME\"", "find source sensor -type f ! -path '*/figures/*' | cut -d. -f2 | sort | uniq -c",
	"ls || echo none", "grep -E 'a|b;c>d' x", "test -f a && echo yes", "[ -d a ] && ls a", "echo it\\'s", "ls \\\n -l", "stat a\nls",
	"git status --short | head", "git log --oneline -5", "git diff HEAD~1 -- src", "git show HEAD:a.py", "git rev-parse HEAD",
];
const refused = [
	"rm -rf x", "ls; rm x", "ls\nrm x", "ls | xargs rm", "python3 -c 1", "bash x.sh", "/usr/bin/sbatch job.sh", "sbatch job.sh", "s\\batch x", "'sbatch' x", "echo $(rm x)", "echo `rm x`",
	"echo \"$(rm x)\"", "echo \"`rm x`\"", "echo a > b", "echo a >> ~/.ssh/authorized_keys", "cat < a", "ls & rm x", "ls &", "find . -delete", "find . -exec rm {} ';'", "find . '-delete'", "find . -d{elete,x}",
	"find . -fprint /x", "sort -o a b", "sort -uo a b", "sort --output=a b", "sort --compress-program=x a", "uniq a b", "X=1 ls", "$X", "$SHELL -c ls", "ssh node1", "curl x", "wget x", "nmap x", "ping x",
	"# ' \nrm x '", "echo $'a\\'; rm x #'", "echo ${x:=1}", "(ls)", "{ ls; }", "! ls", "awk 'BEGIN{system(\"id\")}'", "sed -i s/a/b/ x", "tee x", "mv a b", "cp a b", "chmod 777 a", "nohup ls", "eval ls", "exec ls", "source x", ". x",
	"kill 1", "scancel 1", "scontrol update x", "env ls", "nice ls", "crontab -l", "echo 'a", "ls 2>x", "ls |& cat", "hostname evil", "sleep 100", "[ -v 'a[$(id)]' ]", "test -v 'a[$(id)]'", "printf -v 'a[$(id)]' x", "\\\nrm x", "echo \"a\\\"; rm x", "ls;rm x", "ls||rm x", "find . \\\n-delete", "cat <(rm x)", "l$@s",
	"git", "git pull", "git push", "git reset --hard", "git clean -fd", "git checkout .", "git commit -m x", "git config a b", "git -c core.pager=x log", "git -C a status", "git --git-dir=x log",
	"git diff --output=x", "git log --outpu x", "git diff --ext-diff", "git show --textconv", "git branch -D x", "git archive HEAD", "git grep -O x", "command git push",
];
const wrong = [...allowed.filter((c) => refuse(c) !== null).map((c) => `refused: ${c} (${refuse(c)})`), ...refused.filter((c) => refuse(c) === null).map((c) => `accepted: ${c}`)];
console.log(wrong.length ? wrong.join("\n") : `ok   ${allowed.length} allowed, ${refused.length} refused`);
process.exit(wrong.length ? 1 : 0);
