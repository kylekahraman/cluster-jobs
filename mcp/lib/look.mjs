/**
 * Which commands cluster_run accepts: a list of programs that only look (git: only its reading commands), plus mkdir.
 * Everything else belongs in a Slurm job, where limits and accounting apply.
 *
 * The command is split the way bash does it. Any syntax that could hide a second
 * command or write a file is refused instead of being interpreted.
 */
import { badGit } from "./git.mjs";

const PLAIN = new Set(
	("ls cat head tail wc stat du df grep egrep fgrep zgrep zcat cut tr nl tac column basename dirname realpath readlink file md5sum sha256sum " +
		"cmp diff comm paste echo printf pwd date whoami id hostname groups quota true cd mkdir test [ sort uniq find git").split(" "),
);

/** Options that write, delete or start another program. */
function badOption(name, words) {
	const has = (test) => words.find(test);
	if (name === "find") return has((w) => /^-(delete|exec|execdir|ok|okdir|fprint|fprint0|fprintf|fls)$/.test(w));
	if (name === "git") return badGit(words);
	if (name === "sort") return has((w) => /^-[a-zA-Z]*[oT]/.test(w) || /^--(o|co|t)/.test(w));
	// A second file name is the output of uniq.
	if (name === "uniq") return has((w) => !w.startsWith("-") && !/^\d+$/.test(w));
	if (name === "file") return has((w) => /^-[a-zA-Z]*C/.test(w) || /^--c/.test(w));
	if (name === "date") return has((w) => /^-[a-zA-Z]*s/.test(w) || /^--s/.test(w));
	if (name === "hostname") return has(() => true);
	// bash evaluates the name after -v, which can hold a command.
	if (name === "test" || name === "[" || name === "printf") return has((w) => /^-v/.test(w));
	return undefined;
}

/** Returns why the command is refused, or null. */
export function refuse(command) {
	const text = String(command);
	if (/[\0\r]/.test(text)) return "control characters";
	const commands = [[]];
	let word = null;
	const end = () => {
		if (word !== null) commands.at(-1).push(word);
		word = null;
	};
	const next = () => {
		end();
		commands.push([]);
	};
	for (let i = 0; i < text.length; i++) {
		const c = text[i];
		const rest = text.slice(i);
		if (c === "'") {
			const close = text.indexOf("'", i + 1);
			if (close < 0) return "an open quote";
			word = (word ?? "") + text.slice(i + 1, close);
			i = close;
		} else if (c === '"') {
			word ??= "";
			for (i++; text[i] !== '"'; i++) {
				if (i >= text.length) return "an open quote";
				if (text[i] === "`" || /^\$[({[]/.test(text.slice(i))) return "a command or expression inside another one";
				if (text[i] === "\\" && /[$`"\\\n]/.test(text[i + 1] ?? "")) i++;
				word += text[i];
			}
		} else if (c === "\\") {
			i++;
			if (i >= text.length) return "an open escape";
			if (text[i] !== "\n") word = (word ?? "") + text[i];
		} else if (c === "`" || /^\$[({['"]/.test(rest)) return "a command or expression inside another one";
		else if (word === null && /^(2>&1|2>\s*\/dev\/null)(?=[\s;|&]|$)/.test(rest)) i += rest.match(/^(2>&1|2>\s*\/dev\/null)/)[0].length - 1;
		else if (c === "<" || c === ">") return "reading from or writing to a file with < or >";
		else if (c === "(" || c === ")" || c === "{" || c === "}") return `an unquoted ${c}`;
		else if (c === "#" && word === null) return "a comment";
		else if (rest.startsWith("&&")) {
			next();
			i++;
		} else if (c === "&") return "a background command";
		else if (c === "|" || c === ";" || c === "\n") {
			next();
			if (rest.startsWith("||")) i++;
			else if (rest.startsWith("|&")) return "|&";
		} else if (c === " " || c === "\t") end();
		else word = (word ?? "") + c;
	}
	end();
	for (const [name, ...words] of commands) {
		if (name === undefined) continue;
		if (!PLAIN.has(name)) return name.slice(0, 60);
		const bad = badOption(name, words);
		if (bad) return name === bad ? name : `${name} ${bad}`;
	}
	return null;
}
