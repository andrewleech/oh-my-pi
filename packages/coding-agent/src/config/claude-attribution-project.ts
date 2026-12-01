import * as fs from "node:fs";
import * as path from "node:path";
import {
	type AttributionProject,
	type AttributionProjectSource,
	encodeAttributionProject,
} from "@oh-my-pi/pi-ai/providers/anthropic-attribution-project";
import { logger } from "@oh-my-pi/pi-utils";
import { JSONC } from "bun";
import { resolveClaudePaths } from "./claude-paths";

/** Env var Claude Code reads to name the Project, ahead of any settings file. */
const ENV_VAR = "CLAUDE_CODE_ATTRIBUTION_PROJECT";
const SETTINGS_KEY = "attributionProject";

interface FileValue {
	mtimeMs: number;
	size: number;
	/** `attributionProject` as a string; `undefined` when the file or key is absent or not a string. */
	value: string | undefined;
}

const fileCache = new Map<string, FileValue>();
const warned = new Set<string>();

function readAttributionProjectKey(file: string): string | undefined {
	let stat: fs.Stats;
	try {
		stat = fs.statSync(file);
	} catch {
		fileCache.delete(file);
		return undefined;
	}
	const cached = fileCache.get(file);
	if (cached && cached.mtimeMs === stat.mtimeMs && cached.size === stat.size) return cached.value;
	let value: string | undefined;
	try {
		const parsed: unknown = JSONC.parse(fs.readFileSync(file, "utf8"));
		const raw = parsed && typeof parsed === "object" ? (parsed as Record<string, unknown>)[SETTINGS_KEY] : undefined;
		if (typeof raw === "string") value = raw;
	} catch (error) {
		logger.warn("Claude attribution project: ignoring unreadable settings file", { file, error: String(error) });
	}
	fileCache.set(file, { mtimeMs: stat.mtimeMs, size: stat.size, value });
	return value;
}

function accept(value: string, source: AttributionProjectSource, origin: string): AttributionProject | undefined {
	const taggedId = encodeAttributionProject(value);
	if (taggedId) return { taggedId, source };
	const key = `${origin}\0${value}`;
	if (!warned.has(key)) {
		warned.add(key);
		logger.warn("Claude attribution project: ignoring a value that is neither a Project UUID nor a claude_proj_ ID", {
			origin,
		});
	}
	return undefined;
}

export interface ClaudeAttributionProjectOptions {
	/** Project directory whose `.claude/settings*.json` apply. */
	cwd: string;
	env?: Readonly<Record<string, string | undefined>>;
	/** Claude Code's user config dir; defaults to `~/.claude` (or `CLAUDE_CONFIG_DIR`). */
	claudeConfigDir?: string;
}

/**
 * The claude.ai Project to attribute spend to, resolved as Claude Code does:
 * `CLAUDE_CODE_ATTRIBUTION_PROJECT`, then `attributionProject` from the project's
 * `.claude/settings.local.json`, the project's `.claude/settings.json`, and the
 * user's `~/.claude/settings.json`. The first file that sets the key decides: an
 * empty string means no Project and stops the lookup; an invalid value is
 * warned about once and also stops it. An invalid env value falls through.
 */
export function resolveClaudeAttributionProject(
	options: ClaudeAttributionProjectOptions,
): AttributionProject | undefined {
	const env = options.env ?? process.env;
	const fromEnv = env[ENV_VAR]?.trim();
	if (fromEnv) {
		const project = accept(fromEnv, "harness", ENV_VAR);
		if (project) return project;
	}
	const projectDir = path.join(options.cwd, ".claude");
	const userDir = options.claudeConfigDir ?? resolveClaudePaths(undefined, env).configDir;
	const projectFile = path.join(projectDir, "settings.json");
	const userFile = path.join(userDir, "settings.json");
	// Claude Code skips the project file when it is the user file (cwd is the home directory).
	const files: Array<[string, AttributionProjectSource]> = [[path.join(projectDir, "settings.local.json"), "local"]];
	if (path.resolve(projectFile) !== path.resolve(userFile)) files.push([projectFile, "project"]);
	files.push([userFile, "user"]);
	for (const [file, source] of files) {
		const value = readAttributionProjectKey(file)?.trim();
		if (value === undefined) continue;
		return value === "" ? undefined : accept(value, source, file);
	}
	return undefined;
}
