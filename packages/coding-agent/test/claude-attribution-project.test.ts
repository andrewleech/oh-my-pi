import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { resolveClaudeAttributionProject } from "@oh-my-pi/pi-coding-agent/config/claude-attribution-project";

const UUID = "01a22f12-288f-7220-970a-dfdc586d62f2";
const TAGGED = "claude_proj_011Cha5qz9fjL5SkvVH9PRzy";
const OTHER_UUID = "00000000-0000-0000-0000-000000000001";
const OTHER_TAGGED = "claude_proj_011111111111111111111112";

describe("resolveClaudeAttributionProject", () => {
	let root: string;
	let cwd: string;
	let userDir: string;

	beforeEach(() => {
		root = fs.mkdtempSync(path.join(os.tmpdir(), "attribution-project-"));
		cwd = path.join(root, "repo");
		userDir = path.join(root, "home", ".claude");
		fs.mkdirSync(path.join(cwd, ".claude"), { recursive: true });
		fs.mkdirSync(userDir, { recursive: true });
	});
	afterEach(() => fs.rmSync(root, { recursive: true, force: true }));

	const write = (file: string, content: unknown) => fs.writeFileSync(file, JSON.stringify(content));
	const project = (data: unknown) => write(path.join(cwd, ".claude", "settings.json"), data);
	const local = (data: unknown) => write(path.join(cwd, ".claude", "settings.local.json"), data);
	const user = (data: unknown) => write(path.join(userDir, "settings.json"), data);
	const resolve = (env: Record<string, string | undefined> = {}) =>
		resolveClaudeAttributionProject({ cwd, env, claudeConfigDir: userDir });

	it("encodes a UUID from the project's .claude/settings.json", () => {
		project({ attributionProject: UUID });
		expect(resolve()).toEqual({ taggedId: TAGGED, source: "project" });
	});

	it("passes a tagged ID through", () => {
		project({ attributionProject: TAGGED });
		expect(resolve()).toEqual({ taggedId: TAGGED, source: "project" });
	});

	it("is undefined with no setting anywhere", () => {
		project({ model: "sonnet" });
		expect(resolve()).toBeUndefined();
	});

	it("reads the project file with JSONC comments and a trailing comma", () => {
		fs.writeFileSync(
			path.join(cwd, ".claude", "settings.json"),
			`{\n// cost code\n"attributionProject": "${UUID}",\n}`,
		);
		expect(resolve()?.taggedId).toBe(TAGGED);
	});

	it("follows Claude Code precedence: env, local, project, user", () => {
		user({ attributionProject: OTHER_UUID });
		expect(resolve()).toEqual({ taggedId: OTHER_TAGGED, source: "user" });
		project({ attributionProject: UUID });
		expect(resolve()?.source).toBe("project");
		local({ attributionProject: OTHER_UUID });
		expect(resolve()).toEqual({ taggedId: OTHER_TAGGED, source: "local" });
		expect(resolve({ CLAUDE_CODE_ATTRIBUTION_PROJECT: UUID })).toEqual({ taggedId: TAGGED, source: "harness" });
	});

	it("labels the project file as the user file when cwd is the home directory", () => {
		fs.mkdirSync(path.join(root, "home", ".claude"), { recursive: true });
		const home = path.join(root, "home");
		write(path.join(home, ".claude", "settings.json"), { attributionProject: UUID });
		expect(resolveClaudeAttributionProject({ cwd: home, env: {}, claudeConfigDir: userDir })).toEqual({
			taggedId: TAGGED,
			source: "user",
		});
	});

	it("treats an empty string as no Project and stops the lookup", () => {
		project({ attributionProject: "" });
		user({ attributionProject: UUID });
		expect(resolve()).toBeUndefined();
	});

	it("drops an invalid file value without falling back to a lower file", () => {
		project({ attributionProject: "not-a-project" });
		user({ attributionProject: UUID });
		expect(resolve()).toBeUndefined();
	});

	it("falls through an invalid env value to the settings files", () => {
		project({ attributionProject: UUID });
		expect(resolve({ CLAUDE_CODE_ATTRIBUTION_PROJECT: "not-a-project" })).toEqual({
			taggedId: TAGGED,
			source: "project",
		});
	});

	it("picks up an edited settings file", () => {
		project({ attributionProject: UUID });
		expect(resolve()?.taggedId).toBe(TAGGED);
		project({ attributionProject: OTHER_UUID, padding: "forces a size change" });
		expect(resolve()?.taggedId).toBe(OTHER_TAGGED);
		fs.rmSync(path.join(cwd, ".claude", "settings.json"));
		expect(resolve()).toBeUndefined();
	});

	it("ignores a settings file that is not valid JSON", () => {
		fs.writeFileSync(path.join(cwd, ".claude", "settings.json"), "{ not json");
		user({ attributionProject: UUID });
		expect(resolve()).toEqual({ taggedId: TAGGED, source: "user" });
	});
});
