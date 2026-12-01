/**
 * claude.ai Project attribution for Claude Code style requests: the Project's
 * tagged ID rides in the `x-anthropic-billing-header` system block, and spend
 * shows under that Project's cost-code tags.
 */

/** Where an attribution Project was named; Claude Code's own source labels. */
export type AttributionProjectSource = "harness" | "user" | "project" | "local";

const SOURCES: ReadonlySet<string> = new Set<AttributionProjectSource>(["harness", "user", "project", "local"]);

/** A Project to attribute a request to. */
export interface AttributionProject {
	/** Wire ID, `claude_proj_01…`; see {@link encodeAttributionProject}. */
	taggedId: string;
	source: AttributionProjectSource;
}

const BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const ID_BODY_LENGTH = 22;
const MAX_UUID_VALUE = (1n << 128n) - 1n;
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TAGGED_ID_PATTERN = /^claude_proj_(?:staging_|local_)?01[1-9A-HJ-NP-Za-km-z]{22}$/;

/** Whether `id` is a Project ID the billing header may carry. */
export function isAttributionProjectId(id: string): boolean {
	return TAGGED_ID_PATTERN.test(id);
}

/**
 * The wire ID for a configured Project: a Project UUID (the segment after
 * `/project/` in the claude.ai URL) becomes `claude_proj_01` + its base58 form,
 * left-padded with `1` to 22 characters; an already tagged ID passes through.
 * `undefined` when `value` names no Project.
 */
export function encodeAttributionProject(value: string): string | undefined {
	const trimmed = value.trim();
	if (UUID_PATTERN.test(trimmed)) {
		let n = BigInt(`0x${trimmed.replaceAll("-", "")}`);
		let body = "";
		while (n > 0n) {
			body = BASE58[Number(n % 58n)] + body;
			n /= 58n;
		}
		return `claude_proj_01${body.padStart(ID_BODY_LENGTH, BASE58[0])}`;
	}
	if (!TAGGED_ID_PATTERN.test(trimmed)) return undefined;
	let n = 0n;
	for (const ch of trimmed.slice(-ID_BODY_LENGTH)) n = n * 58n + BigInt(BASE58.indexOf(ch));
	return n <= MAX_UUID_VALUE ? trimmed : undefined;
}

/** Whether `project` is one the billing header may carry. */
export function isAttributionProject(project: AttributionProject): boolean {
	return isAttributionProjectId(project.taggedId) && SOURCES.has(project.source);
}

let defaultResolver: (() => AttributionProject | undefined) | undefined;

/**
 * Process-wide Project for requests that carry no `attributionProject` option (titles, commit messages,
 * memories and other callers without a session stream function). `undefined` clears it.
 */
export function configureAttributionProject(resolve: (() => AttributionProject | undefined) | undefined): void {
	defaultResolver = resolve;
}

/** The {@link configureAttributionProject} Project, resolved now. */
export function getDefaultAttributionProject(): AttributionProject | undefined {
	return defaultResolver?.();
}
