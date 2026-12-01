import { afterEach, describe, expect, it } from "bun:test";
import { streamAnthropic } from "@oh-my-pi/pi-ai/providers/anthropic";
import {
	configureAttributionProject,
	encodeAttributionProject,
} from "@oh-my-pi/pi-ai/providers/anthropic-attribution-project";
import { requestBodyText } from "@oh-my-pi/pi-ai/utils/request-body";
import { buildModel } from "@oh-my-pi/pi-catalog/build";
import type { ModelSpec } from "@oh-my-pi/pi-catalog/types";

const UUID = "01a22f12-288f-7220-970a-dfdc586d62f2";
const TAGGED = "claude_proj_011Cha5qz9fjL5SkvVH9PRzy";

describe("encodeAttributionProject", () => {
	it.each([
		[UUID, TAGGED],
		[UUID.toUpperCase(), TAGGED],
		[`  ${UUID}\n`, TAGGED],
		// Left-padded with `1` to 22 characters.
		["00000000-0000-0000-0000-000000000001", "claude_proj_011111111111111111111112"],
		["ffffffff-ffff-ffff-ffff-ffffffffffff", "claude_proj_01YcVfxkQb6JRzqk5kF2tNLv"],
	])("encodes the Project UUID %j", (value, expected) => {
		expect(encodeAttributionProject(value)).toBe(expected);
	});

	it.each([TAGGED, "claude_proj_staging_011Cha5qz9fjL5SkvVH9PRzy", "claude_proj_local_011Cha5qz9fjL5SkvVH9PRzy"])(
		"passes the tagged ID %j through",
		id => {
			expect(encodeAttributionProject(id)).toBe(id);
		},
	);

	it.each([
		["empty", ""],
		["not an ID", "not-a-project"],
		["a UUID with a missing group", "01a22f12-288f-7220-970a-dfdc586d62f"],
		["a tag without the 01 version", "claude_proj_021Cha5qz9fjL5SkvVH9PRzy"],
		["a body one character short", "claude_proj_011Cha5qz9fjL5SkvVH9PRz"],
		["a body with a character outside base58 (0)", "claude_proj_011Cha5qz9fjL5SkvVH9PRz0"],
		["a body past 128 bits", `claude_proj_01${"z".repeat(22)}`],
		["a channel ID", "chan_011Cha5qz9fjL5SkvVH9PRzy"],
	])("rejects %s", (_, value) => {
		expect(encodeAttributionProject(value)).toBeUndefined();
	});
});

const spec: ModelSpec<"anthropic-messages"> = {
	id: "claude-sonnet-4-5",
	name: "Claude Sonnet 4.5",
	api: "anthropic-messages",
	provider: "anthropic",
	baseUrl: "https://api.anthropic.com",
	reasoning: true,
	input: ["text"],
	cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
	contextWindow: 200_000,
	maxTokens: 8_192,
};

/** Sends one request and returns the first system block and whether the `cch` placeholder was replaced. */
async function billingBlock(
	options: { apiKey: string; isOAuth?: boolean; baseUrl?: string },
	attributionProject: { taggedId: string; source: string } | undefined,
) {
	let body = "";
	const fetch = (async (_input: string | URL | Request, init?: RequestInit) => {
		body = requestBodyText(init) ?? "";
		return new Response(JSON.stringify({ type: "error", error: { type: "invalid_request_error", message: "x" } }), {
			status: 400,
			headers: { "Content-Type": "application/json" },
		});
	}) as typeof globalThis.fetch;
	const model = buildModel({ ...spec, baseUrl: options.baseUrl ?? spec.baseUrl });
	await streamAnthropic(
		model,
		{ systemPrompt: ["Be brief."], messages: [{ role: "user", content: "hello there", timestamp: 1 }] },
		{ apiKey: options.apiKey, isOAuth: options.isOAuth, attributionProject: attributionProject as never, fetch },
	).result();
	const system = (JSON.parse(body) as { system?: Array<{ text: string }> }).system;
	return system?.[0]?.text.startsWith("x-anthropic-billing-header:") ? system[0].text : undefined;
}

describe("Anthropic billing header Project attribution", () => {
	const project = { taggedId: TAGGED, source: "project" } as const;

	it("names the Project after cch, with cch attested", async () => {
		const text = await billingBlock({ apiKey: "sk-ant-oat-test", isOAuth: true }, project);
		expect(text).toMatch(
			new RegExp(
				`^x-anthropic-billing-header: cc_version=\\S+; cc_entrypoint=cli; cch=[0-9a-f]{5}; cc_project=${TAGGED}; cc_project_src=project;$`,
			),
		);
		expect(text).not.toContain("cch=00000");
	});

	it("sends no Project without one", async () => {
		const text = await billingBlock({ apiKey: "sk-ant-oat-test", isOAuth: true }, undefined);
		expect(text).toStartWith("x-anthropic-billing-header:");
		expect(text).not.toContain("cc_project");
	});

	it("sends no Project on an API-key request", async () => {
		expect(await billingBlock({ apiKey: "sk-ant-api-test" }, project)).toBeUndefined();
	});

	it("sends no Project through a gateway", async () => {
		const text = await billingBlock(
			{ apiKey: "sk-ant-oat-test", isOAuth: true, baseUrl: "https://gateway.example.com" },
			project,
		);
		expect(text).not.toContain("cc_project");
	});

	it("drops a Project ID that is not a wire ID", async () => {
		const text = await billingBlock(
			{ apiKey: "sk-ant-oat-test", isOAuth: true },
			{ taggedId: UUID, source: "project" },
		);
		expect(text).not.toContain("cc_project");
	});

	it("drops a source that is not one of Claude Code's labels", async () => {
		const text = await billingBlock(
			{ apiKey: "sk-ant-oat-test", isOAuth: true },
			{ taggedId: TAGGED, source: "x; cc_entrypoint=sdk" },
		);
		expect(text).not.toContain("cc_project");
		expect(text).not.toContain("cc_entrypoint=sdk");
	});

	describe("process default", () => {
		afterEach(() => configureAttributionProject(undefined));

		it("names the default Project when the request carries none, and a request's own Project wins", async () => {
			configureAttributionProject(() => ({ taggedId: TAGGED, source: "user" }));
			const oauth = { apiKey: "sk-ant-oat-test", isOAuth: true };
			expect(await billingBlock(oauth, undefined)).toContain(`cc_project=${TAGGED}; cc_project_src=user;`);
			expect(
				await billingBlock(oauth, { taggedId: "claude_proj_011111111111111111111112", source: "local" }),
			).toContain("cc_project=claude_proj_011111111111111111111112; cc_project_src=local;");
		});

		it("is not sent with an API key", async () => {
			configureAttributionProject(() => ({ taggedId: TAGGED, source: "user" }));
			expect(await billingBlock({ apiKey: "sk-ant-api-test" }, undefined)).toBeUndefined();
		});
	});
});
