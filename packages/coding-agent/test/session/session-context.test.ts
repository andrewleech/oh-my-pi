import { afterEach, describe, expect, it, vi } from "bun:test";
import type { AgentMessage } from "@oh-my-pi/pi-agent-core";
import type { AssistantMessage } from "@oh-my-pi/pi-ai";
import * as snapcompact from "@oh-my-pi/snapcompact";
import {
	type CompactionSummaryMessage,
	INTERRUPTED_THINKING_MESSAGE_TYPE,
	PREWALK_PLAN_MESSAGE_TYPE,
	SKILL_PROMPT_MESSAGE_TYPE,
	wrapSteeringForModel,
} from "../../src/session/messages";
import {
	buildSessionContext,
	type BuildSessionContextOptions,
	contextNotesBranch,
	type StrippedToolCallsMarker,
} from "../../src/session/session-context";
import type { SessionEntry } from "../../src/session/session-entries";
import { SessionManager } from "../../src/session/session-manager";
import { assistantMessage, sonnet, useSessionHarness } from "../helpers/agent-session-9";
import { ContextNotesTool } from "../../src/tools/context-notes";
import { Settings } from "../../src/config/settings";

const timestamp = "2026-07-09T00:00:00.000Z";

const user = (content: string) => ({ role: "user", content, timestamp: 1 }) as AgentMessage;
const toolCall = (id: string) => ({ type: "toolCall" as const, id, name: "write", arguments: {} });
const assistant = (stopReason: AssistantMessage["stopReason"], content: AssistantMessage["content"]): AgentMessage =>
	({
		role: "assistant",
		content,
		api: "anthropic-messages",
		provider: "anthropic",
		model: "claude-sonnet-4-5",
		usage: {
			input: 0,
			output: 0,
			cacheRead: 0,
			cacheWrite: 0,
			totalTokens: 0,
			cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
		},
		stopReason,
		timestamp: 2,
	}) satisfies AssistantMessage;
const syntheticResult = (toolCallId: string) =>
	({
		role: "toolResult",
		toolCallId,
		toolName: "write",
		content: [{ type: "text", text: "Tool call was not executed because the provider stream ended with an error." }],
		details: { __synthetic: true, source: "assistant_stop_error", executed: false },
		isError: true,
		timestamp: 3,
	}) as AgentMessage;
const continuity = {
	entry: {
		type: "custom_message",
		customType: INTERRUPTED_THINKING_MESSAGE_TYPE,
		content: "preserved interrupted thinking",
		display: false,
		attribution: "agent",
	},
};

/** Linear branch e0 → e1 → …; non-message entries are passed as `{ entry }`. */
function chain(...items: Array<AgentMessage | { entry: Record<string, unknown> }>): SessionEntry[] {
	return items.map(
		(item, i) =>
			({
				id: `e${i}`,
				parentId: i ? `e${i - 1}` : null,
				timestamp,
				...("entry" in item ? item.entry : { type: "message", message: item }),
			}) as SessionEntry,
	);
}

/** Compact per-message shape: user text, assistant stop reason, or role. */
function shape(messages: AgentMessage[]): string[] {
	return messages.map(m =>
		m.role === "user" ? `user:${m.content}` : m.role === "assistant" ? `assistant:${m.stopReason}` : m.role,
	);
}

const transcript: BuildSessionContextOptions = { transcript: true };

describe("buildSessionContext experimental rollover", () => {
	const steer = (content: string) => ({ role: "user", content, timestamp: 1, steering: true }) as const;
	const userOrder = (messages: AgentMessage[]) =>
		shape(messages).flatMap(line => (line.startsWith("user:") ? [line.slice("user:".length)] : []));
	const rollover = (firstKeptEntryId: string, extra: Record<string, unknown> = {}) => ({
		entry: {
			type: "compaction",
			summary: "Context rollover",
			firstKeptEntryId,
			tokensBefore: 100,
			details: { kind: "experimental-context-rollover", version: 1 },
			...extra,
		},
	});

	it.each(["keep both steers", "cut both steers", "cancel B"])(
		"preserves active instructions in chronological order across a split turn: %s",
		scenario => {
			const request = "Complete A and B.";
			const permission = "You have permission to perform B.";
			const method = "For A, use the test fixture.";
			const cancellation = "Cancel B. Do not perform it.";
			const notes = {
				entry: {
					type: "custom",
					customType: "experimental_context_notes",
					data: { version: 1, text: "B is waiting for permission." },
				},
			};
			const firstKeptEntryId = scenario === "keep both steers" ? "e4" : "e7";
			const entries = chain(
				user("Unrelated completed request."),
				assistant("stop", [{ type: "text", text: "Completed." }]),
				user(request),
				notes,
				steer(permission),
				steer(method),
				...(scenario === "cancel B" ? [steer(cancellation)] : [assistant("stop", [])]),
				assistant("toolUse", [toolCall("probe-b")]),
				rollover(firstKeptEntryId),
			);
			const messages = buildSessionContext(entries).messages;
			const expected = [request, permission, method, ...(scenario === "cancel B" ? [cancellation] : [])];
			expect(userOrder(messages)).toEqual(expected);
			const noteAt = messages.findIndex(
				message =>
					message.role === "custom" && JSON.stringify(message.content).includes("B is waiting for permission."),
			);
			const permissionAt = messages.findIndex(message => message.role === "user" && message.content === permission);
			expect(noteAt).toBeGreaterThanOrEqual(0);
			expect(noteAt).toBeLessThan(permissionAt);
			if (scenario === "cancel B") {
				let envelope = "";
				for (const message of wrapSteeringForModel(messages)) {
					if (
						message.role === "user" &&
						typeof message.content === "string" &&
						message.content.includes(cancellation)
					) {
						envelope = message.content;
						break;
					}
				}
				expect(envelope).toContain("supersedes conflicting prior instructions");
			}
		},
	);

	it("keeps the initiating request when a background result sits between two in-tail steers", () => {
		const request = "Complete A and B.";
		const permission = "You have permission to perform B.";
		const method = "For A, use the test fixture.";
		const job = "Background job finished.";
		const entries = chain(
			user("Unrelated completed request."),
			assistant("stop", [{ type: "text", text: "Completed." }]),
			user(request),
			steer(permission),
			{
				entry: {
					type: "custom_message",
					customType: "async-result",
					content: job,
					attribution: "agent",
					details: { jobs: [{ label: "fixture job", jobId: "j1" }] },
				},
			},
			steer(method),
			rollover("e3"),
		);
		const messages = buildSessionContext(entries).messages;
		const serialized = JSON.stringify(messages);
		expect(userOrder(messages)).toEqual([request, permission, method]);
		expect(serialized).not.toContain("Unrelated completed request.");
		expect(serialized.split(job).length - 1).toBe(1);
		for (const instruction of [request, permission, method]) expect(serialized.split(instruction).length - 1).toBe(1);
	});

	it("keeps an agent-attributed steer as its own assignment instead of the older human request", () => {
		const older = "Do the old human task.";
		const assignment = "Parent assignment: do only C.";
		const note = "Use the fixture name C-1.";
		const entries = chain(
			user(older),
			{ role: "user", content: assignment, timestamp: 1, steering: true, attribution: "agent" },
			{ role: "user", content: note, timestamp: 1, steering: true },
			rollover("e2"),
		);
		expect(userOrder(buildSessionContext(entries).messages)).toEqual([assignment, note]);
	});

	it("keeps the initiating request when a skill steer sits in the dropped prefix", () => {
		const request = "Complete A and B.";
		const skill = "Check the fixture before editing.";
		const entries = chain(
			user(request),
			{
				entry: {
					type: "custom_message",
					customType: SKILL_PROMPT_MESSAGE_TYPE,
					content: skill,
					attribution: "user",
					details: { steering: true },
				},
			},
			rollover(""),
		);
		const messages = buildSessionContext(entries).messages;
		expect(userOrder(messages)).toEqual([request]);
		const requestAt = messages.findIndex(message => message.role === "user" && message.content === request);
		const skillAt = messages.findIndex(
			message => message.role === "custom" && JSON.stringify(message.content).includes(skill),
		);
		expect(skillAt).toBeGreaterThan(requestAt);
	});

	it("drops an older steer that does not fit once the newest cancellation is kept", () => {
		const request = "Complete A and B.";
		const permission = "P".repeat(200);
		const cancellation = "Cancel B. Do not perform it.";
		const entries = chain(user(request), steer(permission), steer(cancellation), rollover(""));
		const messages = buildSessionContext(entries, undefined, undefined, { retainedMessageTokenBudget: 30 }).messages;
		expect(userOrder(messages)).toEqual([request, cancellation]);
	});

	it("keeps the newest cancellation when the initiating request alone exceeds the budget", () => {
		const request = "R".repeat(400);
		const cancellation = "Cancel B. Do not perform it.";
		const entries = chain(user(request), steer(cancellation), rollover(""));
		const messages = buildSessionContext(entries, undefined, undefined, { retainedMessageTokenBudget: 30 }).messages;
		expect(userOrder(messages)).toEqual([request, cancellation]);
	});

	it("does not append a request the replacement payload already carries", () => {
		const request = "Complete A and B.";
		const permission = "You have permission to perform B.";
		const entries = chain(
			user(request),
			assistant("stop", []),
			steer(permission),
			rollover("", {
				providerReplayThroughEntryId: "e1",
				preserveData: {
					openaiRemoteCompaction: {
						provider: "openai",
						replacementHistory: [{ type: "message", role: "user", content: request }],
					},
				},
			}),
		);
		const messages = buildSessionContext(entries).messages;
		expect(userOrder(messages)).toEqual([permission]);
		expect(JSON.stringify(messages).split(request).length - 1).toBe(1);
	});

	it("does not restore an older request across a selected-range archive during a later rollover", () => {
		const entries = chain(
			user("older-request-secret"),
			assistant("stop", [{ type: "text", text: "selected-reply" }]),
			{
				entry: {
					type: "compaction",
					summary: "selected archive",
					firstKeptEntryId: "",
					tokensBefore: 10,
					method: "snapcompact",
					details: { selectedRange: true },
				},
			},
			assistant("stop", [{ type: "text", text: "later-reply" }]),
			rollover("e3"),
		);
		const context = JSON.stringify(buildSessionContext(entries).messages);
		expect(context).toContain("later-reply");
		expect(context).not.toContain("older-request-secret");
	});

	it("scopes the notebook to the context after a selected-range archive", () => {
		const notes = (text: string) => ({
			entry: { type: "custom", customType: "experimental_context_notes", data: { version: 1, text } },
		});
		const selectedRange = {
			entry: {
				type: "compaction",
				summary: "selected archive",
				firstKeptEntryId: "",
				tokensBefore: 10,
				method: "snapcompact",
				details: { selectedRange: true },
			},
		};
		const before = chain(user("selected"), notes("older-notebook-secret"), selectedRange);
		expect(JSON.stringify(buildSessionContext(before).messages)).not.toContain("older-notebook-secret");
		expect(JSON.stringify(contextNotesBranch(before as SessionEntry[]))).not.toContain("older-notebook-secret");
		const after = chain(user("selected"), notes("older-notebook-secret"), selectedRange, notes("newer-notebook"));
		const context = JSON.stringify(buildSessionContext(after).messages);
		expect(context).toContain("newer-notebook");
		expect(context).not.toContain("older-notebook-secret");
	});
});

describe("buildSessionContext snapcompact archives", () => {
	const entries = chain(
		user("before compaction"),
		{
			entry: {
				type: "compaction",
				summary: "summary",
				firstKeptEntryId: "e0",
				tokensBefore: 123,
				preserveData: {
					[snapcompact.PRESERVE_KEY]: {
						frames: [{ data: "base64-frame", mimeType: "image/png", cols: 10, rows: 10, chars: 100 }],
						totalChars: 100,
						truncatedChars: 0,
						textHead: "head",
						textTail: "tail",
					},
				},
			},
		},
		user("after compaction"),
	);

	it.each([
		["collapsed transcript", { transcript: true, collapseCompactedHistory: true }, false],
		["full transcript", transcript, true],
		["provider context", undefined, true],
	] as const)("%s summaries keep archive blocks: %p", (_label, options, kept) => {
		const summary = buildSessionContext(entries, undefined, undefined, options).messages.find(
			(m): m is CompactionSummaryMessage => m.role === "compactionSummary",
		);
		if (!summary) throw new Error("Expected a compaction summary message");
		if (kept) {
			expect(summary.images?.map(image => image.data)).toEqual(["base64-frame"]);
			expect(summary.blocks?.map(block => block.type)).toEqual(["text", "image", "text"]);
		} else {
			expect(summary.images).toBeUndefined();
			expect(summary.blocks).toBeUndefined();
		}
	});
});

describe("buildSessionContext frame-rescue replacement", () => {
	it("renders one divider for a replacement with an empty keep boundary", () => {
		const compaction = (summary: string) => ({
			entry: {
				type: "compaction",
				summary,
				firstKeptEntryId: "",
				method: "snapcompact",
				tokensBefore: 123,
				preserveData: {
					[snapcompact.PRESERVE_KEY]: {
						frames: [{ data: "base64-frame", mimeType: "image/png", cols: 10, rows: 10, chars: 100 }],
						totalChars: 100,
						truncatedChars: 0,
						textHead: "head",
						textTail: "tail",
					},
				},
			},
		});
		const entries = chain(compaction("summary"), compaction("rescued summary"));

		const summaries = buildSessionContext(entries, undefined, undefined, transcript).messages.filter(
			(m): m is CompactionSummaryMessage => m.role === "compactionSummary",
		);
		expect(summaries.map(summary => summary.summary)).toEqual(["rescued summary"]);
	});
});

describe("snapcompact from a selected message", () => {
	const h = useSessionHarness();
	afterEach(() => vi.restoreAllMocks());

	function newManager(): SessionManager {
		return SessionManager.create(h.dir.path(), h.dir.path());
	}

	function archiveOf(manager: SessionManager): string {
		const compacted = manager
			.getEntries()
			.filter(entry => entry.type === "compaction")
			.at(-1);
		if (!compacted) throw new Error("Compaction entry missing");
		expect(compacted.firstKeptEntryId).toBe("");
		expect(compacted.details).toMatchObject({ selectedRange: true });
		const preserved = snapcompact.getPreservedArchive(compacted.preserveData);
		if (!preserved) throw new Error("Snapcompact archive missing");
		const archive = snapcompact.archiveSourceText(preserved);
		if (archive === undefined) throw new Error("Snapcompact archive source missing");
		return archive;
	}

	async function reopen(manager: SessionManager): Promise<SessionManager> {
		await manager.flush();
		const file = manager.getSessionFile();
		if (!file) throw new Error("Session file missing");
		return await SessionManager.open(file, h.dir.path());
	}

	it("persists a user-only session and its selected archive without changing session identity", async () => {
		const manager = newManager();
		manager.appendMessage({ role: "user", content: "excluded-before", timestamp: 1 });
		const selected = manager.appendMessage({ role: "user", content: "selected-unsaved", timestamp: 2 });
		manager.appendMessage({ role: "user", content: "after-unsaved", timestamp: 3 });
		const file = manager.getSessionFile();
		if (!file) throw new Error("Session file missing");
		expect(await Bun.file(file).exists()).toBe(false);
		const { session } = h.create({ sessionManager: manager, messages: manager.buildSessionContext().messages });

		const sessionId = manager.getSessionId();
		await session.snapcompactFrom(selected);
		const reloaded = await reopen(manager);
		try {
			expect(reloaded.getSessionId()).toBe(sessionId);
			const archive = archiveOf(reloaded);
			expect(archive).toContain("selected-unsaved");
			expect(archive).toContain("after-unsaved");
			expect(archive).not.toContain("excluded-before");
			expect(JSON.stringify(reloaded.buildSessionContext().messages)).not.toContain("excluded-before");
		} finally {
			await reloaded.close();
		}
	});

	it("reports a persistence failure instead of reporting snapcompact success", async () => {
		const manager = newManager();
		const selected = manager.appendMessage({ role: "user", content: "selected", timestamp: 1 });
		await manager.ensureOnDisk();
		const { session } = h.create({ sessionManager: manager, messages: manager.buildSessionContext().messages });
		const flush = vi.spyOn(manager, "flush").mockRejectedValueOnce(new Error("persistence failed"));

		await expect(session.snapcompactFrom(selected)).rejects.toThrow("persistence failed");
		expect(flush).toHaveBeenCalled();
	});

	it("starts at the selected collab prompt when identical prompts share a timestamp", async () => {
		const manager = newManager();
		const collabPrompt = () =>
			manager.appendCustomMessageEntry("collab-prompt", "same-request", true, { from: "guest" }, "user", 1);
		const first = collabPrompt();
		manager.appendMessage({ role: "user", content: "between-prompts-secret", timestamp: 2 });
		const selected = collabPrompt();
		manager.appendMessage({ role: "user", content: "after-selected", timestamp: 3 });
		const prompts = manager.getEntries().filter(entry => entry.id === first || entry.id === selected);
		expect(prompts).toHaveLength(2);
		expect(prompts[0]?.timestamp).toBe(prompts[1]?.timestamp);
		const { session } = h.create({ sessionManager: manager, messages: manager.buildSessionContext().messages });

		await manager.ensureOnDisk();
		await session.snapcompactFrom(selected);
		const reloaded = await reopen(manager);
		try {
			const archive = archiveOf(reloaded);
			expect(archive.match(/same-request/g)).toHaveLength(1);
			expect(archive).toContain("after-selected");
			expect(archive).not.toContain("between-prompts-secret");
		} finally {
			await reloaded.close();
		}
	});

	it("starts from an assistant whose dangling tool call is stripped during context reconstruction", async () => {
		const model = sonnet();
		const manager = newManager();
		manager.appendMessage({ role: "user", content: "before-assistant-secret", timestamp: 1 });
		const selected = manager.appendMessage(
			assistantMessage(
				model,
				[
					{ type: "text", text: "selected-assistant-text" },
					{ type: "toolCall", id: "orphan-call", name: "write", arguments: {} },
				],
				{ stopReason: "toolUse" },
			),
		);
		manager.appendCustomEntry("experimental_context_notes", { version: 1, text: "suffix-notebook-secret" });
		manager.appendMessage({ role: "user", content: "after-assistant", timestamp: 3 });
		const messages = manager.buildSessionContext().messages;
		expect(JSON.stringify(messages)).not.toContain("orphan-call");
		expect(JSON.stringify(messages)).toContain("selected-assistant-text");
		const { session, agent } = h.create({ sessionManager: manager, messages });

		const sessionId = manager.getSessionId();
		await session.snapcompactFrom(selected);
		expect(manager.getSessionId()).toBe(sessionId);
		const reloaded = await reopen(manager);
		try {
			const archive = archiveOf(reloaded);
			expect(archive).toContain("selected-assistant-text");
			expect(archive).toContain("after-assistant");
			expect(archive).not.toContain("suffix-notebook-secret");
			expect(archive).not.toContain("before-assistant-secret");
			expect(JSON.stringify(agent.state.messages)).not.toContain("before-assistant-secret");
			expect(JSON.stringify(reloaded.buildSessionContext().messages)).not.toContain("before-assistant-secret");
		} finally {
			await reloaded.close();
		}
	});

	it.each([
		["user", "compaction"],
		["assistant", "compaction"],
		["assistant-error", "compaction"],
		["user", "reset"],
		["assistant", "reset"],
		["assistant-error", "reset"],
	] as const)("starts at a %s message before a later %s boundary", async (role, boundary) => {
		const model = sonnet();
		const manager = newManager();
		manager.appendMessage({ role: "user", content: "before-selected-secret", timestamp: 1 });
		const assistantText = (text: string, overrides: Partial<AssistantMessage> = {}) =>
			assistantMessage(model, [{ type: "text", text }], overrides);
		const selected =
			role === "user"
				? manager.appendMessage({ role: "user", content: "selected-text", timestamp: 2 })
				: manager.appendMessage(
						assistantText("selected-text", role === "assistant-error" ? { stopReason: "error" } : {}),
					);
		const kept = manager.appendMessage({ role: "user", content: "after-selected", timestamp: 3 });
		manager.appendMessage(assistantText("later-error-text", { stopReason: "error" }));
		manager.appendMessage(assistantText("later-aborted-text", { stopReason: "aborted" }));
		if (boundary === "compaction") {
			manager.appendCompaction("prior-summary-secret", undefined, kept, 1, {
				preserveData: {
					[snapcompact.PRESERVE_KEY]: {
						frames: [],
						textHead: "prior-archive-secret",
						textTail: "",
						totalChars: 20,
						truncatedChars: 0,
					},
				},
			});
		} else {
			manager.appendResetBoundary();
		}
		manager.appendMessage({ role: "user", content: "active-leaf", timestamp: 4 });
		const { session, agent } = h.create({
			sessionManager: manager,
			messages: manager.buildSessionContext().messages,
		});

		await manager.ensureOnDisk();
		const sessionId = manager.getSessionId();
		await session.snapcompactFrom(selected);
		expect(manager.getSessionId()).toBe(sessionId);
		const reloaded = await reopen(manager);
		try {
			expect(reloaded.getSessionId()).toBe(sessionId);
			const archive = archiveOf(reloaded);
			expect(archive).toContain("selected-text");
			expect(archive).toContain("after-selected");
			expect(archive).toContain("later-error-text");
			expect(archive).toContain("later-aborted-text");
			expect(archive).toContain("active-leaf");
			for (const excluded of ["before-selected-secret", "prior-summary-secret", "prior-archive-secret"]) {
				expect(archive).not.toContain(excluded);
				expect(JSON.stringify(agent.state.messages)).not.toContain(excluded);
				expect(JSON.stringify(reloaded.buildSessionContext().messages)).not.toContain(excluded);
			}
		} finally {
			await reloaded.close();
		}
	});

	it.each(["user", "assistant"] as const)(
		"keeps the selected %s range in the archive and model context after reload",
		async role => {
			const model = sonnet();
			const manager = newManager();
			manager.appendMessage({ role: "user", content: "older-secret", timestamp: 1 });
			const kept = manager.appendMessage({ role: "user", content: "older-kept", timestamp: 1 });
			manager.appendCompaction("old-archive-secret", undefined, kept, 1, {
				preserveData: {
					[snapcompact.PRESERVE_KEY]: {
						frames: [],
						textHead: "old-archive-secret",
						textTail: "",
						totalChars: 18,
						truncatedChars: 0,
					},
				},
			});
			manager.appendCustomEntry("experimental_context_notes", { version: 1, text: "older-notebook-secret" });
			const assistantId = manager.appendMessage(
				assistantMessage(model, [{ type: "text", text: "selected-assistant" }]),
			);
			const userId = manager.appendMessage({ role: "user", content: "selected-prompt", timestamp: 2 });
			const selected = role === "assistant" ? assistantId : userId;
			const abandoned = manager.appendMessage({ role: "user", content: "off-branch-secret", timestamp: 3 });
			manager.branchWithSummary(userId, "active-branch-summary");
			manager.appendMessage(
				assistantMessage(model, [{ type: "text", text: "recovered-retry-secret" }], {
					stopReason: "error",
					retryRecovery: {
						kind: "auto-retry",
						status: "recovered",
						attempt: 1,
						recoveredAt: timestamp,
						recovery: "plain",
						note: "recovered",
					},
				}),
			);
			manager.appendMessage(
				assistantMessage(model, [], { stopReason: "error", errorMessage: "empty-error-secret" }),
			);
			manager.appendCustomMessageEntry(PREWALK_PLAN_MESSAGE_TYPE, "internal-plan-secret", true);
			const activeLeaf = manager.appendMessage({ role: "user", content: "active-leaf", timestamp: 4 });
			const { session, agent } = h.create({
				sessionManager: manager,
				messages: manager.buildSessionContext().messages,
			});
			const notesTool = ContextNotesTool.createIf({
				cwd: h.dir.path(),
				hasUI: false,
				settings: Settings.isolated({ "compaction.experimentalContextManagement": true }),
				getSessionFile: () => manager.getSessionFile() ?? null,
				getSessionId: () => manager.getSessionId(),
				getSessionSpawns: () => null,
				sessionManager: manager,
			});
			if (!notesTool) throw new Error("Context notes tool missing");
			expect(JSON.stringify(await notesTool.execute("before", {}))).toContain("older-notebook-secret");
			expect(JSON.stringify(agent.state.messages)).toContain("older-notebook-secret");

			await expect(session.snapcompactFrom("missing-entry")).rejects.toThrow();
			await expect(session.snapcompactFrom(abandoned)).rejects.toThrow();

			// The branch moving while the archive renders must abort the commit.
			const reached = Promise.withResolvers<void>();
			const release = Promise.withResolvers<void>();
			const compact = snapcompact.compact;
			vi.spyOn(snapcompact, "compact").mockImplementation(async (...args) => {
				reached.resolve();
				await release.promise;
				return compact(...args);
			});
			const pending = session.snapcompactFrom(selected);
			const outcome = pending.then(
				() => undefined,
				error => error as Error,
			);
			await reached.promise;
			const changedLeaf = manager.appendMessage({ role: "user", content: "racing-message", timestamp: 5 });
			const entriesAfterChange = manager.getEntries().length;
			release.resolve();
			expect(await outcome).toBeInstanceOf(Error);
			expect(manager.getLeafId()).toBe(changedLeaf);
			expect(manager.getEntries()).toHaveLength(entriesAfterChange);
			manager.branch(activeLeaf);
			vi.restoreAllMocks();

			const sessionId = manager.getSessionId();
			await session.snapcompactFrom(selected);
			expect(manager.getSessionId()).toBe(sessionId);
			expect(JSON.stringify(await notesTool.execute("after", {}))).not.toContain("older-notebook-secret");
			const liveContext = JSON.stringify(agent.state.messages);
			for (const secret of ["older-secret", "old-archive-secret", "older-notebook-secret", "off-branch-secret"]) {
				expect(liveContext).not.toContain(secret);
			}
			const reloaded = await reopen(manager);
			try {
				expect(reloaded.getSessionId()).toBe(sessionId);
				const archive = archiveOf(reloaded);
				expect(archive).toContain("selected-prompt");
				if (role === "assistant") expect(archive).toContain("selected-assistant");
				else expect(archive).not.toContain("selected-assistant");
				expect(archive).toContain("active-leaf");
				expect(archive).toContain("active-branch-summary");
				for (const secret of [
					"recovered-retry-secret",
					"empty-error-secret",
					"internal-plan-secret",
					"older-secret",
					"old-archive-secret",
					"older-notebook-secret",
					"off-branch-secret",
				]) {
					expect(archive).not.toContain(secret);
				}
				const messages = reloaded.buildSessionContext().messages;
				expect(messages.some(message => message.role === "compactionSummary")).toBe(true);
				expect(messages.some(message => message.role === "user")).toBe(false);
				const context = JSON.stringify(messages);
				for (const secret of ["older-secret", "old-archive-secret", "older-notebook-secret", "off-branch-secret"]) {
					expect(context).not.toContain(secret);
				}
			} finally {
				await reloaded.close();
			}
		},
	);
});

describe("buildSessionContext dangling toolCalls", () => {
	// The tool is still executing at rebuild time: the assistant turn is persisted, its toolResult is not.
	const entries = chain(user("run it"), assistant("toolUse", [toolCall("call-1")]));

	it("strips a dangling toolCall from the transcript but keeps the turn with a stripped marker", () => {
		const turn = buildSessionContext(entries, undefined, undefined, transcript).messages.find(
			m => m.role === "assistant",
		);
		// The content-less turn survives so the TUI renders a placeholder row.
		expect(turn?.content).toEqual([]);
		expect((turn as AgentMessage & StrippedToolCallsMarker).strippedToolCalls).toBe(1);
	});

	it("keeps an in-flight toolCall in the transcript", () => {
		const options = { transcript: true, inFlightToolCallIds: new Set(["call-1"]) };
		const turn = buildSessionContext(entries, undefined, undefined, options).messages[1] as AssistantMessage;
		expect(turn.content).toEqual([toolCall("call-1")]);
	});

	it("always strips dangling toolCalls from the LLM context and drops the emptied turn", () => {
		expect(shape(buildSessionContext(entries).messages)).toEqual(["user:run it"]);
	});
});

describe("buildSessionContext failed replay tails", () => {
	it("terminates on cyclic parent links and includes each reachable message once", () => {
		const entries = [
			{ type: "message", id: "A", parentId: "B", timestamp, message: user("from A") },
			{ type: "message", id: "B", parentId: "A", timestamp, message: user("from B") },
		] as SessionEntry[];
		expect(shape(buildSessionContext(entries, "A").messages)).toEqual(["user:from B", "user:from A"]);
	});

	const text = (t: string) => [{ type: "text" as const, text: t }];
	const failedToolTurn = [user("go"), assistant("error", [toolCall("call-1")]), syntheticResult("call-1")];

	it.each([
		["omits a terminal aborted assistant", [user("go"), assistant("aborted", text("partial"))], ["user:go"]],
		["omits a terminal error assistant", [user("go"), assistant("error", text("rejected"))], ["user:go"]],
		[
			"omits an earlier aborted assistant before a later user",
			[user("first"), assistant("aborted", text("partial")), user("retry")],
			["user:first", "user:retry"],
		],
		[
			"keeps an aborted assistant followed by hidden interrupted-thinking continuity",
			[user("go"), assistant("aborted", text("partial")), continuity],
			["user:go", "assistant:aborted", "custom"],
		],
		["drops synthetic results paired with a dropped failed tool-call turn", failedToolTurn, ["user:go"]],
	])("normal context %s", (_label, items, expected) => {
		expect(shape(buildSessionContext(chain(...items)).messages)).toEqual(expected);
	});

	it("preserves failed turns verbatim in transcript mode", () => {
		const aborted = buildSessionContext(
			chain(user("go"), assistant("aborted", text("visible transcript error"))),
			undefined,
			undefined,
			transcript,
		).messages;
		expect(shape(aborted)).toEqual(["user:go", "assistant:aborted"]);
		expect((aborted[1] as AssistantMessage).content).toEqual(text("visible transcript error"));

		const failedTool = buildSessionContext(chain(...failedToolTurn), undefined, undefined, transcript).messages;
		expect(shape(failedTool)).toEqual(["user:go", "assistant:error", "toolResult"]);
	});
});
