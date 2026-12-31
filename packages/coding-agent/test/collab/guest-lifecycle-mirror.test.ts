/**
 * Contract: a collab guest mirrors lifecycle-relevant host events into the
 * local extension runner. The guest's own agent loop never runs, so without
 * this mirror extension lifecycle integrations (e.g. Herdr's pane-state
 * reporter) never observe `agent_start`/`agent_end` while the host streams.
 * A scripted host socket drives a real CollabGuestLink; a sentinel-error
 * barrier proves earlier frames applied.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn, vi } from "bun:test";
import * as fsp from "node:fs/promises";
import type { AgentMessage } from "@oh-my-pi/pi-agent-core";
import type { AssistantMessage, ImageContent } from "@oh-my-pi/pi-ai";
import type { CollabFrame } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { resetSettingsForTest, Settings, settings } from "@oh-my-pi/pi-coding-agent/config/settings";
import type { MappedExtensionEvent } from "@oh-my-pi/pi-coding-agent/extensibility/extensions/lifecycle-mirror";
import { EventController } from "@oh-my-pi/pi-coding-agent/modes/controllers/event-controller";
import { AgentRegistry } from "@oh-my-pi/pi-coding-agent/registry/agent-registry";
import type { AgentSessionEvent } from "@oh-my-pi/pi-coding-agent/session/agent-session";
import { SessionManager } from "@oh-my-pi/pi-coding-agent/session/session-manager";
import { cfgTerminalShowProgress } from "@oh-my-pi/pi-coding-agent/modes/settings";
import { cfgSpeechEnabled, cfgSpeechMode } from "@oh-my-pi/pi-coding-agent/tts/settings";
import { vocalizer } from "@oh-my-pi/pi-coding-agent/tts/vocalizer";
import { EventBus } from "@oh-my-pi/pi-coding-agent/utils/event-bus";
import * as runStatus from "@oh-my-pi/pi-coding-agent/utils/run-status";
import { createInteractiveModeContext } from "../helpers/interactive-mode-context";
import { assistantMessage, runDeferred, type ScriptedRoom, scriptedRoom } from "../helpers/tcodingagen21";
import { installInMemoryRelay, uninstallInMemoryRelay } from "./helpers/in-memory-relay";

let emitted: MappedExtensionEvent[];
const runner = { hasHandlers: () => true, emit: async (_event: MappedExtensionEvent): Promise<unknown> => undefined };

beforeEach(() => {
	AgentRegistry.resetGlobalForTests();
	installInMemoryRelay();
	spyOn(Bun, "write").mockResolvedValue(0);
	spyOn(fsp, "rename").mockResolvedValue(undefined);
	emitted = [];
	runner.emit = async event => {
		emitted.push(event);
	};
});

afterEach(async () => {
	vi.useRealTimers();
	await runDeferred();
	vi.restoreAllMocks();
	uninstallInMemoryRelay();
	AgentRegistry.resetGlobalForTests();
	resetSettingsForTest();
});

function openRoom(opts: { isStreaming?: boolean; eventController?: EventController } = {}): Promise<ScriptedRoom> {
	return scriptedRoom({
		ctx: {
			session: { extensionRunner: runner },
			eventBus: new EventBus(),
			...(opts.eventController && { eventController: opts.eventController }),
		},
		welcome: opts.isStreaming ? { state: { ...welcomeState, isStreaming: true } } : undefined,
	});
}

const welcomeState = {
	isStreaming: false,
	queuedMessageCount: 0,
	sessionName: "host session",
	cwd: "/tmp",
	participants: [{ name: "Host", role: "host" as const }],
};

/** An EventController over global settings (speech) whose handled events are recorded. */
async function recordingController(onEvent: (event: AgentSessionEvent) => Promise<void> | void = () => {}) {
	resetSettingsForTest();
	await Settings.init({ inMemory: true });
	const controller = new EventController(createInteractiveModeContext());
	spyOn(controller, "handleEvent").mockImplementation(async event => onEvent(event));
	return controller;
}

function sendEvents(room: ScriptedRoom, ...events: object[]): void {
	for (const event of events) room.send({ t: "event", event } as CollabFrame);
}

const agentEnd = { type: "agent_end", messages: [], isTerminal: true };
const ofType = <T extends MappedExtensionEvent["type"]>(type: T) =>
	emitted.filter((event): event is Extract<MappedExtensionEvent, { type: T }> => event.type === type);

function textUpdate(message: AssistantMessage, delta = "") {
	return {
		type: "message_update",
		message,
		assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta, partial: message },
	};
}

/** A trailing dispatch settles only after every event queued ahead of it. */
const drained = (controller: EventController) =>
	controller.dispatchSessionEvent({ type: "turn_start" } as AgentSessionEvent);

describe("collab guest extension lifecycle mirror", () => {
	it("mirrors agent_start and agent_end, distinguishing terminal settles, continuations, and background waits", async () => {
		const room = await openRoom();
		sendEvents(
			room,
			{ type: "agent_start" },
			agentEnd,
			{ type: "agent_end", messages: [], isTerminal: false },
			{ type: "agent_start" },
			{ type: "agent_end", messages: [], isTerminal: false, awaitingAsyncWork: true },
		);
		await room.barrier();

		expect(ofType("agent_start")).toHaveLength(2);
		const ends = ofType("agent_end");
		expect(ends).toHaveLength(3);
		expect(ends[0]!.willContinue).toBeUndefined();
		expect(ends[1]!.willContinue).toBe(true);
		expect(ends[1]).not.toHaveProperty("awaitingAsyncWork");
		expect(ends[2]).toMatchObject({ willContinue: true, awaitingAsyncWork: true });
	});

	it("resets turn numbering on each agent_start like a local session", async () => {
		const room = await openRoom();
		const turn = [{ type: "turn_start" }, { type: "turn_end", message: assistantMessage("done"), toolResults: [] }];
		const run = [{ type: "agent_start" }, ...turn, ...turn, agentEnd];
		sendEvents(room, ...run, ...run);
		await room.barrier();
		expect(ofType("turn_start").map(event => event.turnIndex)).toEqual([0, 1, 0, 1]);
	});

	it("detaches message_end payloads from the transcript's live reference", async () => {
		const room = await openRoom();
		const message = assistantMessage("live");
		sendEvents(room, { type: "message_end", message });
		await room.barrier();

		const delivered = ofType("message_end")[0]!.message;
		expect(delivered).not.toBe(message);
		if (delivered.role !== "assistant") throw new Error("expected the assistant message");
		// An extension mutating its copy must not rewrite the object the guest renders from.
		delivered.content = [{ type: "text", text: "mutated by extension" }];
		expect(message.content).toEqual([{ type: "text", text: "live" }]);
	});

	it("delivers mirrored events to handlers in emission order", async () => {
		const room = await openRoom();
		// Unordered fire-and-forget would let agent_end finish first and relatch the pane to working.
		const gate = Promise.withResolvers<void>();
		const ended = Promise.withResolvers<void>();
		const order: string[] = [];
		runner.emit = event => {
			order.push(event.type);
			if (event.type === "agent_start") return gate.promise;
			if (event.type === "agent_end") ended.resolve();
			return Promise.resolve();
		};
		sendEvents(room, { type: "agent_start" }, agentEnd);
		await room.barrier();
		expect(order).toEqual(["agent_start"]);
		gate.resolve();
		await ended.promise;
		expect(order).toEqual(["agent_start", "agent_end"]);
	});

	it("synthesizes agent_start when joining mid-run and a terminal agent_end when leaving mid-run", async () => {
		// The host's agent_start predates the join: the welcome's `isStreaming` is the only signal.
		const room = await openRoom({ isStreaming: true });
		expect(ofType("agent_start")).toHaveLength(1);
		// /leave before the host settles: the mirror must unlatch the pane on restore.
		await room.guest.leave("mid-run");
		const ends = ofType("agent_end");
		expect(ends).toHaveLength(1);
		expect(ends[0]!.willContinue).toBeUndefined();
	});

	it("publishes the host's run as the guest's run status and OSC 9;4 progress", async () => {
		resetSettingsForTest();
		await Settings.init({ inMemory: true });
		cfgTerminalShowProgress.set(settings, true);
		const report = spyOn(runStatus, "setRunStatus").mockImplementation(() => {});
		const setProgress = vi.fn((_busy: boolean) => {});
		const controller = new EventController(createInteractiveModeContext({ setTerminalProgress: setProgress }));
		const room = await openRoom({ eventController: controller });
		sendEvents(room, { type: "agent_start" });
		await room.barrier();
		await drained(controller);
		expect(report).toHaveBeenLastCalledWith({ state: "working" });

		sendEvents(room, { ...agentEnd, messages: [assistantMessage("result")] });
		await room.barrier();
		await drained(controller);
		expect(report).toHaveBeenLastCalledWith({ state: "done" });
		expect(setProgress.mock.calls.map(([busy]) => busy)).toEqual([true, false]);
	});

	it("drops the host's run from the run status and progress when the guest leaves mid-run", async () => {
		resetSettingsForTest();
		await Settings.init({ inMemory: true });
		cfgTerminalShowProgress.set(settings, true);
		const report = spyOn(runStatus, "setRunStatus").mockImplementation(() => {});
		const setProgress = vi.fn((_busy: boolean) => {});
		const controller = new EventController(createInteractiveModeContext({ setTerminalProgress: setProgress }));
		const room = await openRoom({ eventController: controller });
		sendEvents(room, { type: "agent_start" });
		await room.barrier();
		await drained(controller);
		expect(report).toHaveBeenLastCalledWith({ state: "working" });

		await room.guest.leave("mid-run");
		await drained(controller);
		expect(report).toHaveBeenLastCalledWith({ state: "idle" });
		expect(setProgress.mock.calls.map(([busy]) => busy)).toEqual([true, false]);
	});

	it("applies a mirrored stream tail in order through the event controller", async () => {
		const gate = Promise.withResolvers<void>();
		const handled: string[] = [];
		const controller = await recordingController(async event => {
			// A slow streaming rebuild: later events must queue behind it, not overtake it.
			if (event.type === "message_update") await gate.promise;
			handled.push(event.type);
		});
		const room = await openRoom({ eventController: controller });
		const message = assistantMessage("tok");
		sendEvents(
			room,
			textUpdate(message, "tok"),
			{ type: "message_end", message },
			{ ...agentEnd, messages: [message] },
		);
		await room.barrier();
		gate.resolve();
		await drained(controller);
		expect(handled.filter(type => type !== "message_start" && type !== "turn_start")).toEqual([
			"message_update",
			"message_end",
			"agent_end",
		]);
	});

	it("coalesces a mirrored message_update burst into one handled latest snapshot", async () => {
		const updates: string[] = [];
		const controller = await recordingController(event => {
			if (event.type === "message_update") updates.push(messageText(event.message));
		});
		const room = await openRoom({ eventController: controller });
		// Hold the coalescing window open: only message_end may flush the burst.
		vi.useFakeTimers();
		sendEvents(room, ...["a", "ab", "abc"].map(text => textUpdate(assistantMessage(text))), {
			type: "message_end",
			message: assistantMessage("abc"),
		});
		await room.barrier();
		await drained(controller);
		expect(updates).toEqual(["abc"]);
	});

	it("drops a pending coalesced message_update when the guest leaves", async () => {
		const handled: string[] = [];
		const controller = await recordingController(event => {
			handled.push(event.type);
		});
		const room = await openRoom({ eventController: controller });
		vi.useFakeTimers();
		sendEvents(room, textUpdate(assistantMessage("tok")));
		await room.barrier();
		await room.guest.leave("mid-stream");
		// The coalescing window elapses after the boundary: nothing may flush.
		vi.advanceTimersByTime(1_000);
		await drained(controller);
		expect(handled).not.toContain("message_update");
	});

	it("speaks and mirrors the text of updates the host superseded", async () => {
		const controller = await recordingController();
		cfgSpeechEnabled.set(settings, true);
		cfgSpeechMode.set(settings, "all");
		const spoken: string[] = [];
		spyOn(vocalizer, "pushDelta").mockImplementation(text => {
			spoken.push(text);
		});
		const room = await openRoom({ eventController: controller });
		const planned = assistantMessage([{ type: "thinking", thinking: "Plan" }]);
		// The updates carrying " it" and "Hello" were superseded on the host's queue.
		const answered = assistantMessage([
			{ type: "thinking", thinking: "Plan it" },
			{ type: "text", text: "Hello world" },
		]);
		sendEvents(
			room,
			{ type: "message_start", message: assistantMessage([]) },
			{
				type: "message_update",
				message: planned,
				assistantMessageEvent: { type: "thinking_delta", contentIndex: 0, delta: "Plan", partial: planned },
			},
			{
				type: "message_update",
				message: answered,
				assistantMessageEvent: { type: "text_delta", contentIndex: 1, delta: " world", partial: answered },
			},
			{ type: "message_end", message: answered },
		);
		await room.barrier();

		expect(spoken).toEqual(["Plan", " it", "Hello", " world"]);
		const extensionDeltas = ofType("message_update").flatMap(event =>
			"delta" in event.assistantMessageEvent ? [event.assistantMessageEvent.delta] : [],
		);
		expect(extensionDeltas).toEqual(["Plan", " it", "Hello", " world"]);
	});
});

describe("collab guest compaction and leave reconciliation", () => {
	const compactionStart = {
		type: "auto_compaction_start",
		reason: "threshold",
		action: "context-full",
	} as AgentSessionEvent;

	async function realControllerRoom() {
		resetSettingsForTest();
		await Settings.init({ inMemory: true });
		cfgTerminalShowProgress.set(settings, true);
		const setProgress = vi.fn((_busy: boolean) => {});
		const ctx = createInteractiveModeContext({
			setTerminalProgress: setProgress,
		});
		const controller = new EventController(ctx);
		const clearWorking = vi.fn(() => true);
		const room = await scriptedRoom({
			ctx: {
				session: { extensionRunner: runner },
				eventBus: new EventBus(),
				eventController: controller,
				clearWorking,
			},
		});
		return { ctx, controller, setProgress, clearWorking, room };
	}

	it("keeps terminal progress active across an idle state frame with isCompacting: true, then clears on isCompacting: false", async () => {
		const { controller, setProgress, room } = await realControllerRoom();

		sendEvents(room, compactionStart);
		await room.barrier();
		await drained(controller);
		expect(setProgress).toHaveBeenLastCalledWith(true);

		room.send({ t: "state", state: { ...welcomeState, isStreaming: false, isCompacting: true } } as CollabFrame);
		await room.barrier();
		await drained(controller);
		expect(setProgress).not.toHaveBeenLastCalledWith(false);

		room.send({ t: "state", state: { ...welcomeState, isStreaming: false, isCompacting: false } } as CollabFrame);
		await room.barrier();
		await drained(controller);
		expect(setProgress).toHaveBeenLastCalledWith(false);
	});

	it("leaves active compaction progress and working row intact when an older host omits compaction flags", async () => {
		const { controller, setProgress, clearWorking, room } = await realControllerRoom();
		clearWorking.mockClear();

		sendEvents(room, compactionStart);
		await room.barrier();
		await drained(controller);
		expect(setProgress).toHaveBeenLastCalledWith(true);

		room.send({ t: "state", state: { ...welcomeState, isStreaming: false } } as CollabFrame);
		await room.barrier();
		await drained(controller);
		expect(setProgress).not.toHaveBeenLastCalledWith(false);
		expect(clearWorking).toHaveBeenCalledWith("turn");
		expect(clearWorking).not.toHaveBeenCalledWith("compaction");
	});

	it("clears stale compaction progress on an idle welcome from an older host that omits compaction flags", async () => {
		const { controller, setProgress, room } = await realControllerRoom();

		sendEvents(room, compactionStart);
		await room.barrier();
		await drained(controller);
		expect(setProgress).toHaveBeenLastCalledWith(true);

		room.sendWelcome();
		await room.barrier();
		await drained(controller);
		expect(setProgress).toHaveBeenLastCalledWith(false);
	});

	it("resets terminal progress and run status to idle when leaving a room during idle compaction", async () => {
		const report = spyOn(runStatus, "setRunStatus").mockImplementation(() => {});
		const { controller, setProgress, room } = await realControllerRoom();

		sendEvents(room, compactionStart);
		await room.barrier();
		await drained(controller);
		expect(setProgress).toHaveBeenLastCalledWith(true);

		await room.guest.leave("done");
		await drained(controller);
		expect(setProgress).toHaveBeenLastCalledWith(false);
		expect(report).toHaveBeenLastCalledWith({ state: "idle" });
	});

	it("resets run status to idle when leaving a room after a settled done turn", async () => {
		const report = spyOn(runStatus, "setRunStatus").mockImplementation(() => {});
		const { controller, room } = await realControllerRoom();

		sendEvents(room, { type: "agent_start" }, { type: "agent_end", messages: [assistantMessage("all good")] });
		await room.barrier();
		await drained(controller);
		expect(report).toHaveBeenLastCalledWith({ state: "done" });

		await room.guest.leave("done");
		await drained(controller);
		expect(report).toHaveBeenLastCalledWith({ state: "idle" });
	});
});

function messageText(message: AgentMessage): string {
	if (message.role !== "assistant") return "";
	return message.content.map(block => (block.type === "text" ? block.text : "")).join("");
}

function userMessage(text: string): Extract<AgentMessage, { role: "user" }> {
	return { role: "user", content: text, timestamp: Date.now() };
}

/** A room whose guest replica is a real SessionManager, so host `leaf` frames move a real branch. */
async function branchRoom(opts: { isStreaming?: boolean; rewind?: boolean } = {}) {
	const sessionManager = Object.assign(SessionManager.inMemory(), {
		getSessionFile: () => null,
		getSessionName: () => "local session",
		getCwd: () => "/local",
	});
	const agentMessages: AgentMessage[] = [];
	const drafts: { text: string; images?: ImageContent[] }[] = [];
	const statuses: string[] = [];
	const renderInitialMessages = vi.fn(async () => {});
	const reloadTodos = vi.fn(async () => {});
	const ensureWorkingRow = vi.fn();
	const room = await scriptedRoom({
		ctx: {
			sessionManager,
			composer: { setDraft: (text: string, images?: ImageContent[]) => drafts.push({ text, images }) },
			session: {
				messages: agentMessages,
				buildDisplaySessionContext: () => ({
					messages: sessionManager.getBranch().flatMap(entry => (entry.type === "message" ? [entry.message] : [])),
				}),
				agent: {
					replaceMessages: (messages: AgentMessage[]) => {
						agentMessages.splice(0, agentMessages.length, ...messages);
					},
				},
			},
			renderInitialMessages,
			reloadTodos,
			ensureWorkingRow,
			showStatus: (message: string) => statuses.push(message),
		},
		welcome: {
			...(opts.rewind !== false && { rewind: true as const }),
			...(opts.isStreaming && { state: { ...welcomeState, isStreaming: true } }),
		},
	});
	const showError = spyOn(room.ctx, "showError");
	return {
		room,
		sessionManager,
		agentMessages,
		drafts,
		statuses,
		renderInitialMessages,
		reloadTodos,
		ensureWorkingRow,
		/** Guest errors, minus the barrier's own sentinel frames. */
		errors: () =>
			showError.mock.calls.map(([message]) => String(message)).filter(message => !message.includes("__barrier_")),
		helloCount: () => room.received.filter(frame => frame.t === "hello").length,
	};
}

describe("collab guest branch and rewind frames", () => {
	it("rebuilds the guest transcript and model context when the host changes branches", async () => {
		const harness = await branchRoom();
		const { room, sessionManager } = harness;
		const firstPrompt = userMessage("first prompt");
		const firstId = sessionManager.appendMessage(firstPrompt);
		sessionManager.appendMessage(userMessage("abandoned prompt"));
		const renderBefore = harness.renderInitialMessages.mock.calls.length;

		room.send({ t: "leaf", leafId: firstId });
		await room.barrier();
		expect(sessionManager.getLeafId()).toBe(firstId);
		expect(harness.agentMessages).toEqual([firstPrompt]);
		expect(harness.renderInitialMessages).toHaveBeenCalledTimes(renderBefore + 1);
		expect(harness.reloadTodos).toHaveBeenCalledTimes(2);

		const image = { type: "image", data: "aGVsbG8=", mimeType: "image/png" } as ImageContent;
		room.guest.rewind(firstId);
		expect(await room.nextReceived("rewind")).toEqual({ t: "rewind", reqId: 1, entryId: firstId });
		room.send({ t: "rewind-result", reqId: 1, draft: "restore this", images: [image], replaceDraft: true });
		await room.barrier();
		expect(harness.drafts).toEqual([{ text: "restore this", images: [image] }]);
		expect(harness.errors()).toEqual([]);

		room.send({ t: "leaf", leafId: null });
		await room.barrier();
		expect(sessionManager.getLeafId()).toBeNull();
		expect(harness.agentMessages).toEqual([]);
		expect(harness.renderInitialMessages).toHaveBeenCalledTimes(renderBefore + 2);
	});

	it("keeps a streaming guest aligned after a host branch change and turn completion", async () => {
		const harness = await branchRoom({ isStreaming: true });
		const { room, sessionManager } = harness;
		const prompt = userMessage("active prompt");
		const promptId = sessionManager.appendMessage(prompt);
		sessionManager.appendMessage(userMessage("abandoned prompt"));
		const renderBefore = harness.renderInitialMessages.mock.calls.length;
		const workingBefore = harness.ensureWorkingRow.mock.calls.length;

		room.send({ t: "leaf", leafId: promptId });
		await room.barrier();
		expect(harness.agentMessages).toEqual([prompt]);
		expect(harness.renderInitialMessages).toHaveBeenCalledTimes(renderBefore + 1);
		expect(harness.ensureWorkingRow.mock.calls.length).toBeGreaterThan(workingBefore);
		expect(room.guest.state?.isStreaming).toBe(true);

		const answer = assistantMessage("answer");
		const responseEntry = {
			type: "message",
			id: "host-answer",
			parentId: promptId,
			timestamp: new Date().toISOString(),
			message: answer,
		} as Extract<CollabFrame, { t: "entry" }>["entry"];
		room.send({ t: "entry", entry: responseEntry });
		await room.barrier();
		room.send({ t: "state", state: { ...welcomeState, isStreaming: false } });
		await room.barrier();

		expect(sessionManager.getBranch().map(entry => entry.id)).toEqual([promptId, responseEntry.id]);
		expect(harness.agentMessages).toEqual([prompt, answer]);
		expect(room.guest.state?.isStreaming).toBe(false);
	});

	it("redraws the transcript for a selected-range Snapcompact entry only", async () => {
		const harness = await branchRoom();
		const { room, sessionManager } = harness;
		const promptId = sessionManager.appendMessage(userMessage("selected prompt"));
		const compaction = (id: string, parentId: string, details: unknown) =>
			({
				type: "compaction",
				id,
				parentId,
				timestamp: new Date().toISOString(),
				summary: "archive",
				firstKeptEntryId: promptId,
				tokensBefore: 10,
				details,
			}) as Extract<CollabFrame, { t: "entry" }>["entry"];
		const renderBefore = harness.renderInitialMessages.mock.calls.length;

		room.send({ t: "entry", entry: compaction("plain-compaction", promptId, undefined) });
		await room.barrier();
		expect(harness.renderInitialMessages).toHaveBeenCalledTimes(renderBefore);

		room.send({ t: "entry", entry: compaction("range-compaction", "plain-compaction", { selectedRange: true }) });
		await room.barrier();
		expect(harness.renderInitialMessages).toHaveBeenCalledTimes(renderBefore + 1);
		expect(harness.errors()).toEqual([]);
	});

	it("surfaces rewind errors without changing the draft", async () => {
		const harness = await branchRoom();
		const { room } = harness;
		room.guest.rewind("known-entry");
		await room.nextReceived("rewind");
		room.send({ t: "rewind-result", reqId: 1, error: "selected prompt unavailable" });
		await room.barrier();
		expect(harness.drafts).toEqual([]);
		expect(harness.errors()).toContain("Collab rewind failed: selected prompt unavailable");
	});

	it("resends a retry only after the host confirms the rewind", async () => {
		const harness = await branchRoom();
		const { room } = harness;
		const sendPrompt = spyOn(room.guest, "sendPrompt");
		const image = { type: "image", data: "aGVsbG8=", mimeType: "image/png" } as ImageContent;
		room.guest.rewind("known-entry", true);
		await room.nextReceived("rewind");
		expect(sendPrompt).not.toHaveBeenCalled();

		room.send({ t: "rewind-result", reqId: 1, draft: "retry this", images: [image], replaceDraft: true });
		await room.barrier();
		expect(sendPrompt).toHaveBeenCalledTimes(1);
		expect(sendPrompt).toHaveBeenCalledWith("retry this", [image]);
		expect(harness.drafts).toEqual([]);

		// The request is settled: a repeated result for it does nothing.
		room.send({ t: "rewind-result", reqId: 1, draft: "retry this", replaceDraft: true });
		await room.barrier();
		expect(sendPrompt).toHaveBeenCalledTimes(1);
		expect(harness.drafts).toEqual([]);
	});

	it("does not resend a retry when the host refuses the rewind", async () => {
		const harness = await branchRoom();
		const { room } = harness;
		const sendPrompt = spyOn(room.guest, "sendPrompt");
		room.guest.rewind("known-entry", true);
		await room.nextReceived("rewind");
		room.send({ t: "rewind-result", reqId: 1, error: "rewind is unavailable while a turn is running" });
		await room.barrier();
		expect(sendPrompt).not.toHaveBeenCalled();
		expect(harness.errors()).toContain("Collab rewind failed: rewind is unavailable while a turn is running");
	});

	it("requests a fresh snapshot when the host leaf is missing from the replica", async () => {
		const harness = await branchRoom();
		const { room, sessionManager } = harness;
		room.send({ t: "leaf", leafId: "not-held" });
		// The rejoin starts a new sync generation, so a barrier sent before the replacement welcome
		// would be stale; the second hello is the signal that the leaf frame applied.
		await room.nextReceived("hello");
		await room.nextReceived("hello");
		await room.barrier();
		expect(harness.helloCount()).toBe(2);
		expect(sessionManager.getLeafId()).toBeNull();
		expect(harness.errors()).toEqual([]);
	});

	it("does not send rewind when the host has not advertised support", async () => {
		const harness = await branchRoom({ rewind: false });
		const { room } = harness;
		expect(room.guest.canRewind).toBe(false);
		room.guest.rewind("known-entry");
		expect(harness.statuses).toContain("This collab host does not support rewind");
		expect(room.received.some(frame => frame.t === "rewind")).toBe(false);
		expect(harness.drafts).toEqual([]);
	});
});
