import { afterEach, describe, expect, it, vi } from "bun:test";
import type {
	AgentSnapshot,
	GuestFrame,
	HostFrame,
	ImageContent,
	SessionEntry,
	SessionState,
	SubagentProgressPayload,
} from "@oh-my-pi/pi-wire";
import { GuestClient } from "../src/lib/client";
import { COLLAB_PROTO } from "../src/lib/link";
import { CollabSocket } from "../src/lib/socket";
import { assistant, guestClient, message, TIMESTAMP, userEntry } from "./helpers/Ucollabweb1";

type Event = Extract<HostFrame, { t: "event" }>["event"];
const STATE: SessionState = { isStreaming: false, queuedMessageCount: 0, cwd: "/work", participants: [] };
const AGENTS: AgentSnapshot[] = [
	{
		id: "main",
		displayName: "Main",
		kind: "main",
		status: "running",
		hasSessionFile: true,
		createdAt: 1,
		lastActivity: 2,
	},
];
const WELCOME = {
	t: "welcome",
	proto: COLLAB_PROTO,
	state: STATE,
	agents: AGENTS,
	entryCount: 0,
	header: { type: "session", id: "s1", timestamp: TIMESTAMP, cwd: "/work" },
} satisfies HostFrame;
const REJOIN = { t: "error", message: "rejoin to resync", resync: true } as const;
const TOOL = { toolCallId: "tc1", toolName: "bash", args: { command: "ls" } };
const FIRST = userEntry("first");
const SECOND = userEntry("second");
const clients: GuestClient[] = [];

afterEach(() => {
	for (const client of clients.splice(0)) client.close();
	vi.restoreAllMocks();
	vi.useRealTimers();
});

function guest(live = true, entries: SessionEntry[] = []) {
	const client = guestClient();
	clients.push(client);
	const apply = client.applyFrameForTest.bind(client);
	const snap = () => client.getSnapshot();
	const welcome = (entryCount = 0, readOnly?: boolean, extra: Partial<Extract<HostFrame, { t: "welcome" }>> = {}) =>
		apply({ ...WELCOME, entryCount, readOnly, ...extra });
	const chunk = (entries: SessionEntry[], final = true) => apply({ t: "snapshot-chunk", entries, final });
	const event = (event: Event, flush = true) => apply({ t: "event", event }, { flush });
	const entry = (entry: SessionEntry) => apply({ t: "entry", entry });
	if (live) {
		welcome(entries.length);
		if (entries.length) chunk(entries);
	}
	return { client, apply, snap, welcome, chunk, event, entry };
}

function captureSent() {
	const sent: GuestFrame[] = [];
	let socket: CollabSocket | undefined;
	vi.spyOn(CollabSocket.prototype, "send").mockImplementation(function (this: CollabSocket, frame) {
		socket = this;
		sent.push(frame);
	});
	return { sent, open: () => socket!.onOpen!(), hellos: () => sent.filter(frame => frame.t === "hello").length };
}

const textMessage = (text: string) => assistant([{ type: "text", text }]);

it("rejects invalid links and reports a host rejecting hello before welcome", () => {
	expect(() => new GuestClient("not a link", "tester")).toThrow();
	const { apply, snap } = guest(false);
	const message = `protocol mismatch: host speaks v${COLLAB_PROTO}`;
	apply({ t: "error", message });
	expect(snap()).toMatchObject({ phase: "ended", endedReason: message });
});

it("keeps existing entries visible during resync and appends queued live entries after the final chunk", () => {
	const { snap, welcome, chunk, event, entry } = guest(true, [FIRST]);
	expect(snap().readOnly).toBe(false);
	const reply = textMessage("hello");
	const live = message("reply", reply);
	welcome(2, true);
	chunk([FIRST], false);
	event({ type: "message_end", message: reply });
	entry(live);
	expect(snap()).toMatchObject({ entries: [FIRST], loading: { received: 1, total: 2 }, readOnly: true });
	chunk([SECOND]);
	expect(snap()).toMatchObject({
		phase: "live",
		entries: [FIRST, SECOND, live],
		loading: null,
		stream: null,
		streamDone: false,
	});
});

it("publishes only the branch leading to the host leaf and follows later leaf changes", () => {
	const { snap, apply, welcome, chunk } = guest(false);
	const first = userEntry("e1", "first");
	const active = { ...message("e2", textMessage("answer")), parentId: "e1" };
	const sibling = { ...userEntry("e3", "sibling"), parentId: "e1" };
	welcome(3, false, { rewind: true, leafId: "e2" });
	chunk([first, active, sibling]);
	expect(snap().entries.map(entry => entry.id)).toEqual(["e1", "e2"]);

	apply({ t: "leaf", leafId: "e3" });
	expect(snap().entries.map(entry => entry.id)).toEqual(["e1", "e3"]);
});

it("sends rewind and resolves the host-provided text and images", async () => {
	const { sent } = captureSent();
	const { client, apply, welcome } = guest(false);
	welcome(0, false, { rewind: true });
	const result = client.sendRewind("prompt-1");
	const request = sent.find((frame): frame is Extract<GuestFrame, { t: "rewind" }> => frame.t === "rewind");
	expect(request).toMatchObject({ t: "rewind", entryId: "prompt-1" });
	const image: ImageContent = { type: "image", data: "aGk=", mimeType: "image/png" };
	apply({ t: "rewind-result", reqId: request!.reqId, draft: "unfinished", images: [image], replaceDraft: true });
	await expect(result).resolves.toEqual({ draft: "unfinished", images: [image], replaceDraft: true });
});

it("reports unknown action results when a host rejoin interrupts pending rewind and fork requests", async () => {
	captureSent();
	const { client, apply, welcome } = guest(false);
	welcome(0, false, { rewind: true });
	const rewind = client.sendRewind("entry");
	const fork = client.sendFork("entry", "branch");
	apply(REJOIN);
	const error = "the host session reloaded; the action result is unknown, check before retrying";
	await expect(rewind).rejects.toThrow(error);
	await expect(fork).rejects.toThrow(error);
});

it("sends rewind to an assistant entry and leaves the draft alone when the host does not replace it", async () => {
	const { sent } = captureSent();
	const { client, apply, welcome } = guest(false);
	welcome(0, false, { rewind: true });
	const result = client.sendRewind("tool-result-2");
	const request = sent.find((frame): frame is Extract<GuestFrame, { t: "rewind" }> => frame.t === "rewind");
	expect(request).toMatchObject({ t: "rewind", entryId: "tool-result-2" });
	apply({ t: "rewind-result", reqId: request!.reqId, replaceDraft: false });
	await expect(result).resolves.toEqual({ draft: undefined, images: undefined, replaceDraft: false });
});

it("rejects rewind when the host does not advertise writable rewind support", async () => {
	const { client } = guest();
	await expect(client.sendRewind("prompt-1")).rejects.toThrow("does not support rewind");
});

it("restarts the snapshot timeout on progress and cancels it once the advertised count arrives", () => {
	vi.useFakeTimers();
	const { welcome, chunk, snap } = guest(false);
	welcome(2);
	vi.advanceTimersByTime(29_999);
	chunk([FIRST], false);
	expect(snap()).toMatchObject({ phase: "connecting", entries: [] });
	vi.advanceTimersByTime(29_999);
	expect(snap().phase).toBe("connecting");
	vi.advanceTimersByTime(1);
	expect(snap()).toMatchObject({ phase: "ended", endedReason: "timed out waiting for the host's session snapshot" });

	const complete = guest(false);
	complete.welcome(1);
	complete.chunk([FIRST], false);
	vi.advanceTimersByTime(30_000);
	expect(complete.snap()).toMatchObject({ phase: "live", entries: [FIRST], loading: null });
});

it("synthesizes a missed stream start and keeps the finished ghost until its entry lands", () => {
	const { snap, event, entry } = guest();
	const reply = textMessage("hello");
	event({ type: "message_update", message: textMessage("hel") });
	expect(snap()).toMatchObject({ stream: textMessage("hel"), streamDone: false });
	event({ type: "message_end", message: reply });
	expect(snap()).toMatchObject({ stream: reply, streamDone: true });
	const committed = message("reply", reply);
	entry(committed);
	expect(snap()).toMatchObject({ stream: null, streamDone: false, entries: [committed] });
});

it("tracks tool start/update/end and reconciles dropped events against authoritative state", () => {
	const { snap, apply, event } = guest();
	event({ type: "agent_start" });
	expect(snap().working).toBe(true);
	event({ type: "tool_execution_start", ...TOOL, intent: "Listing" });
	expect(snap().activeTools.get("tc1")).toMatchObject({ toolName: "bash", intent: "Listing" });
	event({ type: "tool_execution_update", ...TOOL, partialResult: "src" });
	expect(snap().activeTools.get("tc1")?.partialResult).toBe("src");
	event({ type: "tool_execution_end", ...TOOL, result: "src" });
	expect(snap().activeTools.size).toBe(0);
	event({ type: "tool_execution_start", ...TOOL });
	apply({ t: "state", state: STATE });
	expect(snap().working).toBe(false);
	expect(snap().activeTools.size).toBe(0);
	apply({ t: "state", state: { ...STATE, isStreaming: true } });
	expect(snap().working).toBe(true);
});

it("publishes streaming updates once per animation frame or early with an immediate frame", () => {
	vi.useFakeTimers();
	const { client, event, apply, snap } = guest();
	let commits = 0;
	client.subscribe(() => commits++);
	const update = (text: string) => event({ type: "message_update", message: textMessage(text) }, false);
	update("a");
	update("ab");
	expect(commits).toBe(0);
	expect(snap().stream).toBeNull();
	vi.advanceTimersByTime(16);
	expect(commits).toBe(1);
	expect(snap().stream).toEqual(textMessage("ab"));
	update("abc");
	apply({ t: "state", state: STATE }, { flush: false });
	expect(commits).toBe(2);
	expect(snap().stream).toEqual(textMessage("abc"));
	vi.advanceTimersByTime(16);
	expect(commits).toBe(2);
});

it("announces the method that ran and ends progress on warnings, skips and cancellation", () => {
	const { event, snap } = guest();
	event({ type: "auto_compaction_start", action: "snapcompact", reason: "overflow" });
	event({
		type: "auto_compaction_end",
		action: "snapcompact",
		aborted: false,
		willRetry: false,
		result: { summary: "Archived", firstKeptEntryId: "a", tokensBefore: 240, details: { method: "remote" } },
		errorMessage: "Freed fewer tokens than expected",
	});
	event({ type: "auto_compaction_end", action: "shake", aborted: false, skipped: true, willRetry: false });
	event({ type: "auto_compaction_end", action: "spotlight", aborted: true, willRetry: false });
	event({ type: "auto_compaction_end", action: "soft", aborted: false, willRetry: false, errorMessage: "Timed out" });
	event({ type: "auto_compaction_end", action: "shake", aborted: false, willRetry: false });
	expect(snap().notices).toMatchObject([
		{ compaction: "running", message: "📸 Snapcompacting (overflow)" },
		{ compaction: "ended", level: "warning", message: "☁️ Server compacted: Freed fewer tokens than expected" },
		{ compaction: "ended", level: "info", message: "🫨 Shake skipped" },
		{ compaction: "ended", level: "info", message: "🔦 Spotlight cancelled" },
		{ compaction: "ended", level: "error", message: "🪶 Soft compaction: Timed out" },
		{ compaction: "ended", level: "info", message: "🫨 Shaken" },
	]);
});

it("uses the current pass's committed marker for an opaque context-full action, never a previous pass's", () => {
	const { event, entry, snap } = guest();
	event({ type: "auto_compaction_start", action: "context-full", reason: "idle" });
	entry({
		type: "custom_message",
		id: "marker",
		parentId: null,
		timestamp: TIMESTAMP,
		customType: "idle-compaction-marker",
		content: "Old label",
		display: true,
		details: { method: "soft", tokensBefore: 90, trigger: "cold-resume" },
	});
	const end = { type: "auto_compaction_end", action: "context-full", aborted: false, willRetry: false } as const;
	event(end);
	expect(snap().notices.at(-1)?.message).toBe("🪶 Soft compacted ❄️");
	event({ type: "auto_compaction_start", action: "context-full", reason: "threshold" });
	event({ ...end, skipped: true });
	expect(snap().notices.at(-1)?.message).toBe("📦 Compaction skipped");
});

it("keeps progress that outruns its agent listing, then prunes it after two unlisted frames", () => {
	const { apply, snap } = guest();
	const payload: SubagentProgressPayload = {
		index: 0,
		agent: "task",
		task: "t",
		progress: {
			id: "Sub1",
			index: 0,
			agent: "task",
			status: "running",
			task: "t",
			recentTools: [],
			recentOutput: [],
			toolCount: 0,
			requests: 0,
			tokens: 0,
			cost: 0,
			durationMs: 0,
		},
	};
	const listed = [...AGENTS, { ...AGENTS[0]!, id: "Sub1", kind: "sub" } satisfies AgentSnapshot];
	apply({ t: "bus", channel: "task:subagent:progress", data: payload });
	apply({ t: "agents", agents: AGENTS });
	expect(snap().progress.get("Sub1")).toEqual(payload);
	apply({ t: "agents", agents: listed });
	const before = snap().progress;
	apply({ t: "agents", agents: AGENTS });
	expect(snap().progress).toBe(before);
	apply({ t: "agents", agents: AGENTS });
	expect(snap().progress.has("Sub1")).toBe(false);
	expect(snap().progress).not.toBe(before);
});

it("surfaces notices for live errors and failed retries before ending on bye", () => {
	const { apply, event, snap } = guest();
	apply({ t: "error", message: "boom" });
	event({ type: "auto_retry_end", success: false, attempt: 3, finalError: "retry failed" });
	expect(snap().notices.map(({ level, message }) => ({ level, message }))).toEqual([
		{ level: "error", message: "boom" },
		{ level: "error", message: "retry failed" },
	]);
	apply({ t: "bye", reason: "host left" });
	expect(snap()).toMatchObject({ phase: "ended", endedReason: "host left" });
});

it("rejoins at most three times, ignoring repeats while awaiting a welcome", () => {
	const { hellos } = captureSent();
	const { apply, snap, welcome } = guest();
	for (let i = 1; i <= 3; i++) {
		apply(REJOIN);
		expect(snap().phase).toBe("reconnecting");
		apply(REJOIN);
		expect(hellos()).toBe(i);
		welcome();
		expect(snap().phase).toBe("live");
	}
	apply(REJOIN);
	expect(hellos()).toBe(3);
	expect(snap()).toMatchObject({ phase: "ended", endedReason: REJOIN.message });
});

it.each(["rejoin", "reconnect"])("repeats hello if a %s welcome never arrives", mode => {
	vi.useFakeTimers();
	const { hellos, open } = captureSent();
	const { client, apply, snap } = guest();
	if (mode === "rejoin") apply(REJOIN);
	else {
		client.sendAbort();
		open();
	}
	expect(hellos()).toBe(1);
	vi.advanceTimersByTime(30_000);
	expect(hellos()).toBe(2);
	expect(snap().phase).toBe("reconnecting");
});

it("repeats hello after a malformed welcome and ignores its snapshot chunks", () => {
	vi.useFakeTimers();
	vi.spyOn(console, "warn").mockImplementation(() => {});
	const { hellos } = captureSent();
	const { apply, welcome, chunk, snap } = guest(true, [FIRST]);
	apply(REJOIN);
	welcome(2);
	chunk([FIRST], false);
	apply({ ...WELCOME, entryCount: 2, agents: undefined } as unknown as HostFrame);
	chunk([FIRST, SECOND]);
	expect(snap().phase).toBe("reconnecting");
	vi.advanceTimersByTime(30_000);
	expect(hellos()).toBe(3);
	welcome(2);
	chunk([FIRST, SECOND]);
	expect(snap()).toMatchObject({ phase: "live", entries: [FIRST, SECOND] });
});

it("queues overlapping host UI requests until the host ends one or the guest answers", () => {
	const { sent } = captureSent();
	const { client, apply, snap } = guest();
	const first = { reqId: 7, kind: "editor", title: "Other", prefill: "draft" } as const;
	const second = { reqId: 8, kind: "select", title: "Continue?", options: ["Yes"] } satisfies Extract<
		HostFrame,
		{ t: "ui-request" }
	>["request"];
	apply({ t: "ui-request", request: first });
	apply({ t: "ui-request", request: second });
	expect(snap().uiRequest).toEqual(first);
	apply({ t: "ui-request-end", reqId: 7 });
	expect(snap().uiRequest).toEqual(second);
	client.sendUiResponse(8, "Yes");
	expect(sent).toEqual([{ t: "ui-response", reqId: 8, value: "Yes" }]);
	expect(snap().uiRequest).toBeNull();
});

it("reuses published entries on non-entry frames but not when a new entry lands", () => {
	const { snap, apply, entry } = guest();
	const before = snap();
	expect(snap()).toBe(before);
	apply({ t: "agents", agents: AGENTS });
	expect(snap()).not.toBe(before);
	expect(snap().agents).not.toBe(before.agents);
	expect(snap().entries).toBe(before.entries);
	entry(FIRST);
	expect(snap().entries).not.toBe(before.entries);
	expect(snap().entries).toEqual([FIRST]);
});

it("includes prompt images in the wire frame and omits an empty list", () => {
	const { sent } = captureSent();
	const { client } = guest();
	const image = { type: "image" as const, data: "iVBORw0K", mimeType: "image/png" };
	client.sendPrompt("what is this?", [image]);
	client.sendPrompt("plain", []);
	expect(sent).toEqual([
		{ t: "prompt", text: "what is this?", images: [image] },
		{ t: "prompt", text: "plain" },
	]);
});

describe("GuestClient side requests", () => {
	const IMAGE = { type: "image" as const, data: "iVBORw0K", mimeType: "image/png" };

	function sideWelcome(options: { readOnly?: boolean; sideRequests?: true } = {}): HostFrame {
		return {
			...WELCOME,
			readOnly: options.readOnly,
			...(options.sideRequests ? { sideRequests: true } : {}),
		} as HostFrame;
	}

	/** Records sent frames; `socket()` is the socket the client sent through. */
	function captureSends() {
		const sent: GuestFrame[] = [];
		let socket: CollabSocket | undefined;
		const spy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation(function (
			this: CollabSocket,
			frame: GuestFrame,
		) {
			socket = this;
			sent.push(frame);
		});
		return { sent, socket: () => socket, restore: () => spy.mockRestore() };
	}

	function sideRequestFrames(sent: GuestFrame[]) {
		return sent.filter((frame): frame is Extract<GuestFrame, { t: "side-request" }> => frame.t === "side-request");
	}

	it("offers side requests only to a live, writable guest the host advertised them to", () => {
		const client = guest(false).client;
		expect(client.getSnapshot().sideRequests).toBe(false);
		client.applyFrameForTest(sideWelcome({ sideRequests: true }));
		expect(client.getSnapshot().sideRequests).toBe(true);
		client.applyFrameForTest(sideWelcome());
		expect(client.getSnapshot().sideRequests).toBe(false);
		client.applyFrameForTest(sideWelcome({ readOnly: true, sideRequests: true }));
		expect(client.getSnapshot().sideRequests).toBe(false);
	});

	it("is not offered while the snapshot is still loading", () => {
		const client = guest(false).client;
		client.applyFrameForTest({ ...WELCOME, entryCount: 1, sideRequests: true } as HostFrame);
		expect(client.getSnapshot().phase).not.toBe("live");
		expect(client.getSnapshot().sideRequests).toBe(false);
	});

	it("rejects at once without sending when the host did not advertise side requests", async () => {
		const capture = captureSends();
		try {
			const client = guest(false).client;
			client.applyFrameForTest(WELCOME);
			await expect(client.sendSideRequest("investigate")).rejects.toThrow("does not support side requests");
			expect(sideRequestFrames(capture.sent)).toHaveLength(0);
		} finally {
			capture.restore();
		}
	});

	it("rejects at once on a read-only link and before the session is live", async () => {
		const capture = captureSends();
		try {
			const client = guest(false).client;
			await expect(client.sendSideRequest("early")).rejects.toThrow("not connected");
			client.applyFrameForTest(sideWelcome({ readOnly: true, sideRequests: true }));
			await expect(client.sendSideRequest("viewer")).rejects.toThrow("full-control link");
			expect(sideRequestFrames(capture.sent)).toHaveLength(0);
		} finally {
			capture.restore();
		}
	});

	it("sends the side-request frame with images and resolves with the child id", async () => {
		const capture = captureSends();
		try {
			const client = guest(false).client;
			client.applyFrameForTest(sideWelcome({ sideRequests: true }));
			const pending = client.sendSideRequest("look at this", [IMAGE]);
			const [frame] = sideRequestFrames(capture.sent);
			expect(frame).toEqual({ t: "side-request", reqId: frame!.reqId, text: "look at this", images: [IMAGE] });
			expect(Number.isInteger(frame!.reqId) && frame!.reqId > 0).toBe(true);
			client.applyFrameForTest({ t: "side-request-result", reqId: frame!.reqId, ok: true, agentId: "0-Side" });
			expect(await pending).toEqual({ agentId: "0-Side" });
			void client.sendSideRequest("no images", []).catch(() => {});
			expect(sideRequestFrames(capture.sent)[1]).not.toHaveProperty("images");
		} finally {
			capture.restore();
		}
	});

	it("rejects with the host's message on ok:false", async () => {
		const capture = captureSends();
		try {
			const client = guest(false).client;
			client.applyFrameForTest(sideWelcome({ sideRequests: true }));
			const pending = client.sendSideRequest("go");
			const [frame] = sideRequestFrames(capture.sent);
			client.applyFrameForTest({ t: "side-request-result", reqId: frame!.reqId, ok: false, message: "no model" });
			await expect(pending).rejects.toThrow("no model");
		} finally {
			capture.restore();
		}
	});

	it("matches concurrent requests by reqId, in any answer order, and ignores unknown ids", async () => {
		const capture = captureSends();
		try {
			const client = guest(false).client;
			client.applyFrameForTest(sideWelcome({ sideRequests: true }));
			const first = client.sendSideRequest("first");
			const second = client.sendSideRequest("second");
			const [a, b] = sideRequestFrames(capture.sent);
			expect(a!.reqId).not.toBe(b!.reqId);
			client.applyFrameForTest({ t: "side-request-result", reqId: 9999, ok: true, agentId: "stray" });
			client.applyFrameForTest({ t: "side-request-result", reqId: b!.reqId, ok: false, message: "second failed" });
			client.applyFrameForTest({ t: "side-request-result", reqId: a!.reqId, ok: true, agentId: "0-First" });
			await expect(second).rejects.toThrow("second failed");
			expect(await first).toEqual({ agentId: "0-First" });
		} finally {
			capture.restore();
		}
	});

	it("rejects pending requests and drops the capability when the connection drops", async () => {
		const capture = captureSends();
		try {
			const client = guest(false).client;
			client.applyFrameForTest(sideWelcome({ sideRequests: true }));
			const pending = client.sendSideRequest("go");
			const rejected = pending.then(
				() => "resolved",
				(error: Error) => error.message,
			);
			capture.socket()!.onClose!("relay dropped", true);
			const lost = await rejected;
			expect(lost).toContain("connection to the host was lost");
			expect(lost).toContain("check the subagent list");
			expect(client.getSnapshot().sideRequests).toBe(false);
			await expect(client.sendSideRequest("again")).rejects.toThrow("not connected");
			// A late answer for the dropped request changes nothing.
			const [frame] = sideRequestFrames(capture.sent);
			client.applyFrameForTest({ t: "side-request-result", reqId: frame!.reqId, ok: true, agentId: "late" });
		} finally {
			capture.restore();
		}
	});

	it("rejects pending requests on a new welcome and renegotiates the capability", async () => {
		const capture = captureSends();
		try {
			const client = guest(false).client;
			client.applyFrameForTest(sideWelcome({ sideRequests: true }));
			const pending = client.sendSideRequest("go");
			const rejected = pending.then(
				() => "resolved",
				(error: Error) => error.message,
			);
			client.applyFrameForTest(sideWelcome());
			const welcomed = await rejected;
			expect(welcomed).toContain("new welcome");
			expect(welcomed).toContain("check the subagent list");
			expect(client.getSnapshot().sideRequests).toBe(false);
			client.applyFrameForTest(sideWelcome({ sideRequests: true }));
			expect(client.getSnapshot().sideRequests).toBe(true);
			// A request id from before the welcome is never reused.
			void client.sendSideRequest("next").catch(() => {});
			const [old, next] = sideRequestFrames(capture.sent);
			expect(next!.reqId).toBeGreaterThan(old!.reqId);
		} finally {
			capture.restore();
		}
	});

	it("rejects pending requests when the host drops the guest or ends the session", async () => {
		const capture = captureSends();
		try {
			const client = guest(false).client;
			client.applyFrameForTest(sideWelcome({ sideRequests: true }));
			const dropped = client.sendSideRequest("one");
			const droppedRejected = dropped.then(
				() => "resolved",
				(error: Error) => error.message,
			);
			client.applyFrameForTest({ t: "error", message: "rejoin to resync", resync: true });
			const droppedMessage = await droppedRejected;
			expect(droppedMessage).toContain("host dropped this guest");
			expect(droppedMessage).toContain("check the subagent list");
			client.applyFrameForTest(sideWelcome({ sideRequests: true }));
			const ended = client.sendSideRequest("two");
			const endedRejected = ended.then(
				() => "resolved",
				(error: Error) => error.message,
			);
			client.applyFrameForTest({ t: "bye", reason: "host left" });
			const endedMessage = await endedRejected;
			expect(endedMessage).toContain("session ended");
			expect(endedMessage).toContain("check the subagent list");
		} finally {
			capture.restore();
		}
	});
});
