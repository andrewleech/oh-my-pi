import { afterEach, describe, expect, it, vi } from "bun:test";
import type {
	AgentSnapshot,
	AssistantMessage,
	CollabElided,
	GuestFrame,
	HostFrame,
	ImageContent,
	SessionEntry,
	SessionState,
	SubagentProgressPayload,
} from "@oh-my-pi/pi-wire";
import { GuestClient, PAGE_BYTES, STALE_VALUE_MESSAGE, TAIL_BYTES } from "../src/lib/client";
import { COLLAB_PROTO, encodeBase64Url } from "../src/lib/link";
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

function guest(live = true, entries: SessionEntry[] = [], formSupport = false) {
	const client = formSupport
		? new GuestClient(`roomroomroom1234#${encodeBase64Url(new Uint8Array(32))}`, "tester", { formSupport: true })
		: guestClient();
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
	return {
		sent,
		open: () => socket!.onOpen!(),
		socket: () => socket!,
		hellos: () => sent.filter(frame => frame.t === "hello").length,
	};
}

const textMessage = (text: string) => assistant([{ type: "text", text }]);

/** An oversized compaction entry split into the host's 64 KiB fragments, ready to deliver frame by frame. */
function compactionFragments(scope: "snapshot" | "live", transferId = "transfer") {
	const entry: SessionEntry = {
		type: "compaction",
		id: "compact",
		parentId: null,
		timestamp: TIMESTAMP,
		summary: "archive 😀\n".repeat(120_000),
		firstKeptEntryId: "first",
		tokensBefore: 123,
	};
	const json = JSON.stringify(entry);
	const size = 64 * 1024;
	const parts = Math.ceil(json.length / size);
	const byteLength = new TextEncoder().encode(json).byteLength;
	const frames: Extract<HostFrame, { t: "compaction-fragment" }>[] = Array.from({ length: parts }, (_, part) => ({
		t: "compaction-fragment",
		transferId,
		scope,
		entryId: entry.id,
		part,
		parts,
		byteLength,
		data: json.slice(part * size, (part + 1) * size),
	}));
	return { entry, frames };
}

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

describe("compaction fragments", () => {
	it("advertises fragment support in every hello, including the v3 fallback", () => {
		const { sent, open } = captureSent();
		const { client, apply, welcome } = guest();
		client.sendAbort();
		open();
		welcome();
		apply(REJOIN);
		apply({ t: "error", message: `protocol mismatch: host speaks v3, guest sent v${COLLAB_PROTO}` });
		const hellos = sent.filter((frame): frame is Extract<GuestFrame, { t: "hello" }> => frame.t === "hello");
		expect(hellos).toHaveLength(3);
		expect(hellos[2]).toMatchObject({ proto: 3 });
		for (const hello of hellos) {
			expect(hello).toMatchObject({ compactionFragments: true, historyCompactionFragments: true });
		}
	});

	it("counts a snapshot transfer as one logical entry, placed between chunks", () => {
		const { entry, frames } = compactionFragments("snapshot");
		const next = userEntry("next");
		const live = userEntry("live");
		const { apply, snap, welcome, chunk, entry: liveEntry } = guest(false);
		welcome(2);
		for (const frame of frames.slice(0, -1)) apply(frame);
		expect(snap()).toMatchObject({ entries: [], loading: { received: 0, total: 2 } });
		apply(frames[frames.length - 1]);
		expect(snap().loading).toEqual({ received: 1, total: 2 });
		chunk([next]);
		liveEntry(live);
		expect(snap()).toMatchObject({ phase: "live", entries: [entry, next, live], loading: null });
	});

	it("holds chunks and live entries behind a snapshot transfer still arriving", () => {
		const { entry, frames } = compactionFragments("snapshot");
		const next = userEntry("next");
		const live = userEntry("live");
		const { apply, snap, welcome, chunk, entry: liveEntry } = guest(false);
		welcome(2);
		apply(frames[0]);
		chunk([next]);
		liveEntry(live);
		expect(snap()).toMatchObject({ phase: "connecting", entries: [], loading: { received: 0, total: 2 } });
		for (const frame of frames.slice(1)) apply(frame);
		expect(snap()).toMatchObject({ phase: "live", entries: [entry, next, live] });
	});

	it("applies a live transfer as an entry when it completes, ahead of later entries", () => {
		const first = compactionFragments("live");
		const second = compactionFragments("live", "second");
		const next = userEntry("next");
		const { apply, snap, entry: liveEntry } = guest();
		for (const frame of first.frames.slice(0, -1)) apply(frame);
		expect(snap().entries).toEqual([]);
		apply(first.frames[first.frames.length - 1]);
		liveEntry(next);
		expect(snap().entries).toEqual([first.entry, next]);

		// Entries and transfers that arrive while an earlier transfer is open wait in arrival order.
		const { apply: applyB, snap: snapB, entry: entryB } = guest();
		applyB(first.frames[0]);
		entryB(next);
		for (const frame of second.frames) applyB(frame);
		expect(snapB().entries).toEqual([]);
		for (const frame of first.frames.slice(1)) applyB(frame);
		expect(snapB().entries).toEqual([first.entry, next, second.entry]);
	});

	it("holds a leaf frame behind a live transfer until the entry it names is in", () => {
		const { hellos } = captureSent();
		const { entry, frames } = compactionFragments("live");
		const { apply, snap, chunk } = guest(false);
		apply({ ...WELCOME, entryCount: 1, leafId: FIRST.id });
		chunk([FIRST]);
		expect(snap().entries).toEqual([FIRST]);

		// The host's leaf is the archive; the guest cannot show it before the last fragment lands.
		for (const frame of frames.slice(0, -1)) apply(frame);
		apply({ t: "leaf", leafId: entry.id });
		expect(snap()).toMatchObject({ phase: "live", entries: [FIRST] });
		apply(frames[frames.length - 1]);
		expect(snap()).toMatchObject({ phase: "live", entries: [entry] });
		expect(hellos()).toBe(0);
	});

	it("keeps a live transfer behind an in-flight snapshot until the snapshot completes", () => {
		const { entry, frames } = compactionFragments("live");
		const { apply, snap, welcome, chunk } = guest(true, [FIRST]);
		welcome(2);
		for (const frame of frames) apply(frame);
		expect(snap()).toMatchObject({ entries: [FIRST], loading: { received: 0, total: 2 } });
		chunk([FIRST, SECOND]);
		expect(snap()).toMatchObject({ phase: "live", entries: [FIRST, SECOND, entry], loading: null });
	});

	it("ignores the rest of a transfer a new welcome supersedes", () => {
		const { entry, frames } = compactionFragments("snapshot");
		const { apply, snap, welcome } = guest(false);
		welcome(1);
		apply(frames[0]);
		welcome(1);
		for (const frame of frames.slice(1)) apply(frame);
		expect(snap()).toMatchObject({ phase: "connecting", entries: [], loading: { received: 0, total: 1 } });
		for (const frame of compactionFragments("snapshot", "replacement").frames) apply(frame);
		expect(snap()).toMatchObject({ phase: "live", entries: [entry] });

		const live = compactionFragments("live");
		const replacement = userEntry("replacement");
		const resync = guest();
		resync.apply(live.frames[0]);
		resync.welcome(1);
		for (const frame of live.frames.slice(1)) resync.apply(frame);
		resync.chunk([replacement]);
		expect(resync.snap()).toMatchObject({ phase: "live", entries: [replacement] });
	});

	it("says hello again after a malformed snapshot fragment of a welcomed guest", () => {
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const { hellos } = captureSent();
		const { frames } = compactionFragments("snapshot");
		const { apply, snap, welcome } = guest(false);
		welcome(1);
		apply(frames[1]);
		expect(snap()).toMatchObject({ phase: "reconnecting", entries: [] });
		expect(hellos()).toBe(1);
	});

	it("says hello again after a malformed live transfer and ignores its remaining fragments", () => {
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const { hellos } = captureSent();
		const { frames } = compactionFragments("live");
		const { apply, snap, welcome } = guest();
		apply(frames[0]);
		apply({ ...frames[1], byteLength: frames[1].byteLength + 1 });
		expect(snap()).toMatchObject({ phase: "reconnecting", entries: [] });
		expect(hellos()).toBe(1);
		for (const frame of frames.slice(2)) apply(frame);
		expect(snap()).toMatchObject({ phase: "reconnecting", notices: [] });
		expect(hellos()).toBe(1);
		welcome();
		expect(snap().phase).toBe("live");

		// Each malformed transfer spends the rejoin budget; once it is gone the session ends.
		for (let i = 2; i <= 3; i++) {
			apply({ ...frames[1], transferId: `bad${i}` });
			expect(hellos()).toBe(i);
			welcome();
		}
		apply({ ...frames[1], transferId: "bad4" });
		expect(snap()).toMatchObject({ phase: "ended", entries: [] });
	});

	it("says hello again when a live transfer stalls, and ends a joining guest whose snapshot transfer stalls", () => {
		vi.useFakeTimers();
		const { hellos } = captureSent();
		const { frames } = compactionFragments("live");
		const { apply, snap } = guest();
		apply(frames[0]);
		vi.advanceTimersByTime(29_999);
		apply(frames[1]);
		vi.advanceTimersByTime(29_999);
		expect(snap().phase).toBe("live");
		vi.advanceTimersByTime(1);
		expect(snap().phase).toBe("reconnecting");
		expect(hellos()).toBe(1);

		const joining = guest(false);
		joining.welcome(1);
		joining.apply(compactionFragments("snapshot").frames[0]);
		vi.advanceTimersByTime(30_000);
		expect(joining.snap()).toMatchObject({
			phase: "ended",
			endedReason: "timed out waiting for compaction fragments",
		});
	});

	it("resets an interrupted transfer when the connection drops", () => {
		const sent: GuestFrame[] = [];
		let socket: CollabSocket | undefined;
		vi.spyOn(CollabSocket.prototype, "send").mockImplementation(frame => {
			sent.push(frame);
		});
		vi.spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
			socket = this;
			this.onOpen?.();
		});
		const client = guestClient();
		clients.push(client);
		client.connect();
		expect(sent[0]).toMatchObject({ t: "hello", compactionFragments: true, historyCompactionFragments: true });
		const { entry, frames } = compactionFragments("snapshot");
		client.applyFrameForTest({ ...WELCOME, entryCount: 1 });
		client.applyFrameForTest(frames[0]);
		socket!.onClose?.("connection lost", true);
		expect(client.getSnapshot()).toMatchObject({ phase: "reconnecting", entries: [] });
		expect(client.getSnapshot().notices.map(notice => notice.message)).toEqual([
			"compaction transfer interrupted; reconnecting",
		]);
		socket!.onOpen?.();
		expect(sent[1]).toMatchObject({ t: "hello", compactionFragments: true });
		client.applyFrameForTest({ ...WELCOME, entryCount: 1 });
		for (const frame of frames) client.applyFrameForTest(frame);
		expect(client.getSnapshot()).toMatchObject({ phase: "live", entries: [entry] });

		client.applyFrameForTest(compactionFragments("live", "later").frames[0]);
		socket!.onClose?.("host gone", false);
		expect(client.getSnapshot()).toMatchObject({
			phase: "ended",
			endedReason: "compaction transfer interrupted: host gone",
		});
	});
});

it("retains a form until accepted and reports a rejected replay without queuing it", () => {
	const { client, apply, snap } = guest();
	const request = { reqId: 11, kind: "form" as const, title: "Questions", html: "<form></form>" };
	apply({ t: "ui-request", request });
	client.sendUiResponse(11, { fields: ["draft"] });
	expect(snap().uiRequest).toEqual(request);
	expect(snap().uiFormStatus).toBe("pending");
	apply({ t: "ui-request", request });
	expect(snap().uiFormStatus).toBe("rejected");
	client.sendUiResponse(11, { fields: ["corrected"] });
	expect(snap().uiFormStatus).toBe("pending");
	apply({ t: "ui-request-end", reqId: 11 });
	expect(snap().uiRequest).toBeNull();
	expect(snap().uiFormStatus).toBe("idle");
});

it("advertises forms on open and rejoin while accepting an old welcome and requests", () => {
	const { sent, open } = captureSent();
	const { client, apply, snap, welcome } = guest(true, [], true);
	client.sendAbort();
	open();
	welcome();
	apply({ t: "ui-request", request: { reqId: 10, kind: "editor", title: "Old host", prefill: "draft" } });
	expect(snap().uiRequest?.kind).toBe("editor");
	client.sendUiResponse(10, "answer");
	apply(REJOIN);
	const hellos = sent.filter(frame => frame.t === "hello");
	expect(hellos).toHaveLength(2);
	expect(
		hellos.every(
			frame =>
				frame.t === "hello" && frame.capabilities?.includes("form-v2") && !frame.capabilities?.includes("form"),
		),
	).toBe(true);
	expect(sent).toContainEqual({ t: "ui-response", reqId: 10, value: "answer" });
});

it("does not advertise forms by default on open or rejoin", () => {
	const { sent, open } = captureSent();
	const { client, apply, welcome } = guest();
	client.sendAbort();
	open();
	welcome();
	apply(REJOIN);
	const hellos = sent.filter(frame => frame.t === "hello");
	expect(hellos).toHaveLength(2);
	expect(hellos.every(frame => frame.t === "hello" && !frame.capabilities?.includes("form-v2"))).toBe(true);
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

it("rejoins instead of ending when a live replica's resync snapshot stalls", () => {
	vi.useFakeTimers();
	const { hellos } = captureSent();
	const { welcome, chunk, snap } = guest(true, [FIRST]);
	welcome(2);
	chunk([FIRST], false);
	vi.advanceTimersByTime(30_000);
	expect(hellos()).toBe(1);
	expect(snap()).toMatchObject({ phase: "reconnecting", entries: [FIRST] });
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

it("hides only collab join notices", () => {
	const { event, snap } = guest();
	const notice = (message: string, level: "info" | "warning" | "error" = "info", source?: string) =>
		event({ type: "notice", level, message, source });
	notice("Alex joined the collab session", "info", "collab");
	notice("Alex joined the collab session (read-only)", "info", "collab");
	expect(snap().notices).toEqual([]);
	notice("Alex left the collab session", "info", "collab");
	notice("Alex joined the collab session");
	notice("Deployment complete", "info", "other");
	notice("Alex joined the collab session", "warning", "collab");
	expect(snap().notices.map(({ level, message }) => ({ level, message }))).toEqual([
		{ level: "info", message: "Alex left the collab session" },
		{ level: "info", message: "Alex joined the collab session" },
		{ level: "info", message: "Deployment complete" },
		{ level: "warning", message: "Alex joined the collab session" },
	]);
});

it("rejoins at most three times, ignoring repeats while awaiting a welcome", () => {
	const { hellos, sent } = captureSent();
	const { apply, snap, welcome } = guest();
	for (let i = 1; i <= 3; i++) {
		apply(REJOIN);
		expect(sent[i - 1]).toMatchObject({ t: "hello", snapshot: { mode: "tail", maxBytes: TAIL_BYTES } });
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

describe("hello fallback for v3 hosts", () => {
	/** A client whose socket opens on connect(), recording every hello it sends. */
	function openedClient() {
		const sent: GuestFrame[] = [];
		vi.spyOn(CollabSocket.prototype, "send").mockImplementation(frame => {
			sent.push(frame);
		});
		vi.spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
			this.onOpen?.();
		});
		const client = guestClient();
		clients.push(client);
		client.connect();
		const hellos = () => sent.filter((frame): frame is Extract<GuestFrame, { t: "hello" }> => frame.t === "hello");
		return { client, hellos };
	}
	const refusal = (host: number) =>
		({ t: "error", message: `protocol mismatch: host speaks v${host}, guest sent v${COLLAB_PROTO}` }) as const;

	it("says hello again as v3 when a v3 host refuses v4, then joins", () => {
		const { client, hellos } = openedClient();
		client.applyFrameForTest(refusal(3));
		const [first, second] = hellos();
		expect(hellos()).toHaveLength(2);
		expect(first).toMatchObject({ proto: COLLAB_PROTO, name: "tester" });
		expect(second).toEqual({ ...first!, proto: 3 });
		expect(client.getSnapshot().phase).not.toBe("ended");
		client.applyFrameForTest({ ...WELCOME, proto: 3 } as HostFrame);
		expect(client.getSnapshot().phase).toBe("live");
	});

	it("ends on a refusal from a host version it does not fall back to", () => {
		const { client, hellos } = openedClient();
		client.applyFrameForTest(refusal(2));
		expect(hellos()).toHaveLength(1);
		expect(client.getSnapshot().endedReason).toContain("host speaks v2");
	});

	it("falls back once per connection", () => {
		const { client, hellos } = openedClient();
		client.applyFrameForTest(refusal(3));
		client.applyFrameForTest(refusal(3));
		expect(hellos()).toHaveLength(2);
		expect(client.getSnapshot().phase).toBe("ended");
	});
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

it("does not restore a settled replay after a multi-chunk welcome or resync", () => {
	const { welcome, chunk, apply, snap } = guest(false);
	for (let i = 0; i < 2; i++) {
		welcome(2);
		apply({ t: "ui-request", request: { reqId: i + 1, kind: "editor", title: "Ask" } });
		apply({ t: "ui-request-end", reqId: i + 1 });
		chunk([FIRST], false);
		chunk([SECOND]);
		expect(snap().uiRequest).toBeNull();
		expect(snap().entries).toEqual([FIRST, SECOND]);
	}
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

describe("GuestClient tail-first sessions", () => {
	const turn = (n: number): SessionEntry => message(`t${n}`, { role: "user", content: `Turn ${n}`, timestamp: n });
	const snapshotChunk = (entries: SessionEntry[]): HostFrame => ({ t: "snapshot-chunk", entries, final: true });

	function tailWelcome(entryCount: number, startId: string | null, hasEarlier: boolean): HostFrame {
		return {
			t: "welcome",
			proto: COLLAB_PROTO,
			header: WELCOME.header,
			state: STATE,
			agents: AGENTS,
			entryCount,
			history: { v: 1, startId, hasEarlier },
		};
	}

	interface Harness {
		client: GuestClient;
		sent: GuestFrame[];
		socket: () => CollabSocket;
	}

	/** A client whose socket never touches the network; tests drive its (re)connects and closes. */
	function harness(): Harness {
		const sent: GuestFrame[] = [];
		let socket: CollabSocket | null = null;
		vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		vi.spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
			socket = this;
		});
		vi.spyOn(CollabSocket.prototype, "close").mockImplementation(() => {});
		const client = guestClient();
		clients.push(client);
		client.connect();
		return {
			client,
			sent,
			socket: () => {
				if (socket === null) throw new Error("client never connected");
				return socket;
			},
		};
	}

	/** A live tail guest holding `t{first}..t{last}`, with earlier history on the host when `first > 0`. */
	function liveTail(first: number, last: number): Harness {
		const h = harness();
		h.socket().onOpen?.();
		const tail: SessionEntry[] = [];
		for (let n = first; n <= last; n++) tail.push(turn(n));
		h.client.applyFrameForTest(tailWelcome(tail.length, tail[0]?.id ?? null, first > 0));
		h.client.applyFrameForTest(snapshotChunk(tail));
		return h;
	}

	function requests<T extends "fetch-history" | "fetch-value">(
		sent: readonly GuestFrame[],
		t: T,
	): Extract<GuestFrame, { t: T }>[] {
		return sent.filter((frame): frame is Extract<GuestFrame, { t: T }> => frame.t === t);
	}

	const ids = (client: GuestClient) => client.getSnapshot().entries.map(entry => entry.id);

	afterEach(() => {
		vi.restoreAllMocks();
		vi.useRealTimers();
	});

	it("joins with a tail and pages back from the welcome's cursor", () => {
		const { client, sent, socket } = harness();
		socket().onOpen?.();
		expect(sent[0]).toMatchObject({ t: "hello", snapshot: { mode: "tail", maxBytes: TAIL_BYTES } });
		client.applyFrameForTest(tailWelcome(2, "t7", true));
		client.applyFrameForTest(snapshotChunk([turn(7), turn(8)]));

		client.fetchHistory();
		client.fetchHistory(); // one page in flight at a time
		expect(requests(sent, "fetch-history")).toMatchObject([{ before: "t7", maxBytes: PAGE_BYTES }]);
	});

	it("never asks an old host (no welcome.history) for history", () => {
		const { client, sent, socket } = harness();
		socket().onOpen?.();
		client.applyFrameForTest({ ...WELCOME, entryCount: 1 });
		client.applyFrameForTest(snapshotChunk([turn(0)]));
		expect(client.getSnapshot().history).toBeNull();

		client.fetchHistory();
		expect(requests(sent, "fetch-history")).toEqual([]);
	});

	it("assembles history fragments in page order alongside a live transfer", () => {
		const { client, sent } = liveTail(5, 6);
		const history = compactionFragments("snapshot");
		const live = compactionFragments("live", "live-transfer");
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(2)], final: false });
		client.applyFrameForTest({ ...history.frames[0], scope: "history", reqId });
		client.applyFrameForTest(live.frames[0]);
		for (const frame of history.frames.slice(1)) client.applyFrameForTest({ ...frame, scope: "history", reqId });
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(4)], final: true, hasEarlier: true });
		expect(ids(client)).toEqual(["t2", "compact", "t4", "t5", "t6"]);
		for (const frame of live.frames.slice(1)) client.applyFrameForTest(frame);
		expect(ids(client)).toEqual(["t2", "compact", "t4", "t5", "t6", "compact"]);
	});

	it("ignores late history fragments after a page timeout", () => {
		vi.useFakeTimers();
		const { client, sent } = liveTail(5, 6);
		const { frames } = compactionFragments("snapshot");
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ ...frames[0], scope: "history", reqId });
		vi.advanceTimersByTime(30_000);
		for (const frame of frames.slice(1)) client.applyFrameForTest({ ...frame, scope: "history", reqId });
		expect(ids(client)).toEqual(["t5", "t6"]);
		expect(client.getSnapshot().history?.error).toBe("timed out loading earlier messages");
		expect(client.getSnapshot().phase).toBe("live");
	});

	it("fails only the history request for malformed history fragments", () => {
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client, sent } = liveTail(5, 6);
		const { frames } = compactionFragments("snapshot");
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ ...frames[1], scope: "history", reqId });
		expect(client.getSnapshot().history).toMatchObject({
			loading: false,
			error: "failed to load history compaction",
		});
		client.applyFrameForTest({ t: "entry", entry: turn(7) });
		expect(client.getSnapshot().phase).toBe("live");
		expect(ids(client)).toEqual(["t5", "t6", "t7"]);
		client.fetchHistory();
		expect(requests(sent, "fetch-history")).toHaveLength(2);
	});

	it("drops a page whose compaction transfer is cut short by the next frame", () => {
		const { client, sent } = liveTail(5, 6);
		const { frames } = compactionFragments("snapshot");
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ ...frames[0], scope: "history", reqId });
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(4)], final: true, hasEarlier: true });
		expect(ids(client)).toEqual(["t5", "t6"]);
		expect(client.getSnapshot().history).toMatchObject({
			loading: false,
			error: "incomplete history compaction transfer",
		});
	});

	it("prepends a multi-frame page in one commit, dropping rows it repeats", () => {
		const { client, sent } = liveTail(5, 6);
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		const published = new Set<readonly SessionEntry[]>();
		client.subscribe(() => published.add(client.getSnapshot().entries));

		client.applyFrameForTest({ t: "history", reqId, entries: [turn(3), turn(4)], final: false });
		client.applyFrameForTest({ t: "entry", entry: turn(7) });
		client.applyFrameForTest({
			t: "history",
			reqId,
			entries: [turn(5)],
			final: true,
			startId: "t3",
			hasEarlier: true,
		});

		expect(ids(client)).toEqual(["t3", "t4", "t5", "t6", "t7"]);
		expect(client.getSnapshot().history).toEqual({ startId: "t3", hasEarlier: true, loading: false, error: null });
		expect(published.size).toBe(2); // the live entry, then the whole page
	});

	it("stops paging when a page adds nothing but claims more history", () => {
		const { client, sent } = liveTail(5, 6);
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(5)], final: true, hasEarlier: true });
		expect(client.getSnapshot().history).toMatchObject({
			loading: false,
			error: "the host sent no earlier messages",
		});
	});

	it("times out a stalled page, re-arming on each frame, and ignores its late reply", () => {
		vi.useFakeTimers();
		const { client, sent } = liveTail(5, 6);
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];

		vi.advanceTimersByTime(29_999);
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(4)], final: false });
		vi.advanceTimersByTime(29_999);
		expect(client.getSnapshot().history?.loading).toBe(true);
		vi.advanceTimersByTime(1);
		expect(client.getSnapshot().history).toMatchObject({
			loading: false,
			error: "timed out loading earlier messages",
		});

		client.applyFrameForTest({
			t: "history",
			reqId,
			entries: [turn(3)],
			final: true,
			startId: "t3",
			hasEarlier: true,
		});
		expect(ids(client)).toEqual(["t5", "t6"]);
	});

	it("re-joins for a fresh tail when the cursor went stale", async () => {
		const { client, sent } = liveTail(5, 6);
		const transcript = client.fetchTranscript("Sub1", 0);
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ t: "history", reqId, entries: [], final: true, error: "stale" });
		expect(sent.filter(frame => frame.t === "hello")).toHaveLength(2);
		expect(ids(client)).toEqual(["t5", "t6"]);

		const branch = message("b1", { role: "user", content: "other branch", timestamp: 9 });
		client.applyFrameForTest(tailWelcome(1, "b1", false));
		// The host's re-hello discarded this guest's queued transcript replies.
		expect(await transcript).toBeNull();
		client.applyFrameForTest(snapshotChunk([branch]));
		expect(client.getSnapshot().entries).toEqual([branch]);
		expect(client.getSnapshot().history).toEqual({ startId: "b1", hasEarlier: false, loading: false, error: null });
	});

	it("keeps the replica live when a stale-cursor rejoin is refused", () => {
		vi.useFakeTimers();
		const { client, sent } = liveTail(5, 6);
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ t: "history", reqId, entries: [], final: true, error: "stale" });
		client.applyFrameForTest({ t: "error", message: "Session transition in progress; join again when it completes" });
		vi.advanceTimersByTime(30_000);

		const snap = client.getSnapshot();
		expect(snap.phase).toBe("live");
		expect(ids(client)).toEqual(["t5", "t6"]);
		expect(snap.history).toMatchObject({ loading: false, error: "timed out reloading the latest messages" });
	});

	it("fails a pending page on close, and ignores it once a new welcome lands", () => {
		const { client, sent, socket } = liveTail(3, 5);
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		socket().onClose?.("network lost", true);
		expect(client.getSnapshot().history).toMatchObject({ loading: false, error: null });

		socket().onOpen?.();
		client.applyFrameForTest(tailWelcome(3, "t4", true));
		client.applyFrameForTest({
			t: "history",
			reqId,
			entries: [turn(2)],
			final: true,
			startId: "t2",
			hasEarlier: true,
		});
		client.applyFrameForTest(snapshotChunk([turn(4), turn(5), turn(6)]));
		expect(ids(client)).toEqual(["t4", "t5", "t6"]);
		expect(client.getSnapshot().history?.startId).toBe("t4");
	});

	it("survives a host outage whose retry backoff outlasts the welcome timeout", () => {
		// Each retry opens a socket the relay closes at once (no such room).
		vi.useFakeTimers();
		const { client, socket } = liveTail(3, 5);
		socket().onClose?.("room closed", true);
		for (const backoff of [1_000, 20_000, 35_000, 35_000]) {
			vi.advanceTimersByTime(backoff);
			socket().onConnecting?.();
			socket().onOpen?.();
			socket().onClose?.("no such room", true);
		}
		vi.advanceTimersByTime(60_000);
		expect(client.getSnapshot().phase).toBe("reconnecting");

		socket().onConnecting?.();
		socket().onOpen?.();
		client.applyFrameForTest(tailWelcome(1, "t5", true));
		client.applyFrameForTest(snapshotChunk([turn(5)]));
		expect(client.getSnapshot().phase).toBe("live");
	});

	it("ends a first join that no host welcomes within the timeout, however often the socket reopens", () => {
		vi.useFakeTimers();
		const { client, socket } = harness();
		for (let i = 0; i < 3; i++) {
			vi.advanceTimersByTime(9_000);
			socket().onOpen?.();
			socket().onClose?.("network lost", true);
		}
		vi.advanceTimersByTime(3_000);
		expect(client.getSnapshot()).toMatchObject({
			phase: "ended",
			endedReason: "timed out waiting for the host's welcome",
		});
	});

	const IMAGE: ImageContent = {
		type: "image",
		mimeType: "image/png",
		data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ",
	};
	const IMAGE_RECORD: CollabElided = {
		path: ["message", "content", 1],
		kind: "image",
		bytes: 120,
		hash: "img0",
		mimeType: "image/png",
	};
	const screenshot = (): SessionEntry => ({
		...message("u1", {
			role: "user",
			content: [
				{ type: "text", text: "the layout is broken" },
				{ type: "text", text: "[image image/png, 120B not sent]" },
			],
			timestamp: 1,
		}),
		collabElided: [IMAGE_RECORD],
	});

	/** A live guest holding the trimmed screenshot. */
	function screenshotGuest(): Harness {
		const h = harness();
		h.socket().onOpen?.();
		h.client.applyFrameForTest(tailWelcome(1, "u1", false));
		h.client.applyFrameForTest(snapshotChunk([screenshot()]));
		return h;
	}

	it("loads a trimmed value across slices and swaps the restored entry in", async () => {
		const { client, sent } = screenshotGuest();
		const json = JSON.stringify(IMAGE);
		const slice = Math.ceil(json.length / 3);
		const loading = client.loadFull("u1", IMAGE_RECORD);
		for (let i = 0; i < requests(sent, "fetch-value").length; i++) {
			const { reqId, offset } = requests(sent, "fetch-value")[i];
			const data = json.slice(offset, offset + slice);
			client.applyFrameForTest({
				t: "value",
				reqId,
				offset,
				data,
				total: json.length,
				final: offset + slice >= json.length,
			});
		}

		expect(requests(sent, "fetch-value").map(request => request.offset)).toEqual([0, slice, 2 * slice]);
		expect(await loading).toBeNull();
		const entry = client.getSnapshot().entries[0];
		expect(entry.type === "message" && entry.message.content).toEqual([
			{ type: "text", text: "the layout is broken" },
			IMAGE,
		]);
		expect(entry.collabElided).toBeUndefined();
	});

	it("reports a stale value and leaves the entry alone", async () => {
		const { client, sent } = screenshotGuest();
		const loading = client.loadFull("u1", IMAGE_RECORD);
		const { reqId } = requests(sent, "fetch-value")[0];
		client.applyFrameForTest({ t: "value", reqId, offset: 0, data: "", total: 0, final: true, error: "stale" });

		expect(await loading).toBe(STALE_VALUE_MESSAGE);
		expect(client.getSnapshot().entries[0]).toEqual(screenshot());
	});

	it("fails a value transfer at once when the connection drops", async () => {
		const { client, socket } = screenshotGuest();
		const loading = client.loadFull("u1", IMAGE_RECORD);
		socket().onClose?.("network lost", true);
		expect(await loading).toBe("connection lost; try again");
	});

	it("shows only the host's branch after loading a trimmed value, even when the replica holds other branches", async () => {
		const { client, sent, socket } = harness();
		socket().onOpen?.();
		const onBranch = { ...turn(2), parentId: "u1" };
		client.applyFrameForTest({ ...tailWelcome(2, "u1", false), leafId: "t2" } as HostFrame);
		client.applyFrameForTest(snapshotChunk([screenshot(), onBranch]));
		// The host moves to an earlier entry and continues from there: t2 is held but off the branch.
		client.applyFrameForTest({ t: "leaf", leafId: "u1" });
		client.applyFrameForTest({ t: "entry", entry: { ...turn(3), parentId: "u1" } });
		expect(ids(client)).toEqual(["u1", "t3"]);

		const json = JSON.stringify(IMAGE);
		const loading = client.loadFull("u1", IMAGE_RECORD);
		const { reqId } = requests(sent, "fetch-value")[0];
		client.applyFrameForTest({ t: "value", reqId, offset: 0, data: json, total: json.length, final: true });
		expect(await loading).toBeNull();
		expect(ids(client)).toEqual(["u1", "t3"]);
		expect(client.getSnapshot().entries[0].collabElided).toBeUndefined();
	});

	it("publishes a partial ancestry and extends it when a history page lands", () => {
		const { client, sent, socket } = harness();
		socket().onOpen?.();
		const first = { ...turn(1), parentId: "t0" };
		const last = { ...turn(2), parentId: "t1" };
		client.applyFrameForTest({ ...tailWelcome(2, "t1", true), leafId: "t2" } as HostFrame);
		client.applyFrameForTest(snapshotChunk([first, last]));
		expect(ids(client)).toEqual(["t1", "t2"]);
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(0)], final: true, hasEarlier: false });
		expect(ids(client)).toEqual(["t0", "t1", "t2"]);
	});

	it("rejoins when a history page leaves a gap in the active ancestry", () => {
		const { client, sent, socket } = harness();
		socket().onOpen?.();
		const first = { ...turn(2), parentId: "t1" };
		client.applyFrameForTest({ ...tailWelcome(1, "t2", true), leafId: "t2" } as HostFrame);
		client.applyFrameForTest(snapshotChunk([first]));
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(0)], final: true, hasEarlier: false });
		expect(sent.filter(frame => frame.t === "hello")).toHaveLength(2);
		expect(client.getSnapshot().phase).toBe("reconnecting");
		expect(ids(client)).toEqual(["t2"]);
		client.applyFrameForTest({ ...tailWelcome(1, "t0", false), leafId: "t0" } as HostFrame);
		client.applyFrameForTest(snapshotChunk([turn(0)]));
		expect(ids(client)).toEqual(["t0"]);
	});
});

describe("GuestClient reconnect and snapshot recovery", () => {
	const hello = (frames: readonly GuestFrame[]) => frames.filter(frame => frame.t === "hello").length;

	it("ends a session whose reconnect attempt never opens", () => {
		vi.useFakeTimers();
		const { socket } = captureSent();
		const { client, snap } = guest();
		client.sendAbort();
		socket().onClose?.("lost", true);
		expect(snap().phase).toBe("reconnecting");
		socket().onConnecting?.();
		vi.advanceTimersByTime(29_999);
		expect(snap().phase).toBe("reconnecting");
		vi.advanceTimersByTime(1);
		expect(snap()).toMatchObject({ phase: "ended", endedReason: "timed out waiting for the host's welcome" });
	});

	it("ends the session at once when the host refuses the hello of a reconnect", () => {
		const { socket } = captureSent();
		const { client, apply, snap } = guest();
		client.sendAbort();
		socket().onClose?.("lost", true);
		socket().onOpen?.();
		apply({ t: "error", message: "join rejected" });
		expect(snap()).toMatchObject({ phase: "ended", endedReason: "join rejected" });
	});

	it("ignores entries that arrive ahead of its connection's welcome", () => {
		const { socket } = captureSent();
		const { client, apply, snap, welcome, chunk } = guest(true, [FIRST]);
		client.sendAbort();
		socket().onClose?.("lost", true);
		socket().onOpen?.();
		apply({ t: "entry", entry: SECOND });
		chunk([SECOND]);
		expect(snap().entries).toEqual([FIRST]);
		welcome(1);
		chunk([SECOND]);
		expect(snap()).toMatchObject({ phase: "live", entries: [SECOND] });
	});

	it.each([
		["fewer", 2, [FIRST], true],
		["more", 1, [FIRST, SECOND], false],
	] as const)(
		"rejoins after a snapshot with %s entries than its welcome promised",
		(_name, promised, entries, final) => {
			vi.spyOn(console, "warn").mockImplementation(() => {});
			const { sent } = captureSent();
			const { welcome, chunk, snap } = guest(false);
			welcome(promised);
			chunk([...entries], final);
			expect(snap()).toMatchObject({ phase: "reconnecting", entries: [] });
			welcome(1);
			chunk([FIRST]);
			expect(snap()).toMatchObject({ phase: "live", entries: [FIRST] });
			expect(hello(sent)).toBe(1);
		},
	);

	it("counts a bounded welcome ask prefix as snapshot progress", () => {
		vi.useFakeTimers();
		const { welcome, apply, snap } = guest(false);
		welcome(1);
		for (let reqId = 0; reqId < 64; reqId++) {
			vi.advanceTimersByTime(29_999);
			apply({ t: "ui-request", request: { reqId, kind: "editor", title: "Pending" } });
			expect(snap().phase).not.toBe("ended");
		}
		vi.advanceTimersByTime(29_999);
		apply({ t: "ui-request", request: { reqId: 64, kind: "editor", title: "Extra" } });
		vi.advanceTimersByTime(1);
		expect(snap().endedReason).toBe("timed out waiting for the host's session snapshot");
	});
});

describe("GuestClient active branch", () => {
	const node = (id: string, parentId: string | null): SessionEntry => ({ ...userEntry(id), parentId });
	const welcomeAt = (entryCount: number, leafId: string | null): HostFrame => ({ ...WELCOME, entryCount, leafId });
	const ids = (client: GuestClient) => client.getSnapshot().entries.map(entry => entry.id);

	it("shows only the branch that ends at the host leaf and follows later leaf changes", () => {
		const { client, apply, chunk } = guest(false);
		apply(welcomeAt(3, "e2"));
		chunk([node("e1", null), node("e2", "e1"), node("e3", "e1")]);
		expect(ids(client)).toEqual(["e1", "e2"]);
		apply({ t: "leaf", leafId: "e3" });
		expect(ids(client)).toEqual(["e1", "e3"]);
		apply({ t: "leaf", leafId: null });
		expect(ids(client)).toEqual([]);
	});

	it.each([
		["a missing parent", [node("a", "gone")]],
		["a parent cycle", [node("a", "b"), node("b", "a")]],
	])("asks for a fresh snapshot when the snapshot's branch has %s", (_name, entries) => {
		const { hellos } = captureSent();
		const { client, apply, chunk } = guest(false);
		apply(welcomeAt(entries.length, "a"));
		chunk(entries);
		expect(client.getSnapshot()).toMatchObject({ phase: "reconnecting", entries: [] });
		expect(hellos()).toBe(1);
		apply(welcomeAt(1, "a"));
		chunk([node("a", null)]);
		expect(client.getSnapshot().phase).toBe("live");
		expect(ids(client)).toEqual(["a"]);
	});

	it("asks for a fresh snapshot when the host moves to an entry the replica does not hold", () => {
		const { hellos } = captureSent();
		const { client, apply, chunk } = guest(false);
		apply(welcomeAt(1, "a"));
		chunk([node("a", null)]);
		apply({ t: "leaf", leafId: "elsewhere" });
		expect(client.getSnapshot().phase).toBe("reconnecting");
		expect(ids(client)).toEqual(["a"]);
		expect(hellos()).toBe(1);
	});

	it("discards a leaf frame that arrives before the welcome", () => {
		const { hellos } = captureSent();
		const { client, apply, chunk } = guest(false);
		apply({ t: "leaf", leafId: "stale" });
		apply(welcomeAt(1, "a"));
		chunk([node("a", null)]);
		expect(client.getSnapshot().phase).toBe("live");
		expect(ids(client)).toEqual(["a"]);
		expect(hellos()).toBe(0);
	});
});

it("reports a running command as possibly run when the connection drops", () => {
	const { socket } = captureSent();
	const { client, snap } = guest();
	client.sendCommand("/compact");
	expect(snap().command?.status).toBe("running");
	socket().onClose?.("link lost", true);
	expect(snap().command).toMatchObject({ status: "error" });
	expect(snap().command?.output).toContain("may still have run");
});

it("advertises commands, runs one, and ignores stale results", () => {
	const { sent } = captureSent();
	const { client, apply, snap, welcome } = guest();
	const commands = [{ name: "compact", source: "builtin" }] as const;
	apply({ t: "commands", commands: [...commands] });
	expect(snap().commands).toEqual([...commands]);
	client.sendCommand("/compact");
	const frame = sent[0] as Extract<GuestFrame, { t: "command" }>;
	expect(frame).toMatchObject({ t: "command", text: "/compact" });
	apply({ t: "command-result", reqId: frame.reqId + 1, output: "stale" });
	expect(snap().command?.status).toBe("running");
	apply({ t: "command-result", reqId: frame.reqId, output: "done" });
	expect(snap().command).toMatchObject({ status: "done", output: "done" });
	client.dismissCommand();
	expect(snap().command).toBeNull();
	welcome();
	expect(snap().commands).toBeNull();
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
