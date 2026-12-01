import { afterEach, describe, expect, it, vi } from "bun:test";
import type {
	AgentSnapshot,
	AssistantMessage,
	CollabCommand,
	CollabElided,
	GuestFrame,
	HostFrame,
	ImageContent,
	SessionEntry,
	SessionState,
	SubagentProgressPayload,
} from "@oh-my-pi/pi-wire";
import { GuestClient, PAGE_BYTES, STALE_VALUE_MESSAGE, TAIL_BYTES } from "../src/lib/client";
import { COLLAB_PROTO, encodeBase64Url, packEnvelope } from "../src/lib/link";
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
	const welcome = (entryCount = 0, readOnly?: boolean) => apply({ ...WELCOME, entryCount, readOnly });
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

function welcomeFrame(entryCount = 0, readOnly?: boolean, rewind?: true, leafId?: string | null): HostFrame {
	return {
		t: "welcome",
		proto: COLLAB_PROTO,
		header: HEADER,
		state: STATE,
		agents: AGENTS,
		entryCount,
		readOnly,
		rewind,
		leafId,
	};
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
	const reply = textMessage("hello");
	const live = message("reply", reply);
	welcome(2, true);
	chunk([FIRST], false);
	event({ type: "message_end", message: reply });
	entry(live);
	expect(snap()).toMatchObject({ entries: [FIRST], loading: { received: 1, total: 2 }, readOnly: true });
	chunk([SECOND]);
	expect(snap()).toMatchObject({ phase: "live", entries: [FIRST, SECOND, live], loading: null, stream: null, streamDone: false });
});

const LINK = `roomroomroom1234#${encodeBase64Url(new Uint8Array(32))}`;
const HEADER = WELCOME.header;
const snapshotChunk = (entries: SessionEntry[], final = true): HostFrame => ({ t: "snapshot-chunk", entries, final });
const messageEntry = message;
const assistantMessage = (text: string): AssistantMessage => assistant([{ type: "text", text }]);

function liveClient(entries: SessionEntry[] = []): GuestClient {
	const client = new GuestClient(LINK, "tester");
	client.applyFrameForTest(welcomeFrame(entries.length));
	if (entries.length > 0) client.applyFrameForTest(snapshotChunk(entries));
	return client;
}
function compactionFragments(scope: "snapshot" | "live") {
	const entry: SessionEntry = {
		type: "compaction",
		id: "compact",
		parentId: null,
		timestamp: "2026-06-12T00:00:01Z",
		summary: "archive 😀\n".repeat(120_000),
		firstKeptEntryId: "first",
		tokensBefore: 123,
	};
	const json = JSON.stringify(entry);
	const size = 64 * 1024;
	const parts = Math.ceil(json.length / size);
	const frames: Extract<HostFrame, { t: "compaction-fragment" }>[] = Array.from({ length: parts }, (_, part) => ({
		t: "compaction-fragment",
		transferId: "transfer",
		scope,
		entryId: entry.id,
		part,
		parts,
		byteLength: new TextEncoder().encode(json).byteLength,
		data: json.slice(part * size, (part + 1) * size),
	}));
	return { entry, frames };
}

describe("GuestClient frame apply", () => {
	it("discards pre-welcome traffic covered by the snapshot", () => {
		const client = new GuestClient(LINK, "tester");
		const { frames } = compactionFragments("live");
		const snapshot = messageEntry("snapshot", { role: "user", content: "snapshot", timestamp: 1 });
		client.applyFrameForTest(frames[0]);
		client.applyFrameForTest({ t: "entry", entry: snapshot });
		client.applyFrameForTest({ t: "leaf", leafId: "stale" });
		client.applyFrameForTest(welcomeFrame(1, false, true, "snapshot"));
		client.applyFrameForTest(snapshotChunk([snapshot]));
		for (const frame of frames.slice(1)) client.applyFrameForTest(frame);
		expect(client.getSnapshot().entries).toEqual([snapshot]);
		expect(client.getSnapshot().phase).toBe("live");
		client.close();
	});

	it("does not send a frame sealed across an intentional close", async () => {
		const nativeWebSocket = globalThis.WebSocket;
		const sockets: TestWebSocket[] = [];
		class TestWebSocket {
			static readonly OPEN = 1;
			readyState = 1;
			binaryType = "";
			onopen: (() => void) | null = null;
			onclose: ((event: CloseEvent) => void) | null = null;
			onmessage: ((event: MessageEvent) => void) | null = null;
			onerror: (() => void) | null = null;
			sent: unknown[] = [];
			constructor(_url: string) {
				sockets.push(this);
			}
			send(data: unknown): void {
				this.sent.push(data);
			}
			close(): void {}
		}
		Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: TestWebSocket });
		const started = Promise.withResolvers<void>();
		const encrypted = Promise.withResolvers<ArrayBuffer>();
		const encryptSpy = vi.spyOn(crypto.subtle, "encrypt").mockImplementation(() => {
			started.resolve();
			return encrypted.promise;
		});
		try {
			const socket = new CollabSocket({ wsUrl: "wss://example.test", role: "guest", key: {} as CryptoKey });
			socket.connect();
			socket.send({ t: "prompt", text: "old" });
			await started.promise;
			socket.close();
			socket.connect();
			encrypted.resolve(new ArrayBuffer(16));
			await Promise.resolve();
			await Promise.resolve();
			await Promise.resolve();
			expect(sockets[1].sent).toEqual([]);
			socket.close();
		} finally {
			encryptSpy.mockRestore();
			Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: nativeWebSocket });
		}
	});

	it("times out a reconnect that never opens", () => {
		vi.useFakeTimers();
		let socket: CollabSocket | undefined;
		const connectSpy = vi.spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
			socket = this;
			this.onOpen?.();
		});
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation(() => {});
		try {
			const client = new GuestClient(LINK, "tester");
			client.connect();
			client.applyFrameForTest(welcomeFrame());
			socket!.onClose?.("lost", true);
			socket!.onConnecting?.();
			vi.advanceTimersByTime(30_000);
			expect(client.getSnapshot().phase).toBe("ended");
			expect(client.getSnapshot().endedReason).toContain("welcome");
		} finally {
			connectSpy.mockRestore();
			sendSpy.mockRestore();
			vi.useRealTimers();
		}
	});

	it("rejoins after missing or cyclic snapshot ancestry and accepts a valid snapshot", () => {
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation(() => {});
		const first = messageEntry("first", { role: "user", content: "hi", timestamp: 1 });
		for (const [leaf, entry] of [
			["missing", first],
			["first", { ...first, parentId: "first" }],
		] as const) {
			const client = new GuestClient(LINK, "tester");
			client.applyFrameForTest(welcomeFrame(1, false, true, leaf));
			client.applyFrameForTest(snapshotChunk([entry]));
			expect(client.getSnapshot().phase).toBe("reconnecting");
			expect(client.getSnapshot().entries).toEqual([]);
			client.applyFrameForTest(welcomeFrame(1, false, true, "first"));
			client.applyFrameForTest(snapshotChunk([first]));
			expect(client.getSnapshot().phase).toBe("live");
			expect(client.getSnapshot().entries).toEqual([first]);
			client.close();
		}
		expect(sendSpy.mock.calls.filter(([frame]) => frame.t === "hello")).toHaveLength(2);
	});

	it("buffers snapshot chunks and live entries between fragments", () => {
		const { entry, frames } = compactionFragments("snapshot");
		const next = messageEntry("next", { role: "user", content: "next", timestamp: 1 });
		const live = messageEntry("live", { role: "user", content: "live", timestamp: 2 });
		const client = new GuestClient(LINK, "tester");
		client.applyFrameForTest(welcomeFrame(2));
		client.applyFrameForTest(frames[0]);
		client.applyFrameForTest(snapshotChunk([next]));
		client.applyFrameForTest({ t: "entry", entry: live });
		expect(client.getSnapshot().entries).toEqual([]);
		for (const frame of frames.slice(1)) client.applyFrameForTest(frame);
		expect(client.getSnapshot().entries).toEqual([entry, next, live]);
		client.close();
	});

	it("does not close a new socket when an old frame fails to decrypt", async () => {
		vi.useFakeTimers();
		const nativeWebSocket = globalThis.WebSocket;
		const sockets: TestWebSocket[] = [];
		class TestWebSocket {
			static readonly OPEN = 1;
			readyState = 1;
			binaryType = "";
			onopen: (() => void) | null = null;
			onclose: ((event: CloseEvent) => void) | null = null;
			onmessage: ((event: MessageEvent) => void) | null = null;
			onerror: (() => void) | null = null;
			closed = false;
			constructor(_url: string) {
				sockets.push(this);
			}
			send(_data: unknown): void {}
			close(): void {
				this.closed = true;
			}
		}
		Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: TestWebSocket });
		try {
			const key = Promise.withResolvers<CryptoKey>();
			const socket = new CollabSocket({ wsUrl: "wss://example.test", role: "guest", key: key.promise });
			const closes: string[] = [];
			socket.onClose = reason => closes.push(reason);
			socket.connect();
			sockets[0].onmessage?.({ data: packEnvelope(0, new Uint8Array([1])) } as MessageEvent);
			await Promise.resolve();
			sockets[0].onclose?.({ code: 1006, reason: "lost" } as CloseEvent);
			vi.advanceTimersByTime(2_000);
			expect(sockets).toHaveLength(2);
			key.reject(new Error("old key failed"));
			await Promise.resolve();
			await Promise.resolve();
			await Promise.resolve();
			expect(sockets[1].closed).toBe(false);
			expect(closes).toEqual(["lost"]);
			socket.close();
		} finally {
			Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: nativeWebSocket });
			vi.useRealTimers();
		}
	});

	it("handles a rejected or unanswered hello after reconnect", () => {
		vi.useFakeTimers();
		let socket: CollabSocket | undefined;
		const connectSpy = vi.spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
			socket = this;
			this.onOpen?.();
		});
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation(() => {});
		try {
			const rejected = new GuestClient(LINK, "tester");
			rejected.connect();
			rejected.applyFrameForTest(welcomeFrame());
			socket!.onClose?.("lost", true);
			socket!.onOpen?.();
			rejected.applyFrameForTest({ t: "error", message: "join rejected" });
			expect(rejected.getSnapshot().phase).toBe("ended");
			expect(rejected.getSnapshot().endedReason).toBe("join rejected");

			const unanswered = new GuestClient(LINK, "tester");
			unanswered.connect();
			unanswered.applyFrameForTest(welcomeFrame());
			socket!.onClose?.("lost", true);
			socket!.onOpen?.();
			vi.advanceTimersByTime(30_000);
			expect(unanswered.getSnapshot().phase).toBe("reconnecting");
			vi.advanceTimersByTime(90_000);
			expect(unanswered.getSnapshot().phase).toBe("ended");
			expect(unanswered.getSnapshot().endedReason).toContain("welcome");
		} finally {
			connectSpy.mockRestore();
			sendSpy.mockRestore();
			vi.useRealTimers();
		}
	});

	it("rejoins after early final and overflowing snapshot chunks", () => {
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation(() => {});
		const entry = messageEntry("first", { role: "user", content: "first", timestamp: 1 });
		for (const [count, chunk] of [
			[2, snapshotChunk([entry])],
			[1, snapshotChunk([entry, entry], false)],
		] as const) {
			const client = new GuestClient(LINK, "tester");
			client.applyFrameForTest(welcomeFrame(count));
			client.applyFrameForTest(chunk);
			expect(client.getSnapshot().phase).toBe("reconnecting");
			expect(client.getSnapshot().entries).toEqual([]);
			client.applyFrameForTest(welcomeFrame(1));
			client.applyFrameForTest(snapshotChunk([entry]));
			expect(client.getSnapshot().phase).toBe("live");
			expect(client.getSnapshot().entries).toEqual([entry]);
			client.close();
		}
		expect(sendSpy.mock.calls.filter(([frame]) => frame.t === "hello")).toHaveLength(2);
	});

	it("advertises fragment support and resets an interrupted transfer on reconnect", () => {
		const sent: GuestFrame[] = [];
		let socket: CollabSocket | undefined;
		const connectSpy = vi.spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
			socket = this;
			this.onOpen?.();
		});
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation(frame => {
			sent.push(frame);
		});
		try {
			const client = new GuestClient(LINK, "tester");
			client.connect();
			expect(sent[0]).toMatchObject({ t: "hello", compactionFragments: true });
			const { entry, frames } = compactionFragments("snapshot");
			client.applyFrameForTest(welcomeFrame(1));
			client.applyFrameForTest(frames[0]);
			socket!.onClose?.("connection lost", true);
			expect(client.getSnapshot().phase).toBe("reconnecting");
			expect(client.getSnapshot().entries).toEqual([]);
			socket!.onOpen?.();
			expect(sent[1]).toMatchObject({ t: "hello", compactionFragments: true });
			client.applyFrameForTest(welcomeFrame(1));
			for (const frame of frames) client.applyFrameForTest(frame);
			expect(client.getSnapshot().entries).toEqual([entry]);
			client.close();
		} finally {
			connectSpy.mockRestore();
			sendSpy.mockRestore();
		}
	});

	it("assembles an oversized snapshot entry without advancing the logical count early", () => {
		const { entry, frames } = compactionFragments("snapshot");
		const client = new GuestClient(LINK, "tester");
		client.applyFrameForTest(welcomeFrame(2));
		for (const frame of frames.slice(0, -1)) client.applyFrameForTest(frame);
		expect(client.getSnapshot().entries).toEqual([]);
		expect(client.getSnapshot().loading).toEqual({ received: 0, total: 2 });
		client.applyFrameForTest(frames[frames.length - 1]);
		expect(client.getSnapshot().loading).toEqual({ received: 1, total: 2 });
		const next = messageEntry("next", { role: "user", content: "next", timestamp: 1 });
		client.applyFrameForTest(snapshotChunk([next]));
		expect(client.getSnapshot().entries).toEqual([entry, next]);
		client.close();
	});

	it("assembles a live entry before later entries", () => {
		const { entry, frames } = compactionFragments("live");
		const client = liveClient();
		for (const frame of frames.slice(0, -1)) client.applyFrameForTest(frame);
		expect(client.getSnapshot().entries).toEqual([]);
		client.applyFrameForTest(frames[frames.length - 1]);
		const next = messageEntry("next", { role: "user", content: "next", timestamp: 1 });
		client.applyFrameForTest({ t: "entry", entry: next });
		expect(client.getSnapshot().entries).toEqual([entry, next]);
		client.close();
	});

	it("rejoins after malformed transfers without applying them", () => {
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation(() => {});
		const { entry, frames } = compactionFragments("live");
		const client = liveClient();
		client.applyFrameForTest(frames[1]);
		expect(client.getSnapshot().phase).toBe("reconnecting");
		expect(client.getSnapshot().entries).toEqual([]);
		expect(sendSpy.mock.calls.filter(([frame]) => frame.t === "hello")).toHaveLength(1);
		client.applyFrameForTest(welcomeFrame(1));
		client.applyFrameForTest(snapshotChunk([entry]));
		expect(client.getSnapshot().phase).toBe("live");
		expect(client.getSnapshot().entries).toEqual([entry]);
		client.close();
	});

	it("buffers interleaved entries and transfers in arrival order", () => {
		const first = compactionFragments("live");
		const second = compactionFragments("live");
		const next = messageEntry("next", { role: "user", content: "next", timestamp: 1 });
		const client = liveClient();
		client.applyFrameForTest(first.frames[0]);
		client.applyFrameForTest({ t: "entry", entry: next });
		const secondFrames = second.frames.map(frame => ({ ...frame, transferId: "second" }));
		for (const frame of secondFrames) client.applyFrameForTest(frame);
		expect(client.getSnapshot().entries).toEqual([]);
		for (const frame of first.frames.slice(1)) client.applyFrameForTest(frame);
		expect(client.getSnapshot().entries).toEqual([first.entry, next, second.entry]);
		client.close();
	});

	it("discards an incomplete transfer on a fresh welcome", () => {
		const { entry, frames } = compactionFragments("snapshot");
		const client = new GuestClient(LINK, "tester");
		client.applyFrameForTest(welcomeFrame(1));
		client.applyFrameForTest(frames[0]);
		client.applyFrameForTest(welcomeFrame(1));
		for (const frame of frames) client.applyFrameForTest(frame);
		expect(client.getSnapshot().entries).toEqual([entry]);
		expect(client.getSnapshot().phase).toBe("live");
		client.close();
	});

	it("times out an incomplete live transfer and extends the timeout on progress", () => {
		vi.useFakeTimers();
		try {
			const { frames } = compactionFragments("live");
			const client = liveClient();
			client.applyFrameForTest(frames[0]);
			vi.advanceTimersByTime(29_999);
			client.applyFrameForTest(frames[1]);
			vi.advanceTimersByTime(29_999);
			expect(client.getSnapshot().phase).toBe("live");
			vi.advanceTimersByTime(1);
			expect(client.getSnapshot().phase).toBe("reconnecting");
			expect(client.getSnapshot().entries).toEqual([]);
			client.applyFrameForTest(welcomeFrame());
			expect(client.getSnapshot().phase).toBe("live");
			client.close();
		} finally {
			vi.useRealTimers();
		}
	});

	it("throws on an invalid link", () => {
		expect(() => new GuestClient("not a link", "tester")).toThrow();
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
	expect(hellos.every(frame => frame.t === "hello" && frame.capabilities?.includes("form-v2") &&
		!frame.capabilities?.includes("form"))).toBe(true);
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

describe("GuestClient branch and frame handling", () => {
	it("publishes only the branch leading to the host leaf and follows later leaf changes", () => {
		const first = { ...messageEntry("e1", { role: "user", content: "first", timestamp: 1 }), parentId: null };
		const active = { ...messageEntry("e2", assistantMessage("answer")), parentId: "e1" };
		const sibling = { ...messageEntry("e3", { role: "user", content: "sibling", timestamp: 3 }), parentId: "e1" };
		const client = new GuestClient(LINK, "tester");
		client.applyFrameForTest(welcomeFrame(3, false, true, "e2"));
		client.applyFrameForTest(snapshotChunk([first, active, sibling]));
		expect(client.getSnapshot().entries.map(entry => entry.id)).toEqual(["e1", "e2"]);

		client.applyFrameForTest({ t: "leaf", leafId: "e3" });
		expect(client.getSnapshot().entries.map(entry => entry.id)).toEqual(["e1", "e3"]);
	});

	it("sends rewind and resolves the host-provided text and images", async () => {
		const sent: GuestFrame[] = [];
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		try {
			const client = new GuestClient(LINK, "tester");
			client.applyFrameForTest(welcomeFrame(0, false, true));
			const result = client.sendRewind("prompt-1");
			const request = sent[0] as Extract<GuestFrame, { t: "rewind" }>;
			expect(request).toMatchObject({ t: "rewind", entryId: "prompt-1" });
			const image: ImageContent = { type: "image", data: "aGk=", mimeType: "image/png" };
			client.applyFrameForTest({
				t: "rewind-result",
				reqId: request.reqId,
				draft: "unfinished",
				images: [image],
				replaceDraft: true,
			});
			await expect(result).resolves.toEqual({ draft: "unfinished", images: [image], replaceDraft: true });
		} finally {
			sendSpy.mockRestore();
		}
	});

	it("sends rewind to an assistant entry and leaves the draft alone when the host does not replace it", async () => {
		const sent: GuestFrame[] = [];
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		try {
			const client = new GuestClient(LINK, "tester");
			client.applyFrameForTest(welcomeFrame(0, false, true));
			const result = client.sendRewind("tool-result-2");
			const request = sent[0] as Extract<GuestFrame, { t: "rewind" }>;
			expect(request).toMatchObject({ t: "rewind", entryId: "tool-result-2" });
			client.applyFrameForTest({ t: "rewind-result", reqId: request.reqId, replaceDraft: false });
			await expect(result).resolves.toEqual({ draft: undefined, images: undefined, replaceDraft: false });
		} finally {
			sendSpy.mockRestore();
		}
	});

	it("rejects rewind when the host does not advertise writable rewind support", async () => {
		const client = liveClient();
		await expect(client.sendRewind("prompt-1")).rejects.toThrow("does not support rewind");
	});

	it("times out stalled snapshot chunks and resets the clock on progress", () => {
		vi.useFakeTimers();
		try {
			const firstEntry = messageEntry("e1", { role: "user", content: "hi", timestamp: 1 });
			const client = new GuestClient(LINK, "tester");
			client.applyFrameForTest(welcomeFrame(2));
			expect(client.getSnapshot().phase).toBe("connecting");
			vi.advanceTimersByTime(29_999);
			client.applyFrameForTest(snapshotChunk([firstEntry], false));
			vi.advanceTimersByTime(29_999);
			expect(client.getSnapshot().phase).toBe("connecting");
			vi.advanceTimersByTime(1);
			expect(client.getSnapshot().endedReason).toBe("timed out waiting for the host's session snapshot");


			const completeClient = new GuestClient(LINK, "tester");
			completeClient.applyFrameForTest(welcomeFrame(1));
			completeClient.applyFrameForTest(snapshotChunk([firstEntry]));
			vi.advanceTimersByTime(30_000);
			expect(completeClient.getSnapshot().phase).toBe("live");
			expect(completeClient.getSnapshot().entries).toEqual([firstEntry]);
		} finally {
			vi.useRealTimers();
		}
	});

	it("counts a bounded welcome ask prefix as snapshot progress", () => {
		vi.useFakeTimers();
		try {
			const client = new GuestClient(LINK, "tester");
			client.applyFrameForTest(welcomeFrame(1));
			for (let i = 0; i < 64; i++) {
				vi.advanceTimersByTime(29_999);
				client.applyFrameForTest({ t: "ui-request", request: { reqId: i, kind: "editor", title: "Pending" } });
				expect(client.getSnapshot().phase).not.toBe("ended");
			}
			vi.advanceTimersByTime(29_999);
			client.applyFrameForTest({ t: "ui-request", request: { reqId: 64, kind: "editor", title: "Extra" } });
			vi.advanceTimersByTime(1);
			expect(client.getSnapshot().endedReason).toBe("timed out waiting for the host's session snapshot");
		} finally {
			vi.useRealTimers();
		}
	});

	it("keeps the transcript on screen through a resync and swaps it in on the final chunk", () => {
		const e1 = messageEntry("e1", { role: "user", content: "hi", timestamp: 1 });
		const e2 = messageEntry("e2", { role: "user", content: "again", timestamp: 2 });
		const client = liveClient([e1]);

		client.applyFrameForTest(welcomeFrame(2));
		client.applyFrameForTest(snapshotChunk([e1], false));
		expect(client.getSnapshot().entries).toEqual([e1]);
		expect(client.getSnapshot().loading).toEqual({ received: 1, total: 2 });

		client.applyFrameForTest(snapshotChunk([e2]));
		expect(client.getSnapshot().entries).toEqual([e1, e2]);
		expect(client.getSnapshot().loading).toBeNull();
		expect(client.getSnapshot().phase).toBe("live");
	});

	it("publishes live entries that arrive mid-snapshot after the snapshot, not inside it", () => {
		const e1 = messageEntry("e1", { role: "user", content: "one", timestamp: 1 });
		const e2 = messageEntry("e2", { role: "user", content: "two", timestamp: 2 });
		const live = messageEntry("live", { role: "user", content: "live", timestamp: 3 });
		const client = new GuestClient(LINK, "tester");

		client.applyFrameForTest(welcomeFrame(2));
		client.applyFrameForTest(snapshotChunk([e1], false));
		client.applyFrameForTest({ t: "entry", entry: live });
		expect(client.getSnapshot().entries).toEqual([]);
		expect(client.getSnapshot().loading).toEqual({ received: 1, total: 2 });

		client.applyFrameForTest(snapshotChunk([e2]));
		expect(client.getSnapshot().entries).toEqual([e1, e2, live]);
	});

	it("drops the finished stream ghost when its entry lands mid-snapshot", () => {
		const e1 = messageEntry("e1", { role: "user", content: "one", timestamp: 1 });
		const e2 = messageEntry("e2", { role: "user", content: "two", timestamp: 2 });
		const message = assistantMessage("hello");
		const client = new GuestClient(LINK, "tester");

		client.applyFrameForTest(welcomeFrame(2));
		client.applyFrameForTest(snapshotChunk([e1], false));
		client.applyFrameForTest({ t: "event", event: { type: "message_end", message } });
		client.applyFrameForTest({ t: "entry", entry: messageEntry("a1", message) });
		client.applyFrameForTest(snapshotChunk([e2]));

		const snap = client.getSnapshot();
		expect(snap.entries).toEqual([e1, e2, messageEntry("a1", message)]);
		expect(snap.stream).toBeNull();
		expect(snap.streamDone).toBe(false);
	});

	it("completes the snapshot once every promised entry arrived, even without a final chunk", () => {
		const e1 = messageEntry("e1", { role: "user", content: "one", timestamp: 1 });
		const e2 = messageEntry("e2", { role: "user", content: "two", timestamp: 2 });
		const client = new GuestClient(LINK, "tester");

		client.applyFrameForTest(welcomeFrame(2));
		client.applyFrameForTest(snapshotChunk([e1, e2], false));
		expect(client.getSnapshot().phase).toBe("live");
		expect(client.getSnapshot().entries).toEqual([e1, e2]);
		expect(client.getSnapshot().loading).toBeNull();
	});

	it("message_update sets the stream ghost (synthesizing a missed start)", () => {
		const client = liveClient();
		const partial = assistantMessage("hel");
		client.applyFrameForTest({ t: "event", event: { type: "message_update", message: partial } });
		const snap = client.getSnapshot();
		expect(snap.stream).toEqual(partial);
		expect(snap.streamDone).toBe(false);
	});

	it("message_end keeps the ghost until the matching entry lands", () => {
		const client = liveClient();
		const message = assistantMessage("hello");
		client.applyFrameForTest({ t: "event", event: { type: "message_update", message } });
		client.applyFrameForTest({ t: "event", event: { type: "message_end", message } });
		let snap = client.getSnapshot();
		expect(snap.streamDone).toBe(true);
		expect(snap.stream).toEqual(message);

		client.applyFrameForTest({ t: "entry", entry: messageEntry("e2", message) });
		snap = client.getSnapshot();
		expect(snap.stream).toBeNull();
		expect(snap.streamDone).toBe(false);
		expect(snap.entries).toHaveLength(1);
	});

	it("tool start/update/end maintains activeTools", () => {
		const client = liveClient();
		client.applyFrameForTest({
			t: "event",
			event: {
				type: "tool_execution_start",
				toolCallId: "tc1",
				toolName: "bash",
				args: { command: "ls" },
				intent: "Listing",
			},
		});
		let tool = client.getSnapshot().activeTools.get("tc1");
		expect(tool?.toolName).toBe("bash");
		expect(tool?.intent).toBe("Listing");

		client.applyFrameForTest({
			t: "event",
			event: {
				type: "tool_execution_update",
				toolCallId: "tc1",
				toolName: "bash",
				args: { command: "ls" },
				partialResult: "src",
			},
		});
		tool = client.getSnapshot().activeTools.get("tc1");
		expect(tool?.partialResult).toBe("src");

		client.applyFrameForTest({
			t: "event",
			event: { type: "tool_execution_end", toolCallId: "tc1", toolName: "bash", result: "src\ntest" },
		});
		expect(client.getSnapshot().activeTools.size).toBe(0);
	});

	it("agent_start/agent_end and state reconcile the working flag", () => {
		const client = liveClient();
		client.applyFrameForTest({ t: "event", event: { type: "agent_start" } });
		expect(client.getSnapshot().working).toBe(true);
		client.applyFrameForTest({ t: "state", state: { ...STATE, isStreaming: false } });
		expect(client.getSnapshot().working).toBe(false);
	});
	it("a state frame recovers a stuck-idle guest when agent_start was dropped", () => {
		// The host begins streaming mid-turn, but the matching `agent_start`
		// never arrived (e.g. dropped on a reconnect). Before the fix nothing
		// set `working` true except `agent_start`, so the guest stayed idle.
		const client = liveClient();
		expect(client.getSnapshot().working).toBe(false);
		client.applyFrameForTest({ t: "state", state: { ...STATE, isStreaming: true } });
		expect(client.getSnapshot().working).toBe(true);
	});

	it("an idle state frame clears a pinned tool card when tool_execution_end was dropped", () => {
		// Host reports idle, but the matching `tool_execution_end` was dropped,
		// leaving a stuck tool card. The authoritative idle signal must clear it.
		const client = liveClient();
		client.applyFrameForTest({
			t: "event",
			event: {
				type: "tool_execution_start",
				toolCallId: "tc1",
				toolName: "bash",
				args: { command: "ls" },
				intent: "Listing",
			},
		});
		expect(client.getSnapshot().activeTools.size).toBe(1);
		client.applyFrameForTest({ t: "state", state: { ...STATE, isStreaming: false } });
		expect(client.getSnapshot().activeTools.size).toBe(0);
	});

	it("bus progress frames update the progress map", () => {
		const client = liveClient();
		const payload: SubagentProgressPayload = {
			index: 0,
			agent: "task",
			task: "do things",
			progress: {
				index: 0,
				id: "Sub1",
				agent: "task",
				status: "running",
				task: "do things",
				recentTools: [],
				recentOutput: [],
				toolCount: 1,
				requests: 1,
				tokens: 100,
				cost: 0.01,
				durationMs: 1000,
			},
		};
		client.applyFrameForTest({ t: "bus", channel: "task:subagent:progress", data: payload });
		expect(client.getSnapshot().progress.get("Sub1")).toEqual(payload);
	});

	it("publishes streaming frames once per animation frame and flushes them with the next immediate frame", () => {
		vi.useFakeTimers();
		try {
			const client = liveClient();
			let commits = 0;
			client.subscribe(() => commits++);
			for (const text of ["a", "ab", "abc"]) {
				client.applyFrameForTest(
					{ t: "event", event: { type: "message_update", message: assistantMessage(text) } },
					{ flush: false },
				);
			}
			expect(commits).toBe(0);
			expect(client.getSnapshot().stream).toBeNull();

			vi.advanceTimersByTime(16);
			expect(commits).toBe(1);
			expect(client.getSnapshot().stream).toEqual(assistantMessage("abc"));

			client.applyFrameForTest(
				{ t: "event", event: { type: "message_update", message: assistantMessage("abcd") } },
				{ flush: false },
			);
			client.applyFrameForTest({ t: "state", state: { ...STATE, isStreaming: true } }, { flush: false });
			expect(commits).toBe(2);
			expect(client.getSnapshot().stream).toEqual(assistantMessage("abcd"));
			vi.advanceTimersByTime(16);
			expect(commits).toBe(2);
		} finally {
			vi.useRealTimers();
		}
	});

	it("prunes subagent progress once the host stops listing the agent", () => {
		const client = liveClient();
		const payload = (id: string): SubagentProgressPayload => ({
			index: 0,
			agent: "task",
			task: "t",
			progress: {
				index: 0,
				id,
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
		});
		const sub: AgentSnapshot = { ...AGENTS[0]!, id: "Sub1", kind: "sub" };
		client.applyFrameForTest({ t: "bus", channel: "task:subagent:progress", data: payload("Sub1") });
		// Progress may outrun its agent's first listing: one unlisted `agents` frame keeps it.
		client.applyFrameForTest({ t: "agents", agents: AGENTS });
		expect(client.getSnapshot().progress.has("Sub1")).toBe(true);
		client.applyFrameForTest({ t: "agents", agents: [...AGENTS, sub] });
		expect(client.getSnapshot().progress.has("Sub1")).toBe(true);

		const before = client.getSnapshot().progress;
		client.applyFrameForTest({ t: "agents", agents: AGENTS });
		expect(client.getSnapshot().progress.has("Sub1")).toBe(true);
		expect(client.getSnapshot().progress).toBe(before);
		client.applyFrameForTest({ t: "agents", agents: AGENTS });
		expect(client.getSnapshot().progress.has("Sub1")).toBe(false);
		expect(client.getSnapshot().progress).not.toBe(before);
	});

	it("bye ends the session with a reason", () => {
		const client = liveClient();
		client.applyFrameForTest({ t: "bye", reason: "host left" });
		const snap = client.getSnapshot();
		expect(snap.phase).toBe("ended");
		expect(snap.endedReason).toBe("host left");
	});
	it("hides only collab join notices", () => {
		const client = liveClient();
		client.applyFrameForTest({
			t: "event",
			event: { type: "notice", level: "info", source: "collab", message: "Alex joined the collab session" },
		});
		client.applyFrameForTest({
			t: "event",
			event: {
				type: "notice",
				level: "info",
				source: "collab",
				message: "Alex joined the collab session (read-only)",
			},
		});
		expect(client.getSnapshot().notices).toEqual([]);

		client.applyFrameForTest({
			t: "event",
			event: { type: "notice", level: "info", source: "collab", message: "Alex left the collab session" },
		});
		client.applyFrameForTest({
			t: "event",
			event: { type: "notice", level: "info", message: "Alex joined the collab session" },
		});
		client.applyFrameForTest({
			t: "event",
			event: { type: "notice", level: "info", source: "other", message: "Deployment complete" },
		});
		client.applyFrameForTest({
			t: "event",
			event: { type: "notice", level: "warning", source: "collab", message: "Alex joined the collab session" },
		});
		expect(client.getSnapshot().notices).toContainEqual(
			expect.objectContaining({ level: "warning", message: "Alex joined the collab session" }),
		);
		expect(client.getSnapshot().notices.map(({ message }) => message)).toEqual([
			"Alex left the collab session",
			"Alex joined the collab session",
			"Deployment complete",
			"Alex joined the collab session",
		]);
	});

	it("error frames append notices", () => {
		const client = liveClient();
		client.applyFrameForTest({ t: "error", message: "boom" });
		const notices = client.getSnapshot().notices;
		expect(notices).toHaveLength(1);
		expect(notices[0]).toMatchObject({ level: "error", message: "boom" });
	});

	it("auto_retry_end failure surfaces an error notice", () => {
		const client = liveClient();
		client.applyFrameForTest({
			t: "event",
			event: { type: "auto_retry_end", success: false, attempt: 3, finalError: "x" },
		});
		const notices = client.getSnapshot().notices;
		expect(notices).toHaveLength(1);
		expect(notices[0]).toMatchObject({ level: "error", message: "x" });
	});

	it("a pre-welcome error (hello rejection, e.g. protocol mismatch) ends the session with the host's reason", () => {
		const client = new GuestClient(LINK, "tester");
		client.applyFrameForTest({
			t: "error",
			message: `protocol mismatch: host speaks v${COLLAB_PROTO}, guest sent v${COLLAB_PROTO - 1}`,
		});
		const snap = client.getSnapshot();
		expect(snap.phase).toBe("ended");
		expect(snap.endedReason).toContain("protocol mismatch");
		expect(snap.endedReason).toContain(`v${COLLAB_PROTO}`);
	});

	it("re-sends hello when the host drops it, up to the rejoin cap", () => {
		const sent: GuestFrame[] = [];
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		try {
			const client = liveClient();
			const hellos = () => sent.filter(frame => frame.t === "hello").length;
			for (let i = 1; i <= 3; i++) {
				client.applyFrameForTest({ t: "error", message: "rejoin to resync", resync: true });
				expect(hellos()).toBe(i);
				expect(client.getSnapshot().phase).toBe("reconnecting");
				// A repeat while that hello awaits its welcome is not another rejoin.
				client.applyFrameForTest({ t: "error", message: "rejoin to resync", resync: true });
				expect(hellos()).toBe(i);
				client.applyFrameForTest(welcomeFrame(0));
				expect(client.getSnapshot().phase).toBe("live");
			}
			// Past the cap the session ends, so the user can rejoin by hand.
			client.applyFrameForTest({ t: "error", message: "rejoin to resync", resync: true });
			expect(hellos()).toBe(3);
			expect(client.getSnapshot().phase).toBe("ended");
			expect(client.getSnapshot().endedReason).toBe("rejoin to resync");
		} finally {
			sendSpy.mockRestore();
		}
	});

	it("reports unknown action results when a host rejoin interrupts pending requests", async () => {
		const client = new GuestClient(LINK, "tester");
		client.applyFrameForTest(welcomeFrame(0, false, true));
		const rewind = client.sendRewind("entry");
		const fork = client.sendFork("entry", "branch");
		client.applyFrameForTest(REJOIN);
		const error = "the host session reloaded; the action result is unknown, check before retrying";
		await expect(rewind).rejects.toThrow(error);
		await expect(fork).rejects.toThrow(error);
		client.close();
	});

	it("says hello again when a rejoin's welcome never arrives", () => {
		const sent: GuestFrame[] = [];
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		const welcomeTimeouts: (() => void)[] = [];
		const realSetTimeout = globalThis.setTimeout;
		const timerSpy = vi.spyOn(globalThis, "setTimeout").mockImplementation(((
			fn: () => void,
			ms?: number,
			...args: unknown[]
		) => {
			if (ms === 30_000) welcomeTimeouts.push(fn);
			return realSetTimeout(fn, ms, ...args);
		}) as typeof setTimeout);
		try {
			const client = liveClient();
			const hellos = () => sent.filter(frame => frame.t === "hello").length;
			client.applyFrameForTest({ t: "error", message: "rejoin to resync", resync: true });
			expect(hellos()).toBe(1);
			welcomeTimeouts.at(-1)!();
			expect(hellos()).toBe(2);
			expect(client.getSnapshot().phase).toBe("reconnecting");
			client.close();
		} finally {
			timerSpy.mockRestore();
			sendSpy.mockRestore();
		}
	});

	it("says hello again when a reconnect's welcome never arrives", () => {
		const sent: GuestFrame[] = [];
		let socket: CollabSocket | undefined;
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation(function (
			this: CollabSocket,
			frame: GuestFrame,
		) {
			socket = this;
			sent.push(frame);
		});
		const welcomeTimeouts: (() => void)[] = [];
		const realSetTimeout = globalThis.setTimeout;
		const timerSpy = vi.spyOn(globalThis, "setTimeout").mockImplementation(((
			fn: () => void,
			ms?: number,
			...args: unknown[]
		) => {
			if (ms === 30_000) welcomeTimeouts.push(fn);
			return realSetTimeout(fn, ms, ...args);
		}) as typeof setTimeout);
		try {
			const client = liveClient();
			client.sendAbort();
			const hellos = () => sent.filter(frame => frame.t === "hello").length;
			// The relay link drops and reopens; the host refuses the new hello's welcome.
			socket!.onOpen!();
			expect(hellos()).toBe(1);
			expect(welcomeTimeouts).toHaveLength(1);
			welcomeTimeouts[0]!();
			expect(hellos()).toBe(2);
			client.close();
		} finally {
			timerSpy.mockRestore();
			sendSpy.mockRestore();
		}
	});

	it("says hello again when a rejoin's welcome fails to apply, ignoring its snapshot chunks", () => {
		vi.useFakeTimers();
		const sent: GuestFrame[] = [];
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		try {
			const e1 = messageEntry("e1", { role: "user", content: "one", timestamp: 1 });
			const e2 = messageEntry("e2", { role: "user", content: "two", timestamp: 2 });
			const client = liveClient([e1]);
			const hellos = () => sent.filter(frame => frame.t === "hello").length;
			client.applyFrameForTest({ t: "error", message: "rejoin to resync", resync: true });
			// An earlier welcome is still loading its snapshot when a malformed one arrives
			// and fails to apply; the chunks after it must not complete the earlier snapshot.
			client.applyFrameForTest(welcomeFrame(2));
			client.applyFrameForTest(snapshotChunk([e1], false));
			client.applyFrameForTest({ ...welcomeFrame(2), agents: undefined } as unknown as HostFrame);
			client.applyFrameForTest(snapshotChunk([e1, e2]));
			expect(client.getSnapshot().phase).toBe("reconnecting");
			vi.advanceTimersByTime(30_000);
			expect(client.getSnapshot().phase).toBe("reconnecting");
			expect(hellos()).toBe(3);
			client.applyFrameForTest(welcomeFrame(2));
			client.applyFrameForTest(snapshotChunk([e1, e2]));
			expect(client.getSnapshot().phase).toBe("live");
			expect(client.getSnapshot().entries).toEqual([e1, e2]);
			client.close();
		} finally {
			warnSpy.mockRestore();
			sendSpy.mockRestore();
			vi.useRealTimers();
		}
	});

	describe("hello fallback for v3 hosts", () => {
		/** A client whose socket opens on connect(), recording every frame it sends. */
		function openedClient(): { client: GuestClient; sent: GuestFrame[]; restore: () => void } {
			const sent: GuestFrame[] = [];
			const send = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
				sent.push(frame);
			});
			const connect = vi.spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
				this.onOpen?.();
			});
			const client = new GuestClient(LINK, "tester");
			client.connect();
			return {
				client,
				sent,
				restore: () => {
					send.mockRestore();
					connect.mockRestore();
				},
			};
		}
		const hellos = (sent: GuestFrame[]) =>
			sent.filter((frame): frame is Extract<GuestFrame, { t: "hello" }> => frame.t === "hello");

		it("says hello again as v3 when a v3 host refuses v4, then joins", () => {
			const { client, sent, restore } = openedClient();
			try {
				client.applyFrameForTest({
					t: "error",
					message: `protocol mismatch: host speaks v3, guest sent v${COLLAB_PROTO}`,
				});
				const [first, second] = hellos(sent);
				expect(hellos(sent)).toHaveLength(2);
				expect(first).toMatchObject({ proto: COLLAB_PROTO, name: "tester" });
				expect(second).toEqual({ ...first!, proto: 3 });
				expect(client.getSnapshot().phase).not.toBe("ended");
				client.applyFrameForTest({ ...welcomeFrame(), proto: 3 } as HostFrame);
				expect(client.getSnapshot().phase).toBe("live");
			} finally {
				restore();
			}
		});

		it("ends on a refusal from a host version it does not fall back to", () => {
			const { client, sent, restore } = openedClient();
			try {
				client.applyFrameForTest({
					t: "error",
					message: `protocol mismatch: host speaks v2, guest sent v${COLLAB_PROTO}`,
				});
				expect(hellos(sent)).toHaveLength(1);
				expect(client.getSnapshot().endedReason).toContain("host speaks v2");
			} finally {
				restore();
			}
		});

		it("falls back once per connection", () => {
			const { client, sent, restore } = openedClient();
			try {
				const refusal = { t: "error", message: `protocol mismatch: host speaks v3, guest sent v${COLLAB_PROTO}` };
				client.applyFrameForTest(refusal as HostFrame);
				client.applyFrameForTest(refusal as HostFrame);
				expect(hellos(sent)).toHaveLength(2);
				expect(client.getSnapshot().phase).toBe("ended");
			} finally {
				restore();
			}
		});
	});

	it("tracks host UI requests and sends responses", () => {
		const sent: GuestFrame[] = [];
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		try {
			const client = liveClient();
			const request = {
				reqId: 7,
				kind: "select" as const,
				title: "Continue?",
				options: ["Yes", { label: "No", description: "Stop here" }],
				selectionMarker: "radio" as const,
			};
			client.applyFrameForTest({ t: "ui-request", request });
			expect(client.getSnapshot().uiRequest).toEqual(request);

			client.sendUiResponse(7, "Yes");
			expect(sent).toEqual([{ t: "ui-response", reqId: 7, value: "Yes" }]);
			expect(client.getSnapshot().uiRequest).toBeNull();
		} finally {
			sendSpy.mockRestore();
		}
	});

	it("sends images with a prompt only when there are some", () => {
		const sent: GuestFrame[] = [];
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		try {
			const client = liveClient();
			const image = { type: "image" as const, data: "aGk=", mimeType: "image/png" };
			client.sendPrompt("plain");
			client.sendPrompt("empty list", []);
			client.sendPrompt("look", [image]);
			expect(sent).toEqual([
				{ t: "prompt", text: "plain" },
				{ t: "prompt", text: "empty list" },
				{ t: "prompt", text: "look", images: [image] },
			]);
			expect("images" in sent[1]).toBe(false);
		} finally {
			sendSpy.mockRestore();
		}
	});

	it("clears pending host UI requests when the host ends them", () => {
		const client = liveClient();
		client.applyFrameForTest({
			t: "ui-request",
			request: { reqId: 8, kind: "editor", title: "Other", prefill: "draft" },
		});
		expect(client.getSnapshot().uiRequest?.reqId).toBe(8);
		client.applyFrameForTest({ t: "ui-request-end", reqId: 8 });
		expect(client.getSnapshot().uiRequest).toBeNull();
	});

	it("does not restore a settled replay after a multi-chunk welcome or resync", () => {
		const client = new GuestClient(LINK, "tester");
		const entries = [
			messageEntry("e1", { role: "user", content: "one", timestamp: 1 }),
			messageEntry("e2", { role: "user", content: "two", timestamp: 2 }),
		];
		for (let i = 0; i < 2; i++) {
			client.applyFrameForTest(welcomeFrame(2));
			client.applyFrameForTest({ t: "ui-request", request: { reqId: i + 1, kind: "editor", title: "Ask" } });
			client.applyFrameForTest({ t: "ui-request-end", reqId: i + 1 });
			client.applyFrameForTest(snapshotChunk([entries[0]!], false));
			client.applyFrameForTest(snapshotChunk([entries[1]!]));
			expect(client.getSnapshot().uiRequest).toBeNull();
			expect(client.getSnapshot().entries).toEqual(entries);
		}
	});

	it("queues overlapping host UI requests until the active one resolves", () => {
		const client = liveClient();
		const first = { reqId: 9, kind: "select" as const, title: "First?", options: ["A"] };
		const second = { reqId: 10, kind: "editor" as const, title: "Second?", prefill: "draft" };
		client.applyFrameForTest({ t: "ui-request", request: first });
		client.applyFrameForTest({ t: "ui-request", request: second });
		expect(client.getSnapshot().uiRequest).toEqual(first);

		client.applyFrameForTest({ t: "ui-request-end", reqId: 9 });
		expect(client.getSnapshot().uiRequest).toEqual(second);

		client.applyFrameForTest({ t: "ui-request-end", reqId: 10 });
		expect(client.getSnapshot().uiRequest).toBeNull();
	});

	it("snapshot reference is stable between frames and replaced per frame", () => {
		const client = liveClient();
		const before = client.getSnapshot();
		expect(client.getSnapshot()).toBe(before);
		client.applyFrameForTest({ t: "agents", agents: AGENTS });
		const after = client.getSnapshot();
		expect(after).not.toBe(before);
		expect(after.agents).not.toBe(before.agents);
		// Non-entry frames must not invalidate entry identity: Transcript's
		// memo and useSyncExternalStore skip their O(n) scans per token.
		expect(after.entries).toBe(before.entries);
	});

	it("replaces the entries reference when entry frames arrive", () => {
		const client = liveClient();
		const before = client.getSnapshot();
		client.applyFrameForTest({
			t: "entry",
			entry: {
				type: "message",
				id: "m-new",
				parentId: null,
				timestamp: "2026-06-12T00:00:02Z",
				message: { role: "user", content: "hi", timestamp: 2 },
			},
		});
		const after = client.getSnapshot();
		expect(after.entries).not.toBe(before.entries);
		expect(after.entries).toHaveLength(before.entries.length + 1);
	});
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

describe("GuestClient tail-first sessions", () => {
	const turn = (n: number): SessionEntry =>
		messageEntry(`t${n}`, { role: "user", content: `Turn ${n}`, timestamp: n });

	function tailWelcome(entryCount: number, startId: string | null, hasEarlier: boolean): HostFrame {
		return {
			t: "welcome",
			proto: COLLAB_PROTO,
			header: HEADER,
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
	function harness(tailSnapshot = true): Harness {
		const sent: GuestFrame[] = [];
		let socket: CollabSocket | null = null;
		vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		vi.spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
			socket = this;
		});
		vi.spyOn(CollabSocket.prototype, "close").mockImplementation(() => {});
		const client = tailSnapshot
			? new GuestClient(LINK, "tester", { tailSnapshot: true })
			: new GuestClient(LINK, "tester");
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

	it("requests a full snapshot by default for clients without history paging", () => {
		const { client, sent, socket } = harness(false);
		socket().onOpen?.();
		expect(sent[0]).toMatchObject({ t: "hello" });
		expect(sent[0]).not.toHaveProperty("snapshot");
		client.close();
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

	it("rejoins after a stalled live fragment and ignores the old transfer", () => {
		vi.useFakeTimers();
		const { client, sent } = liveTail(0, 0);
		const { frames } = compactionFragments("live");
		client.applyFrameForTest(frames[0]);
		vi.advanceTimersByTime(30_000);
		expect(client.getSnapshot().phase).toBe("reconnecting");
		expect(sent.filter(frame => frame.t === "hello")).toHaveLength(2);
		client.applyFrameForTest(tailWelcome(1, "t0", false));
		client.applyFrameForTest(snapshotChunk([turn(0)]));
		for (const frame of frames.slice(1)) client.applyFrameForTest(frame);
		expect(client.getSnapshot().phase).toBe("live");
		expect(ids(client)).toEqual(["t0"]);
	});

	it("assembles history fragments in page order and ignores timed-out transfers", () => {
		vi.useFakeTimers();
		const { client, sent } = liveTail(5, 6);
		client.fetchHistory();
		const { reqId } = requests(sent, "fetch-history")[0];
		const { entry, frames } = compactionFragments("live");
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(3)], final: false });
		client.applyFrameForTest({ ...frames[0], scope: "history", reqId });
		client.applyFrameForTest({ t: "history", reqId, entries: [turn(4)], final: true, hasEarlier: true });
		for (const frame of frames.slice(1)) client.applyFrameForTest({ ...frame, scope: "history", reqId });
		expect(ids(client)).toEqual(["t3", entry.id, "t4", "t5", "t6"]);

		client.fetchHistory();
		const next = requests(sent, "fetch-history")[1].reqId;
		client.applyFrameForTest({ ...frames[0], scope: "history", reqId: next });
		vi.advanceTimersByTime(30_000);
		for (const frame of frames.slice(1)) client.applyFrameForTest({ ...frame, scope: "history", reqId: next });
		expect(client.getSnapshot().history?.error).toBe("timed out loading earlier messages");
		expect(ids(client)).toEqual(["t3", entry.id, "t4", "t5", "t6"]);
	});

	it("never asks an old host (no welcome.history) for history", () => {
		const { client, sent, socket } = harness();
		socket().onOpen?.();
		client.applyFrameForTest(welcomeFrame(1));
		client.applyFrameForTest(snapshotChunk([turn(0)]));
		expect(client.getSnapshot().history).toBeNull();

		client.fetchHistory();
		expect(requests(sent, "fetch-history")).toEqual([]);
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

		const branch = messageEntry("b1", { role: "user", content: "other branch", timestamp: 9 });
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
		...messageEntry("u1", {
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
});

describe("GuestClient slash commands", () => {
	const COMMANDS: CollabCommand[] = [{ name: "compact", source: "builtin" }];

	function withSentFrames(run: (sent: GuestFrame[]) => void): void {
		const sent: GuestFrame[] = [];
		const sendSpy = vi.spyOn(CollabSocket.prototype, "send").mockImplementation((frame: GuestFrame) => {
			sent.push(frame);
		});
		try {
			run(sent);
		} finally {
			sendSpy.mockRestore();
		}
	}

	it("publishes advertised commands and drops them on a new welcome until re-advertised", () => {
		const client = liveClient();
		expect(client.getSnapshot().commands).toBeNull();
		client.applyFrameForTest({ t: "commands", commands: COMMANDS });
		expect(client.getSnapshot().commands).toEqual(COMMANDS);
		const next: CollabCommand[] = [...COMMANDS, { name: "skill:review", source: "skill" }];
		client.applyFrameForTest({ t: "commands", commands: next });
		expect(client.getSnapshot().commands).toEqual(next);

		client.applyFrameForTest(welcomeFrame());
		expect(client.getSnapshot().commands).toBeNull();
	});

	it("sends a command and shows it running until its result arrives", () => {
		withSentFrames(sent => {
			const client = liveClient();
			client.sendCommand("/compact now");
			expect(sent).toEqual([{ t: "command", reqId: expect.any(Number), text: "/compact now" }]);
			const reqId = (sent[0] as Extract<GuestFrame, { t: "command" }>).reqId;
			expect(client.getSnapshot().command).toEqual({ reqId, text: "/compact now", status: "running", output: "" });

			client.applyFrameForTest({ t: "command-result", reqId, output: "compacted 12 messages" });
			expect(client.getSnapshot().command).toEqual({
				reqId,
				text: "/compact now",
				status: "done",
				output: "compacted 12 messages",
			});
		});
	});

	it("reports a refused command as an error", () => {
		withSentFrames(sent => {
			const client = liveClient();
			client.sendCommand("/compact");
			const reqId = (sent[0] as Extract<GuestFrame, { t: "command" }>).reqId;
			client.applyFrameForTest({ t: "command-result", reqId, error: "the host is still starting" });
			expect(client.getSnapshot().command).toMatchObject({ status: "error", output: "the host is still starting" });
		});
	});

	it("ignores results for commands other than the current one", () => {
		withSentFrames(sent => {
			const client = liveClient();
			client.sendCommand("/compact");
			client.sendCommand("/session");
			const [first, second] = sent as Extract<GuestFrame, { t: "command" }>[];
			expect(second!.reqId).not.toBe(first!.reqId);

			client.applyFrameForTest({ t: "command-result", reqId: first!.reqId, output: "stale" });
			expect(client.getSnapshot().command).toMatchObject({ text: "/session", status: "running" });

			client.applyFrameForTest({ t: "command-result", reqId: second!.reqId, output: "ok" });
			client.applyFrameForTest({ t: "command-result", reqId: second!.reqId, error: "duplicate" });
			expect(client.getSnapshot().command).toMatchObject({ text: "/session", status: "done", output: "ok" });
		});
	});

	it("dismisses finished results but keeps a running command visible", () => {
		withSentFrames(sent => {
			const client = liveClient();
			client.sendCommand("/compact");
			client.dismissCommand();
			expect(client.getSnapshot().command?.status).toBe("running");

			const reqId = (sent[0] as Extract<GuestFrame, { t: "command" }>).reqId;
			client.applyFrameForTest({ t: "command-result", reqId, output: "" });
			expect(client.getSnapshot().command?.status).toBe("done");
			client.dismissCommand();
			expect(client.getSnapshot().command).toBeNull();
		});
	});

	it("fails a running command when the host reconnects or the session ends", () => {
		withSentFrames(() => {
			const reconnected = liveClient();
			reconnected.sendCommand("/compact");
			reconnected.applyFrameForTest(welcomeFrame());
			const afterWelcome = reconnected.getSnapshot().command;
			expect(afterWelcome?.status).toBe("error");
			expect(afterWelcome?.output).toContain("may still have run");

			const ended = liveClient();
			ended.sendCommand("/compact");
			ended.applyFrameForTest({ t: "bye", reason: "host left" });
			expect(ended.getSnapshot().command?.status).toBe("error");

			const finished = liveClient();
			finished.applyFrameForTest({ t: "command-result", reqId: 1, output: "never sent" });
			expect(finished.getSnapshot().command).toBeNull();
		});
	});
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
