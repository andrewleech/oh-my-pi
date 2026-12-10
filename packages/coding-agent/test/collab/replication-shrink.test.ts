/**
 * #3739: a session entry whose JSON exceeds the relay's `maxPayloadLength`
 * must not kill the host's WebSocket (the relay closed it, the socket
 * reconnected, the next hello resent it, forever). Every replicated entry runs
 * through `serializeReplicatedEntry`, so a head-truncated mirror ships instead.
 *
 * #11433: the ceiling is enforced, not approached — size in object keys, a
 * walk deep enough to overflow the stack, and UTF-8 bytes rather than UTF-16
 * units. The helper never throws, always returns something under
 * {@link MAX_REPLICATED_PAYLOAD_BYTES}, and keeps the entry's id/parentId.
 */
import { afterEach, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { ImageContent } from "@oh-my-pi/pi-ai";
import type { CollabElided, CollabFrame } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { rewriteEnvelopePeer, unpackEnvelope } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { placeholdImagesForReplication } from "@oh-my-pi/pi-coding-agent/collab/replication-images";
import {
	copyForReplication,
	MAX_REPLICATED_PAYLOAD_BYTES,
	type ReplicatedEntry,
	replicationByteLength,
	serializeReplicatedEntry,
	serializeReplicatedEvent,

} from "@oh-my-pi/pi-coding-agent/collab/replication-shrink";
import type { AgentSessionEvent } from "@oh-my-pi/pi-coding-agent/session/agent-session";
import type { SessionEntry } from "@oh-my-pi/pi-coding-agent/session/session-entries";
import { SessionManager } from "@oh-my-pi/pi-coding-agent/session/session-manager";
import { COLLAB_ENTRY_OMITTED_CUSTOM_TYPE } from "@oh-my-pi/pi-wire";
import { hostContext, joinRawGuest, runDeferred, sessionHeader, startHost } from "../helpers/tcodingagen21";
import { expectFetchable, valueAtPath } from "./helpers/collab-elided";
import { installTestCollabHome, uninstallTestCollabHome } from "./helpers/in-memory-relay";
import { buildTailFixture, type TailFixture } from "./helpers/tail-fixture";

/** Tighter than Bun's 16 MB default, like real proxies, so oversized frames hit the relay's close path. */
const RELAY_MAX_PAYLOAD = 8 * 1024 * 1024;
const MiB = 1024 * 1024;

type RelaySocket = Bun.ServerWebSocket<{ role: "host" | "guest"; peerId: number }>;

/** Single-room relay mirroring the omp-collab-relay forwarding contract. */
function startTestRelay(): string {
	let host: RelaySocket | null = null;
	const guests = new Map<number, RelaySocket>();
	let nextPeerId = 1;
	const server = Bun.serve({
		port: 0,
		fetch(req, srv): Response | undefined {
			const role = new URL(req.url).searchParams.get("role") === "host" ? "host" : "guest";
			if (srv.upgrade(req, { data: { role, peerId: 0 } })) return undefined;
			return new Response("upgrade failed", { status: 400 });
		},
		websocket: {
			maxPayloadLength: RELAY_MAX_PAYLOAD,
			open(ws: RelaySocket): void {
				if (ws.data.role === "host") {
					host = ws;
					return;
				}
				ws.data.peerId = nextPeerId++;
				guests.set(ws.data.peerId, ws);
				host?.send(JSON.stringify({ t: "peer-joined", peer: ws.data.peerId }));
			},
			message(ws: RelaySocket, message: string | Buffer): void {
				if (typeof message === "string") return;
				const bytes = new Uint8Array(message);
				if (ws.data.role === "guest") {
					rewriteEnvelopePeer(bytes, ws.data.peerId);
					host?.send(bytes);
					return;
				}
				const peerId = unpackEnvelope(bytes)?.peerId;
				if (peerId === 0) for (const guest of guests.values()) guest.send(bytes);
				else if (peerId !== undefined) guests.get(peerId)?.send(bytes);
			},
			close(ws: RelaySocket): void {
				if (ws.data.role !== "guest") return;
				guests.delete(ws.data.peerId);
				host?.send(JSON.stringify({ t: "peer-left", peer: ws.data.peerId }));
			},
		},
	});
	cleanups.push(() => server.stop(true));
	return `ws://localhost:${server.port}`;
}

const cleanups: (() => void)[] = [];
beforeEach(installTestCollabHome);
afterEach(async () => {
	await runDeferred();
	for (const cleanup of cleanups.splice(0)) cleanup();
	uninstallTestCollabHome();
});

function userMessage(id: string, parentId: string | null, content: string): ReplicatedEntry {
	return {
		type: "message",
		id,
		parentId,
		timestamp: "2026-09-13T00:00:00Z",
		message: { role: "user", content, timestamp: 0 },
	};
}

/** A user message entry carrying an arbitrary `blob` field beside empty content. */
function blobEntry(id: string, parentId: string | null, blob: unknown, content = ""): ReplicatedEntry {
	return {
		type: "message",
		id,
		parentId,
		timestamp: "2026-09-13T00:00:00Z",
		message: { role: "user", content, timestamp: 0, blob },
	} as unknown as ReplicatedEntry;
}

/** 17 MiB of size living in one object key, which no string/array pass may drop. */
const giantKeyBlob = () => ({ ["k".repeat(17 * MiB)]: 1 });

function expectBounded(value: unknown): void {
	expect(replicationByteLength(value) ?? Infinity).toBeLessThanOrEqual(MAX_REPLICATED_PAYLOAD_BYTES);
}

/** The bounded entry/event, after checking its JSON is exactly what the frame would carry. */
function bound<T extends ReplicatedEntry | AgentSessionEvent>(value: T): T {
	const result =
		"id" in value && "parentId" in value
			? serializeReplicatedEntry(value as ReplicatedEntry)
			: serializeReplicatedEvent(value as AgentSessionEvent);
	expect(result.json).toBe(JSON.stringify(result.value));
	return result.value as T;
}

/**
 * Host `entries` (or a real manager) over a real relay and collect a guest's
 * snapshot train; a relay close fails with its reason instead of stalling.
 */
async function snapshotTrain(source: SessionManager | readonly SessionEntry[]) {
	const url = startTestRelay();
	const statusMessages: string[] = [];
	const sessionManager =
		source instanceof SessionManager
			? source
			: {
					getSessionId: () => "sess-big",
					getCwd: () => "/tmp",
					getLeafId: () => source.at(-1)?.id ?? null,
					getEntry: (id: string) => source.find(entry => entry.id === id),
					snapshotForReplication: () => ({ header: sessionHeader("sess-big"), entries: source }),
					onEntryAppended: undefined,
					onLeafChanged: undefined,
				};
	const host = await startHost(
		hostContext({ sessionManager, showStatus: (msg: string) => statusMessages.push(msg) }),
		{},
		url,
	);
	const frames: CollabFrame[] = [];
	const done = Promise.withResolvers<void>();
	const guest = await joinRawGuest(host.link, {
		onFrame: frame => {
			frames.push(frame);
			if (frame.t === "snapshot-chunk" && frame.final) done.resolve();
		},
	});
	guest.socket.onClose = reason => done.reject(new Error(`snapshot train aborted by relay close: ${reason}`));
	await done.promise;
	expect(statusMessages.some(msg => msg.includes("reconnecting"))).toBe(false);
	const entries = frames.flatMap(f => (f.t === "snapshot-chunk" ? f.entries : []));
	return { frames, entries, entry: (id: string) => entries.find(entry => entry.id === id) };
}

/** The replica a guest walks: its branch must stay connected across substituted entries. */
function replicaBranch(entries: readonly SessionEntry[]): string[] {
	const replica = SessionManager.inMemory();
	for (const entry of entries) replica.ingestReplicatedEntry(entry);
	return replica.getBranch().map(entry => entry.id);
}

describe("collab snapshot trains over a real relay", () => {
	it("ships a 5 MB entry head-truncated without disconnecting the host (#3739)", async () => {
		const entries = [userMessage("small-1", null, "hi"), userMessage("big-1", "small-1", "x".repeat(5 * MiB))];
		const { frames, entry } = await snapshotTrain(entries);
		expect(frames.find(f => f.t === "welcome")).toMatchObject({ entryCount: 2 });
		const big = entry("big-1");
		if (big?.type !== "message" || big.message.role !== "user" || typeof big.message.content !== "string") {
			throw new Error("expected the shrunk big user message");
		}
		expect(big.message.content.length).toBeLessThan(MiB / 2);
		expect(big.message.content).toContain("chars elided for collab session");
	});

	it("terminates the train and substitutes a typed placeholder for an unshrinkable entry (#11433)", async () => {
		const { entries, entry } = await snapshotTrain([
			userMessage("small-1", null, "hi"),
			blobEntry("huge-key-1", "small-1", giantKeyBlob()),
		]);
		expect(entry("huge-key-1")).toMatchObject({
			type: "custom_message",
			customType: COLLAB_ENTRY_OMITTED_CUSTOM_TYPE,
			parentId: "small-1",
			display: true,
		});
		expect(replicaBranch(entries)).toEqual(["small-1", "huge-key-1"]);
	});

	it("degrades a too-deep entry from a real SessionManager instead of aborting the train (#11433)", async () => {
		// The real manager makes the host serialize live entries itself, where a copy used to throw.
		let deep: unknown = "leaf";
		for (let i = 0; i < 50_000; i++) deep = { next: deep };
		const manager = SessionManager.inMemory();
		manager.ingestReplicatedEntry(userMessage("small-1", null, "hi"));
		manager.ingestReplicatedEntry(blobEntry("deep-1", "small-1", deep, "probe"));

		const { entries, entry } = await snapshotTrain(manager);
		// The too-deep branch is elided; the entry keeps its identity rather than becoming a placeholder.
		const shipped = entry("deep-1");
		expect(shipped).toMatchObject({ type: "message", parentId: "small-1" });
		expect(JSON.stringify(shipped)).toContain("deeper levels elided for collab session");
		expectBounded(shipped);
		expect(replicaBranch(entries)).toEqual(["small-1", "deep-1"]);
	});

	it("replaces images in the guest's snapshot without touching the host's live entry", async () => {
		// 25 MB of filler pushes the snapshot past the host's 24 MB welcome threshold.
		const manager = SessionManager.inMemory();
		manager.ingestReplicatedEntry(userMessage("filler-1", null, "x".repeat(25 * MiB)));
		const image: ImageContent = { type: "image", data: "iVBORw0KGgo", mimeType: "image/png" };
		const content = [{ type: "text" as const, text: "look" }, image];
		manager.ingestReplicatedEntry({
			type: "message",
			id: "image-1",
			parentId: "filler-1",
			timestamp: "2026-09-13T00:00:01Z",
			message: { role: "user", content, timestamp: 0 },
		});
		const liveEntry = manager.getEntry("image-1");
		const original = structuredClone(liveEntry);

		const { entries, entry } = await snapshotTrain(manager);
		expect(entries.map(e => e.id)).toEqual(["filler-1", "image-1"]);
		const shipped = entry("image-1") as ReplicatedEntry;
		expect(shipped).toMatchObject({
			message: {
				content: [
					{ type: "text", text: "look" },
					{ type: "text", text: expect.stringMatching(/^\[image image\/png, .+ not sent\]$/) },
				],
			},
		});
		const [record, ...rest] = shipped.collabElided ?? [];
		if (!record) throw new Error("expected an image record");
		expect(rest).toEqual([]);
		expect(record).toMatchObject({ kind: "image", path: ["message", "content", 1], mimeType: "image/png" });
		expect(record.removed).toBeUndefined();
		expect(expectFetchable(original, record)).toEqual(image);
		// Snapshot preparation must not mutate the host's live entry.
		expect(manager.getEntry("image-1")).toEqual(original);
	});
});

describe("serializeReplicatedEntry (#11433)", () => {
	it("passes an entry that already fits through verbatim", () => {
		const serialized = JSON.stringify(bound(userMessage("m1", null, "hi")));
		expect(serialized).toBe(JSON.stringify(userMessage("m1", null, "hi")));
		expect(serialized).not.toContain(COLLAB_ENTRY_OMITTED_CUSTOM_TYPE);
	});

	it("clamps a single giant string under the ceiling with an elision marker", () => {
		const entry = userMessage("m1", null, "x".repeat(5 * MiB));
		const shrunk = bound(entry);
		expect(shrunk).not.toBe(entry);
		expectBounded(shrunk);
		if (shrunk.type !== "message" || shrunk.message.role !== "user") throw new Error("expected user message");
		expect(shrunk.message.content).toContain("chars elided for collab session");
	});

	it("clips a payload of many short strings by eliding array items", () => {
		// No individual string crosses the final pass's floor, so the array itself must be clipped.
		const content = Array.from({ length: 100_000 }, (_, i) => ({ type: "text", text: `block-${i}` }));
		const entry = {
			...userMessage("m1", null, ""),
			message: { role: "toolResult", content, timestamp: 0 },
		} as unknown as ReplicatedEntry;
		expect(replicationByteLength(entry) ?? 0).toBeGreaterThan(MAX_REPLICATED_PAYLOAD_BYTES);
		const shrunk = bound(entry);
		expectBounded(shrunk);
		expect(JSON.stringify(shrunk)).toContain("items elided for collab session");
	});

	it.each([
		["one giant object key", giantKeyBlob],
		["the number of its keys", () => Object.fromEntries(Array.from({ length: 200_000 }, (_, i) => [`k${i}`, i]))],
	])("replaces an entry whose size lives in %s with a placeholder keeping its identity", (_, blob) => {
		const shrunk = bound(blobEntry("m1", "parent-1", blob()));
		expect(shrunk).toMatchObject({
			type: "custom_message",
			customType: COLLAB_ENTRY_OMITTED_CUSTOM_TYPE,
			id: "m1",
			parentId: "parent-1",
		});
		expectBounded(shrunk);
	});

	it("degrades a 50,000-deep entry instead of blowing the stack", () => {
		// The engine's own JSON.stringify/structuredClone throw at ~40,000 levels.
		let deep: unknown = "leaf";
		for (let i = 0; i < 50_000; i++) deep = { a: deep };
		const shrunk = bound(blobEntry("m3", "parent-3", deep));
		expectBounded(shrunk);
		expect((JSON.parse(JSON.stringify(shrunk)) as SessionEntry).id).toBe("m3");
	});

	it("measures the ceiling in UTF-8 bytes, not UTF-16 code units", () => {
		const entry = userMessage("m4", null, "中".repeat(400_000));
		const json = JSON.stringify(entry);
		expect(json.length).toBeLessThanOrEqual(MAX_REPLICATED_PAYLOAD_BYTES);
		expect(Buffer.byteLength(json, "utf8")).toBeGreaterThan(MAX_REPLICATED_PAYLOAD_BYTES);
		expectBounded(bound(entry));
	});

	it("degrades a cyclic payload to a marker, keeping the rest of its shape", () => {
		const cyclic: Record<string, unknown> = { id: "m5" };
		cyclic.self = cyclic;
		const entry = blobEntry("m5", null, cyclic);
		// Unmeasurable, which is what routes it through the walk rather than returning it by reference.
		expect(replicationByteLength(entry)).toBeNull();
		const shrunk = bound(entry);
		expectBounded(shrunk);
		expect(shrunk).toMatchObject({
			type: "message",
			id: "m5",
			message: { blob: { id: "m5", self: expect.stringContaining("cyclic reference elided for collab session") } },
		});
	});

	it("keeps the guest's branch connected across an omitted entry", () => {
		const manager = SessionManager.inMemory();
		manager.ingestReplicatedEntry(userMessage("prior", null, "before"));
		manager.ingestReplicatedEntry(bound(blobEntry("omitted", "prior", giantKeyBlob())));
		manager.ingestReplicatedEntry(userMessage("successor", "omitted", "after"));
		expect(manager.getBranch().map(entry => entry.id)).toEqual(["prior", "omitted", "successor"]);
	});
});

describe("serializeReplicatedEvent (#11433)", () => {
	const toolEnd = (result: unknown) =>
		({ type: "tool_execution_end", toolCallId: "call-1", toolName: "read", result }) as unknown as AgentSessionEvent;

	it("passes a fitting event through and shrinks one whose size lives in a string leaf", () => {
		const fitting = bound({ type: "agent_end", messages: [] } as unknown as AgentSessionEvent);
		expect(JSON.stringify(fitting)).toBe('{"type":"agent_end","messages":[]}');
		const shrunk = bound(toolEnd({ text: "x".repeat(8 * MiB) }));
		expect(shrunk.type).toBe("tool_execution_end");
		expectBounded(shrunk);
	});

	it("replaces an unshrinkable event with a warning notice naming the omitted type", () => {
		// A notice never enters agent state or the model context, so it cannot diverge the guest's conversation.
		const shrunk = bound(toolEnd(giantKeyBlob()));
		expect(shrunk).toMatchObject({
			type: "notice",
			level: "warning",
			message: expect.stringContaining("tool_execution_end"),
		});
		expectBounded(shrunk);
	});
});

describe("copyForReplication JSON contract (PR #11999 review)", () => {
	it("preserves own __proto__ keys as data instead of mutating the clone's prototype", () => {
		const value: Record<string, unknown> = Object.create(null);
		Object.defineProperty(value, "__proto__", {
			value: { injected: true },
			writable: true,
			enumerable: true,
			configurable: true,
		});
		value.normal = "metadata";

		const copy = copyForReplication(value) as Record<string, unknown>;
		expect(Object.getPrototypeOf(copy)).toBe(null);
		expect(Object.hasOwn(copy, "__proto__")).toBe(true);
		expect(JSON.stringify(copy)).toBe('{"__proto__":{"injected":true},"normal":"metadata"}');
		// One level down, exactly where an extension payload would carry it.
		const nested = copyForReplication({ details: value }) as { details: Record<string, unknown> };
		expect(Object.hasOwn(nested.details, "__proto__")).toBe(true);
		expect(JSON.stringify(nested.details)).toContain("injected");
	});

	it("honors own toJSON on snapshot leaves instead of walking them as empty objects", () => {
		const copy = copyForReplication({ details: { at: new Date("2026-09-13T12:00:00.000Z"), label: "x" } });
		expect(JSON.stringify(copy)).toBe('{"details":{"at":"2026-09-13T12:00:00.000Z","label":"x"}}');
		expect(replicationByteLength(copy)).not.toBe(null);
	});
});

/** A tool-result entry over `content` (and optional `details`), as the host holds it. */
function toolResultEntry(id: string, content: unknown[], details?: unknown): ReplicatedEntry {
	return {
		type: "message",
		id,
		parentId: null,
		timestamp: "2026-09-24T00:00:00Z",
		message: {
			role: "toolResult",
			toolCallId: "call-1",
			toolName: "read",
			content,
			details,
			isError: false,
			timestamp: 0,
		},
	} as unknown as ReplicatedEntry;
}

/** An image block whose base64 payload is `bytes` long; `seed` keeps blocks distinct. */
function imageBlock(bytes: number, seed = 0): ImageContent {
	return { type: "image", data: String.fromCharCode(65 + (seed % 26)).repeat(bytes), mimeType: "image/png" };
}

describe("collabElided: every trimmed value stays fetchable (#9469)", () => {
	let fixture: TailFixture;
	beforeAll(() => {
		fixture = buildTailFixture();
	});

	it("lists every clipped fixture string at its path in the original entry", () => {
		const entry = fixture.sessionManager.getEntry(fixture.ids.clippedString) as ReplicatedEntry;
		const before = JSON.stringify(entry);
		const shrunk = serializeReplicatedEntry(entry).value;
		expectBounded(shrunk);
		const records = shrunk.collabElided ?? [];
		expect(records.map(r => [r.kind, r.path])).toEqual(
			[0, 1, 2].map(i => ["string", ["message", "content", i, "text"]]),
		);
		for (const record of records) {
			expect(expectFetchable(entry, record)).toHaveLength(450 * 1024);
			expect(valueAtPath(shrunk, record.path)).toContain("chars elided for collab session");
		}
		// The live path hands over the session's own entry: it must come back untouched.
		expect(JSON.stringify(entry)).toBe(before);
	});

	it("sizes a clipped string by the UTF-8 bytes of its JSON", () => {
		const text = 'é"'.repeat(400_000);
		const entry = toolResultEntry("utf8", [
			{ type: "text", text: "ok" },
			{ type: "text", text },
		]);
		const shrunk = serializeReplicatedEntry(entry).value;
		expectBounded(shrunk);
		const [record, ...rest] = shrunk.collabElided ?? [];
		if (!record) throw new Error("expected a string record");
		expect(rest).toEqual([]);
		expect(record.path).toEqual(["message", "content", 1, "text"]);
		// `é` is two bytes and `"` escapes to two: four per pair, plus the JSON quotes.
		expect(record.bytes).toBe(400_000 * 4 + 2);
		expect(expectFetchable(entry, record)).toBe(text);
	});

	it("lists a clipped array by its path, keeping the original's indices", () => {
		const items = Array.from({ length: 200_000 }, (_, i) => i);
		const entry = toolResultEntry("array", [
			{ type: "text", text: "a" },
			{ type: "text", text: "b" },
			{ type: "text", text: "c", items },
		]);
		const shrunk = serializeReplicatedEntry(entry).value;
		expectBounded(shrunk);
		const records = shrunk.collabElided ?? [];
		expect(records.map(r => [r.kind, r.path])).toEqual([["array", ["message", "content", 2, "items"]]]);
		const [record] = records;
		if (!record) throw new Error("expected an array record");
		expect(expectFetchable(entry, record)).toBe(items);
		expect(valueAtPath(shrunk, [...record.path, 256])).toContain("items elided for collab session");
	});

	it("gives the whole-entry placeholder one entry-level record of the original", () => {
		const entry = fixture.sessionManager.getEntry(fixture.ids.keyHeavy) as ReplicatedEntry;
		const shrunk = serializeReplicatedEntry(entry).value;
		expectBounded(shrunk);
		if (shrunk.type !== "custom_message") throw new Error("expected the typed placeholder");
		expect(shrunk.customType).toBe(COLLAB_ENTRY_OMITTED_CUSTOM_TYPE);
		const records = shrunk.collabElided ?? [];
		expect(records.map(r => [r.kind, r.path])).toEqual([["entry", []]]);
		const [record] = records;
		if (!record) throw new Error("expected an entry record");
		expect(expectFetchable(entry, record)).toBe(entry);
		expect(shrunk.details).toEqual({ omittedType: "message", bytes: record.bytes });
	});

	it("returns an entry that already fits by reference, without metadata", () => {
		const entry = userMessage("fits", null, "hi");
		const shrunk = serializeReplicatedEntry(entry).value;
		expect(shrunk).toBe(entry);
		expect(shrunk.collabElided).toBeUndefined();
	});

	it("ships an oversized screenshot as an image record, not as clipped base64", () => {
		const entry = fixture.sessionManager.getEntry(fixture.ids.toolImage) as ReplicatedEntry;
		const shrunk = serializeReplicatedEntry(entry).value;
		expectBounded(shrunk);
		expect(valueAtPath(shrunk, ["message", "content", 1])).toEqual({
			type: "text",
			text: expect.stringMatching(/^\[image image\/png, .+ not sent\]$/),
		});
		const records = shrunk.collabElided ?? [];
		expect(records.map(r => [r.kind, r.path, r.mimeType])).toEqual([
			["image", ["message", "content", 1], "image/png"],
		]);
		const [record] = records;
		if (!record) throw new Error("expected an image record");
		expect(expectFetchable(entry, record)).toMatchObject({ type: "image", mimeType: "image/png" });
	});

	it("keeps records the entry already carries ahead of its own, once each", () => {
		// The host placeholders a whole oversized snapshot's images itself, then
		// shrinks each entry: those records must survive verbatim and not repeat.
		const original = toolResultEntry("prior", [imageBlock(2_000), { type: "text", text: "x".repeat(1_500_000) }]);
		const copy = structuredClone(original);
		expect(placeholdImagesForReplication(copy)).toBe(1);
		const imageRecords = structuredClone(copy.collabElided);
		const shrunk = serializeReplicatedEntry(copy).value;
		expectBounded(shrunk);
		const records = shrunk.collabElided ?? [];
		expect(records.map(r => [r.kind, r.path])).toEqual([
			["image", ["message", "content", 0]],
			["string", ["message", "content", 1, "text"]],
		]);
		expect(records[0]).toEqual(imageRecords?.[0] as CollabElided);
		for (const record of records) expectFetchable(original, record);
	});

	it("hashes a clipped array holding an image placeholder as the original array", () => {
		// The array record is fetched from the host's original, which still has
		// the image — hashing the placeholder copy would make it forever stale.
		const original = toolResultEntry(
			"mixed",
			Array.from({ length: 300 }, (_, i) =>
				i === 3 ? imageBlock(2_000) : { type: "text", text: "t".repeat(5_000) },
			),
		);
		const hostPlaceholdered = structuredClone(original);
		placeholdImagesForReplication(hostPlaceholdered);
		for (const input of [original, hostPlaceholdered]) {
			const shrunk = serializeReplicatedEntry(input).value;
			expectBounded(shrunk);
			const records = shrunk.collabElided ?? [];
			expect(records.map(r => [r.kind, r.path])).toEqual([
				["image", ["message", "content", 3]],
				["array", ["message", "content"]],
			]);
			for (const record of records) expectFetchable(original, record);
		}
	});

	it("addresses the original across an image-only array that lost its image", () => {
		// `details.images` loses its image outright, shifting later elements down.
		// Records inside, of, or around that array must still resolve on the
		// host's original, whoever removed the image.
		const figures = [{ type: "text", text: "figures" }];
		const chart = (text: string) => ({ type: "chart", text });
		const files: Record<string, number> = {};
		for (let i = 0; i < 20_000; i++) files[`src/generated/module-${i}/index.generated.ts`] = i;
		const cases: { entry: ReplicatedEntry; expected: [CollabElided["kind"], (string | number)[]][] }[] = [
			{
				entry: toolResultEntry("inside", figures, { images: [imageBlock(2_000), chart("c".repeat(1_500_000))] }),
				expected: [
					["image", ["message", "details", "images", 0]],
					["string", ["message", "details", "images", 1, "text"]],
				],
			},
			{
				entry: toolResultEntry("of", figures, {
					images: [imageBlock(2_000), ...Array.from({ length: 400 }, (_, i) => chart(`${i}`.padEnd(5_000, "c")))],
				}),
				expected: [
					["image", ["message", "details", "images", 0]],
					["array", ["message", "details", "images"]],
				],
			},
			{
				entry: toolResultEntry("around", figures, { images: [imageBlock(2_000)], files }),
				expected: [["entry", []]],
			},
		];
		for (const { entry: original, expected } of cases) {
			const hostPlaceholdered = structuredClone(original);
			expect(placeholdImagesForReplication(hostPlaceholdered)).toBe(1);
			for (const input of [original, hostPlaceholdered]) {
				const shrunk = serializeReplicatedEntry(input).value;
				expectBounded(shrunk);
				const records = shrunk.collabElided ?? [];
				expect(records.map(r => [r.kind, r.path])).toEqual(expected);
				for (const record of records) expectFetchable(original, record);
			}
		}
	});

	it("collapses more than 64 records into one entry-level record", () => {
		const entry = toolResultEntry(
			"many",
			Array.from({ length: 70 }, (_, i) => ({ type: "text", text: `${i}`.padEnd(20_000, "s") })),
		);
		const shrunk = serializeReplicatedEntry(entry).value;
		expectBounded(shrunk);
		expect(shrunk.type).toBe("message");
		const records = shrunk.collabElided ?? [];
		expect(records.map(r => [r.kind, r.path])).toEqual([["entry", []]]);
		const [record] = records;
		if (!record) throw new Error("expected an entry record");
		expect(expectFetchable(entry, record)).toBe(entry);
	});

	it("collapses image records with the rest, hashing the entry with its images", () => {
		const original = toolResultEntry("many-images", [
			...Array.from({ length: 70 }, (_, i) => imageBlock(1_000, i)),
			{ type: "text", text: "x".repeat(2_000_000) },
		]);
		const hostPlaceholdered = structuredClone(original);
		expect(placeholdImagesForReplication(hostPlaceholdered)).toBe(70);
		for (const input of [original, hostPlaceholdered]) {
			const shrunk = serializeReplicatedEntry(input).value;
			expectBounded(shrunk);
			const records = shrunk.collabElided ?? [];
			expect(records.map(r => [r.kind, r.path])).toEqual([["entry", []]]);
			const [record] = records;
			if (!record) throw new Error("expected an entry record");
			expectFetchable(original, record);
		}
	});
});
