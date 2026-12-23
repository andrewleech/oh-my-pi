/**
 * Contract: a Snapcompact archive too large for one frame crosses collab whole, as
 * ordered `compaction-fragment` frames, to a guest that advertised
 * `hello.compactionFragments` (and, for history pages, `historyCompactionFragments`);
 * any other guest is refused with the message the deployed fleet host gives rather
 * than sent a truncated archive. Archives persisted as frame blobs are read back in
 * first, and tail-first windows measure an archive at its wire size.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { importRoomKey } from "@oh-my-pi/pi-coding-agent/collab/crypto";
import { CollabHost } from "@oh-my-pi/pi-coding-agent/collab/host";
import { COLLAB_PROTO, type CollabFrame, parseCollabLink } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { CollabSocket } from "@oh-my-pi/pi-coding-agent/collab/relay-client";
import type { SessionEntry } from "@oh-my-pi/pi-coding-agent/session/session-entries";
import { CompactionFragmentAssembler } from "@oh-my-pi/pi-wire";
import { hostContext, runDeferred, sessionHeader } from "../helpers/tcodingagen21";
import { installInMemoryRelay, uninstallInMemoryRelay } from "./helpers/in-memory-relay";

const FRAGMENT_ERROR =
	"This session contains a large Snapcompact archive. Reconnect with a guest that supports compaction fragments.";
const BLOB_REF = `blob:sha256:${"ab".repeat(32)}`;
const FRAME_DATA = "aGVsbG8=".repeat(20_000);

type Fragment = Extract<CollabFrame, { t: "compaction-fragment" }>;
type Welcome = Extract<CollabFrame, { t: "welcome" }>;
type History = Extract<CollabFrame, { t: "history" }>;

beforeAll(installInMemoryRelay);

afterAll(async () => {
	try {
		await runDeferred();
	} finally {
		uninstallInMemoryRelay();
	}
});

const cleanups: (() => unknown)[] = [];

afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

function message(id: string, parentId: string | null, text = id): SessionEntry {
	return {
		type: "message",
		id,
		parentId,
		timestamp: "2026-09-13T00:00:00Z",
		message: { role: "user", content: text, timestamp: 0 },
	} as SessionEntry;
}

/** A Snapcompact compaction whose archive text alone is past the one-frame ceiling. */
function archive(id: string, parentId: string, data = FRAME_DATA): SessionEntry {
	return {
		type: "compaction",
		id,
		parentId,
		timestamp: "2026-09-13T00:00:01Z",
		summary: "Archived 😀 history",
		firstKeptEntryId: parentId,
		tokensBefore: 1000,
		method: "snapcompact",
		preserveData: {
			snapcompact: {
				text: `begin 漢😀\\"\n${"archive".repeat(170_000)} end`,
				frames: [{ data, mimeType: "image/png", cols: 64, rows: 40, chars: 4 }],
				totalChars: 123,
				truncatedChars: 0,
			},
		},
	} as SessionEntry;
}

interface Room {
	host: CollabHost;
	entries: SessionEntry[];
	append(entry: SessionEntry): void;
}

async function startRoom(
	entries: SessionEntry[],
	resolveFrameData?: (data: string) => { bytes: number; read(): string } | undefined,
): Promise<Room> {
	const header = sessionHeader("fragments");
	const ctx = hostContext(
		{
			sessionManager: {
				getHeader: () => header,
				getBranch: () => entries,
				...(resolveFrameData ? { resolveFrameData } : {}),
			},
		},
		{ header, entries },
	);
	const host = new CollabHost(ctx);
	await host.start("ws://localhost:8788");
	cleanups.push(() => host.stop("test done"));
	return {
		host,
		entries,
		append: entry => {
			entries.push(entry);
			ctx.sessionManager.onEntryAppended?.(entry as never);
		},
	};
}

interface Guest {
	socket: CollabSocket;
	frames: CollabFrame[];
	until(match: (frame: CollabFrame) => boolean, from?: number): Promise<CollabFrame>;
	send(frame: CollabFrame): void;
}

async function connect(
	room: Room,
	hello: {
		compactionFragments?: true;
		historyCompactionFragments?: true;
		snapshot?: { mode: "tail"; maxBytes: number };
	},
): Promise<Guest> {
	const parsed = parseCollabLink(room.host.link);
	if ("error" in parsed) throw new Error(parsed.error);
	const socket = new CollabSocket({ wsUrl: parsed.wsUrl, role: "guest", key: await importRoomKey(parsed.key) });
	cleanups.push(() => socket.close());
	const frames: CollabFrame[] = [];
	const waiters: { match: (frame: CollabFrame) => boolean; resolve: (frame: CollabFrame) => void }[] = [];
	socket.onFrame = frame => {
		frames.push(frame);
		const index = waiters.findIndex(waiter => waiter.match(frame));
		if (index >= 0) waiters.splice(index, 1)[0]?.resolve(frame);
	};
	socket.onOpen = () => socket.send({ t: "hello", proto: COLLAB_PROTO, name: "guest", ...hello });
	socket.connect();
	return {
		socket,
		frames,
		send: frame => socket.send(frame),
		until(match, from = 0) {
			const found = frames.slice(from).find(match);
			if (found) return Promise.resolve(found);
			const { promise, resolve } = Promise.withResolvers<CollabFrame>();
			waiters.push({ match, resolve });
			return promise;
		},
	};
}

/**
 * The entries `frames` deliver for `scope`, in order, the way a guest rebuilds them: chunk entries as
 * they arrive and each fragmented entry at the place its first fragment arrived.
 */
function delivered(frames: CollabFrame[], scope: "snapshot" | "live" | "history", reqId?: number): SessionEntry[] {
	const assembler = new CompactionFragmentAssembler();
	const slots = new Map<string, number>();
	const entries: (SessionEntry | undefined)[] = [];
	for (const frame of frames) {
		if (frame.t === "compaction-fragment" && frame.scope === scope) {
			expect(frame.reqId).toBe(reqId);
			expect(frame.data.length).toBeLessThanOrEqual(64 * 1024);
			if (!slots.has(frame.transferId)) {
				slots.set(frame.transferId, entries.length);
				entries.push(undefined);
			}
			// The wire entry type lacks the stored entry's closed unions; the host sent a stored entry.
			const entry = assembler.accept(frame) as SessionEntry | undefined;
			if (entry) entries[slots.get(frame.transferId)!] = entry;
		} else if (scope === "snapshot" && frame.t === "snapshot-chunk") {
			entries.push(...frame.entries);
		} else if (scope === "history" && frame.t === "history" && frame.reqId === reqId) {
			entries.push(...frame.entries);
		} else if (scope === "live" && frame.t === "entry") {
			entries.push(frame.entry);
		}
	}
	expect(assembler.pending).toBe(false);
	expect(entries.every(entry => entry !== undefined)).toBe(true);
	return entries as SessionEntry[];
}

describe("host serving compaction fragments", () => {
	it("fragments an oversized archive in a snapshot, between the chunks around it", async () => {
		const before = message("before", null);
		const big = archive("big", before.id);
		const after = message("after", big.id);
		const room = await startRoom([before, big, after]);
		const guest = await connect(room, { compactionFragments: true });
		await guest.until(frame => frame.t === "snapshot-chunk" && frame.final);

		const welcome = guest.frames.find((frame): frame is Welcome => frame.t === "welcome");
		// One logical entry per session entry, fragmented or not.
		expect(welcome?.entryCount).toBe(3);
		const sequence = guest.frames
			.filter(frame => frame.t === "snapshot-chunk" || frame.t === "compaction-fragment")
			.map(frame =>
				frame.t === "snapshot-chunk" ? `chunk:${frame.entries.map(e => e.id)}:${frame.final}` : "fragment",
			);
		expect(sequence[0]).toBe("chunk:before:false");
		expect(sequence.at(-1)).toBe("chunk:after:true");
		expect(sequence.slice(1, -1).every(step => step === "fragment")).toBe(true);
		expect(sequence.length).toBeGreaterThan(4);
		expect(delivered(guest.frames, "snapshot")).toEqual([before, big, after]);
		const first = guest.frames.find((frame): frame is Fragment => frame.t === "compaction-fragment");
		expect(first).toMatchObject({ scope: "snapshot", entryId: "big", part: 0 });
		expect("reqId" in (first ?? {})).toBe(false);
	});

	it("closes a snapshot that ends on a fragmented entry with an empty final chunk", async () => {
		const before = message("before", null);
		const big = archive("big", before.id);
		const room = await startRoom([before, big]);
		const guest = await connect(room, { compactionFragments: true });
		const final = (await guest.until(frame => frame.t === "snapshot-chunk" && frame.final)) as Extract<
			CollabFrame,
			{ t: "snapshot-chunk" }
		>;
		expect(final.entries).toEqual([]);
		expect(delivered(guest.frames, "snapshot")).toEqual([before, big]);
	});

	it("refuses a guest that cannot reassemble fragments instead of truncating the archive", async () => {
		const before = message("before", null);
		const room = await startRoom([before, archive("big", before.id)]);
		const guest = await connect(room, {});
		const refusal = await guest.until(frame => frame.t === "error");
		expect(refusal).toEqual({ t: "error", message: FRAGMENT_ERROR });
		expect(guest.frames.some(frame => frame.t === "snapshot-chunk" || frame.t === "compaction-fragment")).toBe(false);
	});

	it("sends a small archive inline, whatever the guest supports", async () => {
		const before = message("before", null);
		const small = {
			...archive("small", before.id),
			preserveData: { snapcompact: { text: "small", frames: [] } },
		} as SessionEntry;
		const room = await startRoom([before, small]);
		const guest = await connect(room, {});
		await guest.until(frame => frame.t === "snapshot-chunk" && frame.final);
		expect(guest.frames.some(frame => frame.t === "compaction-fragment")).toBe(false);
		expect(delivered(guest.frames, "snapshot")).toEqual([before, small]);
	});

	it("sends a live archive as fragments and says goodbye to a guest that cannot take them", async () => {
		const before = message("before", null);
		const room = await startRoom([before]);
		const modern = await connect(room, { compactionFragments: true });
		const legacy = await connect(room, {});
		await modern.until(frame => frame.t === "snapshot-chunk" && frame.final);
		await legacy.until(frame => frame.t === "snapshot-chunk" && frame.final);

		const big = archive("live", before.id);
		const next = message("next", big.id);
		room.append(big);
		room.append(next);
		await modern.until(frame => frame.t === "entry" && frame.entry.id === "next");
		await modern.until(frame => frame.t === "compaction-fragment" && frame.part === frame.parts - 1);
		// The entry that refers to the archive never overtakes its first fragment; later fragments may share the uplink with it.
		const firstFragment = modern.frames.findIndex(frame => frame.t === "compaction-fragment");
		const nextEntry = modern.frames.findIndex(frame => frame.t === "entry" && frame.entry.id === "next");
		expect(firstFragment).toBeGreaterThanOrEqual(0);
		expect(firstFragment).toBeLessThan(nextEntry);
		expect(delivered(modern.frames, "live")).toEqual([big, next]);
		expect(await legacy.until(frame => frame.t === "bye")).toEqual({ t: "bye", reason: FRAGMENT_ERROR });
		expect(legacy.frames.some(frame => frame.t === "compaction-fragment")).toBe(false);
	});

	it("moves a guest's leaf with a fragmented entry instead of sending a leaf frame ahead of its fragments", async () => {
		const before = message("before", null);
		const room = await startRoom([before]);
		const guest = await connect(room, { compactionFragments: true });
		const welcome = (await guest.until(frame => frame.t === "welcome")) as Welcome;
		expect(welcome.leafId).toBe("before");
		await guest.until(frame => frame.t === "snapshot-chunk" && frame.final);

		// The archive is the host's leaf. The guest takes that leaf from the entry once its fragments
		// are in, so no `leaf` frame may name it while they are still arriving.
		const big = archive("live", before.id);
		room.append(big);
		await guest.until(frame => frame.t === "compaction-fragment" && frame.part === frame.parts - 1);
		// A frame queued behind the fragments proves the host had its chance to send a `leaf` frame by now.
		const next = message("next", big.id);
		room.append(next);
		await guest.until(frame => frame.t === "entry" && frame.entry.id === "next");
		expect(guest.frames.filter(frame => frame.t === "leaf")).toEqual([]);
		expect(delivered(guest.frames, "live")).toEqual([big, next]);
	});

	it("reads persisted frame blobs back into the archive it sends", async () => {
		const before = message("before", null);
		const big = archive("big", before.id, BLOB_REF);
		const room = await startRoom([before, big], data =>
			data === BLOB_REF ? { bytes: FRAME_DATA.length, read: () => FRAME_DATA } : undefined,
		);
		const guest = await connect(room, { compactionFragments: true });
		await guest.until(frame => frame.t === "snapshot-chunk" && frame.final);
		expect(delivered(guest.frames, "snapshot")).toEqual([before, archive("big", before.id, FRAME_DATA)]);
	});

	it("refuses the join when a frame blob is missing rather than send a dangling reference", async () => {
		const before = message("before", null);
		const room = await startRoom([before, archive("big", before.id, BLOB_REF)], () => undefined);
		const guest = await connect(room, { compactionFragments: true });
		const refusal = await guest.until(frame => frame.t === "error");
		expect(refusal).toEqual({
			t: "error",
			message: "Could not resolve or serialize Snapcompact archive; join failed",
		});
		expect(guest.frames.some(frame => frame.t === "snapshot-chunk")).toBe(false);
	});

	it("weighs an archive at its wire size when it cuts a tail, and pages it in as history", async () => {
		const before = message("before", null);
		const big = archive("big", before.id);
		const tail = [message("u1", big.id), message("u2", "u1"), message("u3", "u2")];
		const room = await startRoom([before, big, ...tail]);

		const modern = await connect(room, {
			compactionFragments: true,
			historyCompactionFragments: true,
			snapshot: { mode: "tail", maxBytes: 4096 },
		});
		await modern.until(frame => frame.t === "snapshot-chunk" && frame.final);
		const welcome = modern.frames.find((frame): frame is Welcome => frame.t === "welcome");
		const startId = welcome?.history?.startId;
		expect(welcome?.history?.hasEarlier).toBe(true);
		// The shrinker would reduce the archive to a placeholder far under the budget; the window still leaves it out.
		expect(delivered(modern.frames, "snapshot").map(entry => entry.id)).not.toContain("big");

		modern.send({ t: "fetch-history", reqId: 7, before: startId!, maxBytes: 8 * 1024 * 1024 });
		const done = (await modern.until(frame => frame.t === "history" && frame.reqId === 7 && frame.final)) as History;
		expect(done.error).toBeUndefined();
		expect(delivered(modern.frames, "history", 7)).toEqual([
			before,
			big,
			...tail.slice(
				0,
				tail.findIndex(e => e.id === startId),
			),
		]);
		expect(modern.frames.some(frame => frame.t === "compaction-fragment" && frame.scope === "history")).toBe(true);

		// A guest that reads fragments in snapshots but not in history pages gets a terminal error for the page.
		const partial = await connect(room, { compactionFragments: true, snapshot: { mode: "tail", maxBytes: 4096 } });
		await partial.until(frame => frame.t === "snapshot-chunk" && frame.final);
		partial.send({ t: "fetch-history", reqId: 9, before: startId!, maxBytes: 8 * 1024 * 1024 });
		const refused = (await partial.until(frame => frame.t === "history" && frame.reqId === 9)) as History;
		expect(refused).toMatchObject({ final: true, entries: [], error: FRAGMENT_ERROR });
		expect(partial.frames.some(frame => frame.t === "compaction-fragment" && frame.scope === "history")).toBe(false);
	});
});
