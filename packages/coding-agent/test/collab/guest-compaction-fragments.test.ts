/**
 * Contract: the guest rebuilds compaction entries sent as `compaction-fragment` frames. A transfer
 * takes the place its first fragment arrived in, relative to the frames around it, so live frames
 * that follow wait behind it; a welcome or a rejoin discards whatever was in flight, and a malformed
 * transfer ends in a fresh hello rather than a corrupt replica.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { generateRoomKey, importRoomKey } from "@oh-my-pi/pi-coding-agent/collab/crypto";
import { CollabGuestLink } from "@oh-my-pi/pi-coding-agent/collab/guest";
import { COLLAB_PROTO, type CollabFrame, formatCollabLink } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { CollabSocket } from "@oh-my-pi/pi-coding-agent/collab/relay-client";
import type { SessionEntry } from "@oh-my-pi/pi-coding-agent/session/session-entries";
import { defer, guestContext, RELAY_URL, runDeferred, sessionHeader } from "../helpers/tcodingagen21";
import { installInMemoryRelay, uninstallInMemoryRelay } from "./helpers/in-memory-relay";

const FRAGMENT_CHARS = 64 * 1024;

type Fragment = Extract<CollabFrame, { t: "compaction-fragment" }>;
type Welcome = Extract<CollabFrame, { t: "welcome" }>;

// Each test gets its own relay: it is one shared room, so a host left over from an earlier test
// would answer into this test's guest with a key it cannot open.
beforeEach(installInMemoryRelay);

afterEach(async () => {
	try {
		await runDeferred();
	} finally {
		uninstallInMemoryRelay();
	}
});

function message(id: string, parentId: string | null): SessionEntry {
	return {
		type: "message",
		id,
		parentId,
		timestamp: "2026-06-20T00:00:00Z",
		message: { role: "user", content: id, timestamp: 0 },
	} as SessionEntry;
}

function archive(id: string, parentId: string): SessionEntry {
	return {
		type: "compaction",
		id,
		parentId,
		timestamp: "2026-06-20T00:00:01Z",
		summary: `archive ${id}`,
		firstKeptEntryId: parentId,
		tokensBefore: 100,
		method: "snapcompact",
		preserveData: {
			snapcompact: { text: `${id} 😀 ${"y".repeat(150_000)}`, frames: [], totalChars: 1, truncatedChars: 0 },
		},
	} as SessionEntry;
}

function fragments(entry: SessionEntry, scope: "snapshot" | "live", transferId: string): Fragment[] {
	const json = JSON.stringify(entry);
	const parts = Math.ceil(json.length / FRAGMENT_CHARS);
	return Array.from({ length: parts }, (_, part) => ({
		t: "compaction-fragment",
		transferId,
		scope,
		entryId: entry.id,
		part,
		parts,
		byteLength: Buffer.byteLength(json, "utf8"),
		data: json.slice(part * FRAGMENT_CHARS, (part + 1) * FRAGMENT_CHARS),
	}));
}

interface Room {
	guest: CollabGuestLink;
	hostSocket: CollabSocket;
	/** Hellos the host received, oldest first. */
	hellos: Extract<CollabFrame, { t: "hello" }>[];
	/** Resolves once the host has received `count` hellos. */
	helloCount(count: number): Promise<void>;
	/** Entries the guest ingested live, in order. */
	ingested: SessionEntry[];
	/** Leaves the guest selected on its replica, in order. */
	branched: string[];
	errors: string[];
	send(frame: CollabFrame): void;
	welcome(over?: Partial<Welcome>): void;
	/** Resolves once every frame sent before it has been applied. */
	barrier(): Promise<void>;
	join: Promise<void>;
}

/**
 * A scripted host that answers each hello with a welcome over `entries` (none by default), and a
 * guest joined to it. `snapshot` runs after the first welcome, before the join can finish.
 */
async function room(snapshot?: (send: Room["send"]) => void, entries: SessionEntry[] = []): Promise<Room> {
	const roomId = `room-${crypto.randomUUID()}`;
	const roomKey = generateRoomKey();
	const hostSocket = new CollabSocket({
		wsUrl: `${RELAY_URL}/r/${roomId}`,
		role: "host",
		key: await importRoomKey(roomKey),
	});
	const hellos: Room["hellos"] = [];
	const helloWaiters: { count: number; resolve: () => void }[] = [];
	const send: Room["send"] = frame => hostSocket.send(frame);
	const welcome: Room["welcome"] = over =>
		send({
			t: "welcome",
			proto: COLLAB_PROTO,
			header: sessionHeader("remote-session"),
			state: {
				isStreaming: false,
				queuedMessageCount: 0,
				sessionName: "host session",
				cwd: "/tmp",
				participants: [{ name: "Host", role: "host" }],
			},
			agents: [],
			entryCount: entries.length,
			...over,
		});
	const opened = Promise.withResolvers<void>();
	hostSocket.onOpen = () => opened.resolve();
	hostSocket.onFrame = frame => {
		if (frame.t !== "hello") return;
		hellos.push(frame);
		for (const waiter of helloWaiters.filter(w => hellos.length >= w.count)) waiter.resolve();
		welcome();
		if (hellos.length === 1) snapshot?.(send);
	};
	hostSocket.connect();
	await opened.promise;

	const ingested: SessionEntry[] = [];
	const errors: string[] = [];
	const branched: string[] = [];
	let leaf: string | null = null;
	const sentinels = new Map<string, () => void>();
	let seq = 0;
	const ctx = guestContext({
		showError: (text: string) => {
			errors.push(text);
			for (const [sentinel, resolve] of sentinels) {
				if (!text.includes(sentinel)) continue;
				sentinels.delete(sentinel);
				resolve();
				return;
			}
		},
		session: {
			buildDisplaySessionContext: () => ({ messages: [] }),
			agent: { replaceMessages: () => {} },
		},
		sessionManager: {
			getEntry: (id: string) => ingested.find(entry => entry.id === id),
			ingestReplicatedEntry: (entry: SessionEntry) => ingested.push(entry),
			getLeafId: () => leaf,
			branch: (id: string) => {
				leaf = id;
				branched.push(id);
			},
		},
	});
	const guest = new CollabGuestLink(ctx);
	defer(() => {
		hostSocket.close();
		return guest.leave("test cleanup").catch(() => {});
	});
	const join = guest.join(formatCollabLink(RELAY_URL, roomId, roomKey));
	join.catch(() => {});
	return {
		guest,
		hostSocket,
		hellos,
		helloCount: count => {
			if (hellos.length >= count) return Promise.resolve();
			const { promise, resolve } = Promise.withResolvers<void>();
			helloWaiters.push({ count, resolve });
			return promise;
		},
		ingested,
		branched,
		errors,
		send,
		welcome,
		join,
		barrier() {
			const sentinel = `__barrier_${++seq}__`;
			const { promise, resolve } = Promise.withResolvers<void>();
			sentinels.set(sentinel, resolve);
			// A pre-welcome error would fail a join; a barrier is only sent to a joined guest.
			send({ t: "error", message: sentinel });
			return promise;
		},
	};
}

describe("guest compaction transfers", () => {
	it("holds live frames behind interleaved live transfers and applies each in arrival order", async () => {
		const joined = await room();
		await joined.join;
		const first = archive("first", "root");
		const second = archive("second", "root");
		const a = fragments(first, "live", "a".repeat(32));
		const b = fragments(second, "live", "b".repeat(32));
		const plain = message("plain", "root");
		const later = message("later", "root");
		expect(a.length).toBeGreaterThan(2);

		joined.send(a[0]!);
		joined.send({ t: "entry", entry: plain });
		joined.send(b[0]!);
		for (const fragment of b.slice(1)) joined.send(fragment);
		joined.send({ t: "entry", entry: later });
		for (const fragment of a.slice(1)) joined.send(fragment);
		await joined.barrier();
		// `second` is complete before `first`, but `first` holds the head of the queue.
		expect(joined.ingested.map(entry => entry.id)).toEqual(["first", "plain", "second", "later"]);
		expect(joined.ingested[0]).toEqual(first);
		expect(joined.ingested[2]).toEqual(second);
	});

	it("applies a leaf frame behind a live transfer only once the entry it names is in", async () => {
		const joined = await room();
		await joined.join;
		const big = archive("big", "root");
		const frames = fragments(big, "live", "i".repeat(32));
		expect(frames.length).toBeGreaterThan(2);

		joined.send(frames[0]!);
		// The host's leaf is the archive still arriving: the guest does not hold it yet.
		joined.send({ t: "leaf", leafId: big.id });
		for (const fragment of frames.slice(1)) joined.send(fragment);
		await joined.barrier();
		expect(joined.ingested.map(entry => entry.id)).toEqual(["big"]);
		expect(joined.branched).toEqual(["big"]);
		expect(joined.hellos).toHaveLength(1);
		expect(joined.errors.filter(error => !error.includes("__barrier_"))).toEqual([]);
	});

	it("loads the replica again when a held leaf frame names an entry the replica lacks", async () => {
		const joined = await room();
		await joined.join;
		const frames = fragments(archive("big", "root"), "live", "j".repeat(32));
		joined.send(frames[0]!);
		joined.send({ t: "leaf", leafId: "elsewhere" });
		for (const fragment of frames.slice(1)) joined.send(fragment);
		await joined.helloCount(2);
		expect(joined.branched).toEqual([]);
	});

	it("applies live traffic that arrived behind the snapshot, and its fragmented entries, once the replica is active", async () => {
		const before = message("before", null);
		const snap = archive("snap", before.id);
		const snapFragments = fragments(snap, "snapshot", "c".repeat(32));
		const live = archive("live", snap.id);
		const liveFragments = fragments(live, "live", "d".repeat(32));
		const liveNext = message("live-next", live.id);
		const joined = await room(
			send => {
				send({ t: "snapshot-chunk", entries: [before], final: false });
				send(snapFragments[0]!);
				// Live traffic overtakes the rest of the snapshot.
				send(liveFragments[0]!);
				send({ t: "entry", entry: liveNext });
				for (const fragment of snapFragments.slice(1)) send(fragment);
				for (const fragment of liveFragments.slice(1)) send(fragment);
			},
			[before, snap],
		);
		await joined.join;
		await joined.barrier();
		expect(joined.ingested).toEqual([live, liveNext]);
	});

	it("ends a join whose snapshot chunk arrives in the middle of a snapshot transfer", async () => {
		const before = message("before", null);
		const snap = archive("snap", before.id);
		const frames = fragments(snap, "snapshot", "e".repeat(32));
		const joined = await room(
			send => {
				send({ t: "snapshot-chunk", entries: [before], final: false });
				send(frames[0]!);
				send({ t: "snapshot-chunk", entries: [message("intruder", before.id)], final: true });
			},
			[before, snap, message("intruder", before.id)],
		);
		await expect(joined.join).rejects.toThrow("interleaved");
	});

	it("rejoins when a live transfer is malformed, ignoring its remaining fragments", async () => {
		const joined = await room();
		await joined.join;
		const broken = fragments(archive("broken", "root"), "live", "f".repeat(32));
		joined.send(broken[0]!);
		// Out of order: part 2 where part 1 is due.
		joined.send(broken[2]!);
		await joined.helloCount(2);
		// The rest of the abandoned transfer is still on its way to the guest, then a good one follows.
		for (const fragment of broken.slice(1)) joined.send(fragment);
		const good = archive("good", "root");
		for (const fragment of fragments(good, "live", "g".repeat(32))) joined.send(fragment);
		await joined.barrier();
		expect(joined.hellos).toHaveLength(2);
		expect(joined.ingested.map(entry => entry.id)).toEqual(["good"]);
	});

	it("discards a transfer in flight when a replacement welcome arrives", async () => {
		const joined = await room();
		await joined.join;
		const stale = fragments(archive("stale", "root"), "live", "h".repeat(32));
		joined.send(stale[0]!);
		joined.send({ t: "entry", entry: message("held", "root") });
		// A resync: the held frame belonged to the old snapshot, and so does the transfer's tail.
		joined.welcome();
		for (const fragment of stale.slice(1)) joined.send(fragment);
		const fresh = message("fresh", "root");
		joined.send({ t: "entry", entry: fresh });
		await joined.barrier();
		expect(joined.ingested).toEqual([fresh]);
	});
});
