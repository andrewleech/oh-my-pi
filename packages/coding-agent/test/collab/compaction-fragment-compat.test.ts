/**
 * Contract: the guest joins a deployed v19.4.0 fleet host that serves a large
 * Snapcompact archive as `compaction-fragment` frames. The frame sequence below is
 * written the way that host emits it: the guest's hello advertises
 * `compactionFragments: true`, the welcome's `entryCount` counts the fragmented
 * entry as one logical entry, snapshot fragments sit between `snapshot-chunk`
 * frames, and a live archive is fragmented while other live frames pass.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { generateRoomKey, importRoomKey } from "@oh-my-pi/pi-coding-agent/collab/crypto";
import { CollabGuestLink } from "@oh-my-pi/pi-coding-agent/collab/guest";
import { COLLAB_PROTO, type CollabFrame, formatCollabLink } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { CollabSocket } from "@oh-my-pi/pi-coding-agent/collab/relay-client";
import type { SessionEntry } from "@oh-my-pi/pi-coding-agent/session/session-entries";
import { defer, guestContext, RELAY_URL, runDeferred, sessionHeader } from "../helpers/tcodingagen21";
import { installInMemoryRelay, uninstallInMemoryRelay } from "./helpers/in-memory-relay";

/** What the deployed host slices fragments by (`COMPACTION_FRAGMENT_CHARS`). */
const FRAGMENT_CHARS = 64 * 1024;

beforeAll(installInMemoryRelay);

afterAll(async () => {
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

function archive(id: string, parentId: string, text: string): SessionEntry {
	return {
		type: "compaction",
		id,
		parentId,
		timestamp: "2026-06-20T00:00:01Z",
		summary: "archive 😀",
		firstKeptEntryId: parentId,
		tokensBefore: 100,
		method: "snapcompact",
		preserveData: {
			snapcompact: {
				text,
				frames: [{ data: "aGVsbG8=".repeat(20_000), mimeType: "image/png", cols: 64, rows: 40, chars: 4 }],
				totalChars: 100,
				truncatedChars: 0,
			},
		},
	} as SessionEntry;
}

/** The fleet host's `compactionFragments()`: the JSON cut by UTF-16 units, `byteLength` in UTF-8 bytes, no `reqId` outside history. */
type Fragment = Extract<CollabFrame, { t: "compaction-fragment" }>;

function fleetFragments(entry: SessionEntry, scope: "snapshot" | "live", transferId: string): Fragment[] {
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

describe("a deployed fleet host's compaction fragments", () => {
	it("restores a fragmented snapshot archive and applies a fragmented live archive in order", async () => {
		// A surrogate pair straddles a fragment boundary; the guest joins the string before decoding.
		const prefix = JSON.stringify(archive("snap", "before", "")).indexOf('"text":"') + '"text":"'.length;
		const text = `${"x".repeat(FRAGMENT_CHARS - prefix - 1)}😀 漢 ${"history ".repeat(30_000)}`;
		const before = message("before", null);
		const snap = archive("snap", before.id, text);
		const tail = message("tail", snap.id);
		const live = archive("live", tail.id, `live 😀 ${"tail ".repeat(40_000)}`);
		const afterLive = message("after-live", live.id);
		const snapFragments = fleetFragments(snap, "snapshot", "a".repeat(32));
		const liveFragments = fleetFragments(live, "live", "b".repeat(32));
		expect(snapFragments.length).toBeGreaterThan(2);
		expect(liveFragments.length).toBeGreaterThan(2);
		expect(snapFragments[0]!.data.charCodeAt(FRAGMENT_CHARS - 1)).toBe(0xd83d);

		const roomId = `room-${crypto.randomUUID()}`;
		const roomKey = generateRoomKey();
		const hostSocket = new CollabSocket({
			wsUrl: `${RELAY_URL}/r/${roomId}`,
			role: "host",
			key: await importRoomKey(roomKey),
		});
		const hellos: Extract<CollabFrame, { t: "hello" }>[] = [];
		const opened = Promise.withResolvers<void>();
		hostSocket.onOpen = () => opened.resolve();
		hostSocket.onFrame = frame => {
			if (frame.t !== "hello") return;
			hellos.push(frame);
			// The fleet host answers a fragment-capable guest with the welcome and then the snapshot train.
			hostSocket.send({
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
				entryCount: 3,
			});
			hostSocket.send({ t: "snapshot-chunk", entries: [before], final: false });
			for (const fragment of snapFragments) hostSocket.send(fragment);
			hostSocket.send({ t: "snapshot-chunk", entries: [tail], final: true });
		};
		hostSocket.connect();
		await opened.promise;

		let loaded: SessionEntry[] = [];
		const ingested: SessionEntry[] = [];
		const done = Promise.withResolvers<void>();
		const ctx = guestContext({
			session: {
				switchSession: async (replicaPath: string) => {
					const lines = (await Bun.file(replicaPath).text()).trimEnd().split("\n");
					loaded = lines.slice(1).map(line => JSON.parse(line) as SessionEntry);
					return true;
				},
				buildDisplaySessionContext: () => ({ messages: [] }),
				agent: { replaceMessages: () => {} },
			},
			sessionManager: {
				getEntry: (id: string) => loaded.find(entry => entry.id === id) ?? ingested.find(entry => entry.id === id),
				ingestReplicatedEntry: (entry: SessionEntry) => {
					ingested.push(entry);
					if (ingested.length === 2) done.resolve();
				},
			},
		});
		const guest = new CollabGuestLink(ctx);
		defer(() => {
			hostSocket.close();
			return guest.leave("test cleanup").catch(() => {});
		});
		await guest.join(formatCollabLink(RELAY_URL, roomId, roomKey));

		expect(hellos).toHaveLength(1);
		expect(hellos[0]!.compactionFragments).toBe(true);
		// The TUI guest never pages history, so it does not claim to read fragmented history pages.
		expect(hellos[0]!.historyCompactionFragments).toBeUndefined();
		expect(loaded).toEqual([before, snap, tail]);

		// A live archive's fragments are interleaved with later live traffic, which waits behind it.
		hostSocket.send(liveFragments[0]!);
		hostSocket.send({ t: "entry", entry: afterLive });
		for (const fragment of liveFragments.slice(1)) hostSocket.send(fragment);
		await done.promise;
		expect(ingested).toEqual([live, afterLive]);
	});
});
