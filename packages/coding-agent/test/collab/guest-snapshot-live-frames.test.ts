/**
 * Contract: live frames the host sends between a `welcome` and its final
 * `snapshot-chunk` follow that snapshot. The TUI guest applies them once the
 * snapshot is loaded, on the first join and on a resync alike, instead of
 * dropping them before the replica exists or applying them to a replica the
 * snapshot then replaces.
 */
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fsp from "node:fs/promises";
import { generateRoomKey, importRoomKey } from "@oh-my-pi/pi-coding-agent/collab/crypto";
import { CollabGuestLink } from "@oh-my-pi/pi-coding-agent/collab/guest";
import { COLLAB_PROTO, type CollabFrame, formatCollabLink } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { CollabSocket } from "@oh-my-pi/pi-coding-agent/collab/relay-client";
import type { InteractiveModeContext } from "@oh-my-pi/pi-coding-agent/modes/types";
import { AgentRegistry } from "@oh-my-pi/pi-coding-agent/registry/agent-registry";
import type { SessionEntry } from "@oh-my-pi/pi-coding-agent/session/session-entries";
import { guestContext } from "../helpers/tcodingagen21";
import { installInMemoryRelay, uninstallInMemoryRelay } from "./helpers/in-memory-relay";

function messageEntry(id: string): SessionEntry {
	return {
		type: "message",
		id,
		parentId: null,
		timestamp: "2026-10-26T00:00:00Z",
		message: { role: "user", content: id, timestamp: 0 },
	};
}

function welcome(entryCount: number): CollabFrame {
	return {
		t: "welcome",
		proto: COLLAB_PROTO,
		header: { type: "session", id: "remote-session", timestamp: "2026-10-26T00:00:00Z", cwd: "/tmp" },
		state: {
			isStreaming: false,
			queuedMessageCount: 0,
			sessionName: "host session",
			cwd: "/tmp",
			participants: [{ name: "Host", role: "host" }],
		},
		agents: [],
		entryCount,
	} as CollabFrame;
}

/**
 * Records the order of replica loads and entry applies; `onApply` sees each
 * applied entry id, and `dispatched` each event the guest feeds its UI.
 */
function makeGuestContext(
	log: string[],
	onApply: (id: string) => void,
	dispatched: string[] = [],
): InteractiveModeContext {
	return guestContext({
		sessionManager: {
			ingestReplicatedEntry: (entry: SessionEntry) => {
				log.push(`apply ${entry.id}`);
				onApply(entry.id);
			},
		},
		session: {
			switchSession: () => {
				log.push("load snapshot");
				return Promise.resolve(true);
			},
			agent: { replaceMessages: () => {} },
		},
		eventController: {
			dispatchMainEvent: (event: {
				type: string;
				message?: { content?: { text?: string }[] };
				assistantMessageEvent?: { type: string; delta?: string };
			}) => {
				const update = event.assistantMessageEvent;
				const detail =
					event.type === "message_update"
						? ` ${event.message?.content?.[0]?.text} ${update?.type}:${update?.delta}`
						: "";
				dispatched.push(`${event.type}${detail}`);
				return Promise.resolve();
			},
		},
	});
}

beforeEach(() => {
	AgentRegistry.resetGlobalForTests();
	installInMemoryRelay();
});

afterEach(() => {
	uninstallInMemoryRelay();
	AgentRegistry.resetGlobalForTests();
});

it("applies live frames received behind a welcome after its snapshot", async () => {
	const writeSpy = spyOn(Bun, "write").mockResolvedValue(0);
	const renameSpy = spyOn(fsp, "rename").mockResolvedValue(undefined);
	const roomId = "snapshot-live-frames-1";
	const roomKey = generateRoomKey();
	const key = await importRoomKey(roomKey);
	const hostSocket = new CollabSocket({ wsUrl: `ws://localhost:8788/r/${roomId}`, role: "host", key });
	const hostOpen = Promise.withResolvers<void>();
	hostSocket.onOpen = () => hostOpen.resolve();
	hostSocket.onFrame = (frame, fromPeer) => {
		if (frame.t !== "hello") return;
		hostSocket.send(welcome(1), fromPeer);
		hostSocket.send({ t: "entry", entry: messageEntry("live-1") });
		hostSocket.send({ t: "snapshot-chunk", entries: [messageEntry("snap-1")], final: true }, fromPeer);
	};
	hostSocket.connect();
	await hostOpen.promise;

	const log: string[] = [];
	const lastApplied = Promise.withResolvers<void>();
	const guest = new CollabGuestLink(
		makeGuestContext(log, id => {
			if (id === "live-3") lastApplied.resolve();
		}),
	);
	try {
		await guest.join(formatCollabLink("ws://localhost:8788", roomId, roomKey));
		expect(log).toEqual(["load snapshot", "apply live-1"]);

		// A host resync: a fresh welcome to a guest that is already live.
		const before = log.length;
		hostSocket.send(welcome(1));
		hostSocket.send({ t: "entry", entry: messageEntry("live-2") });
		hostSocket.send({ t: "snapshot-chunk", entries: [messageEntry("snap-2")], final: true });
		hostSocket.send({ t: "entry", entry: messageEntry("live-3") });
		await lastApplied.promise;
		expect(log.slice(before)).toEqual(["load snapshot", "apply live-2", "apply live-3"]);
	} finally {
		hostSocket.close();
		writeSpy.mockRestore();
		renameSpy.mockRestore();
		await guest.leave("test cleanup").catch(() => {});
	}
});

function assistantEvent(
	type: "message_start" | "message_update" | "message_end",
	text: string,
	delta?: { kind: "text_delta" | "thinking_delta"; text: string },
): CollabFrame {
	const message = { role: "assistant", content: [{ type: "text", text }] };
	const assistantMessageEvent = delta && { type: delta.kind, contentIndex: 0, delta: delta.text, partial: message };
	return { t: "event", event: { type, message, assistantMessageEvent } } as CollabFrame;
}

function textDelta(text: string): { kind: "text_delta"; text: string } {
	return { kind: "text_delta", text };
}

it("merges buffered updates of a message while the snapshot loads, keeping every delta", async () => {
	const writeSpy = spyOn(Bun, "write").mockResolvedValue(0);
	const renameSpy = spyOn(fsp, "rename").mockResolvedValue(undefined);
	const roomId = "snapshot-live-frames-2";
	const roomKey = generateRoomKey();
	const key = await importRoomKey(roomKey);
	const hostSocket = new CollabSocket({ wsUrl: `ws://localhost:8788/r/${roomId}`, role: "host", key });
	const hostOpen = Promise.withResolvers<void>();
	hostSocket.onOpen = () => hostOpen.resolve();
	hostSocket.onFrame = (frame, fromPeer) => {
		if (frame.t !== "hello") return;
		hostSocket.send(welcome(1), fromPeer);
		hostSocket.send(assistantEvent("message_update", "a1", textDelta("a1")));
		hostSocket.send(assistantEvent("message_update", "a1a2", textDelta("a2")));
		hostSocket.send({ t: "agents", agents: [] });
		hostSocket.send(assistantEvent("message_update", "a1a2a3", textDelta("a3")));
		// Another delta kind does not merge.
		hostSocket.send(assistantEvent("message_update", "a1a2a3", { kind: "thinking_delta", text: "t4" }));
		hostSocket.send(assistantEvent("message_end", "a1a2a3"));
		hostSocket.send(assistantEvent("message_start", ""));
		hostSocket.send(assistantEvent("message_update", "b1", textDelta("b1")));
		hostSocket.send(assistantEvent("message_update", "b1b2", textDelta("b2")));
		hostSocket.send({ t: "snapshot-chunk", entries: [messageEntry("snap-1")], final: true }, fromPeer);
	};
	hostSocket.connect();
	await hostOpen.promise;

	const dispatched: string[] = [];
	const guest = new CollabGuestLink(makeGuestContext([], () => {}, dispatched));
	try {
		await guest.join(formatCollabLink("ws://localhost:8788", roomId, roomKey));
		// The first start is the guest's own, for a message whose start predates the snapshot.
		expect(dispatched).toEqual([
			"message_start",
			"message_update a1a2a3 text_delta:a1a2a3",
			"message_update a1a2a3 thinking_delta:t4",
			"message_end",
			"message_start",
			"message_update b1b2 text_delta:b1b2",
		]);
	} finally {
		hostSocket.close();
		writeSpy.mockRestore();
		renameSpy.mockRestore();
		await guest.leave("test cleanup").catch(() => {});
	}
});

/** A host that welcomes a guest with `entryCount` entries and then waits for the test to send its snapshot. */
async function holdingHost(roomId: string, entryCount: number) {
	const roomKey = generateRoomKey();
	const hostSocket = new CollabSocket({
		wsUrl: `ws://localhost:8788/r/${roomId}`,
		role: "host",
		key: await importRoomKey(roomKey),
	});
	const opened = Promise.withResolvers<void>();
	const hello = Promise.withResolvers<number>();
	const received: CollabFrame[] = [];
	hostSocket.onOpen = () => opened.resolve();
	hostSocket.onFrame = (frame, fromPeer) => {
		received.push(frame);
		if (frame.t !== "hello") return;
		hostSocket.send(welcome(entryCount), fromPeer);
		hello.resolve(fromPeer);
	};
	hostSocket.connect();
	await opened.promise;
	return {
		hostSocket,
		received,
		hello: hello.promise,
		link: formatCollabLink("ws://localhost:8788", roomId, roomKey),
	};
}

it("answers a transcript read while the snapshot is still loading", async () => {
	const writeSpy = spyOn(Bun, "write").mockResolvedValue(0);
	const renameSpy = spyOn(fsp, "rename").mockResolvedValue(undefined);
	const { hostSocket, received, hello, link } = await holdingHost("snapshot-live-frames-transcript", 1);
	const guest = new CollabGuestLink(makeGuestContext([], () => {}));
	try {
		const joined = guest.join(link);
		const peer = await hello;
		const read = guest.hubRemote.readTranscript("agent-1", 0);
		const request = await Bun.sleep(20).then(() => received.find(frame => frame.t === "fetch-transcript"));
		if (request?.t !== "fetch-transcript") throw new Error("the guest never asked for the transcript");
		// The reply overtakes the snapshot, which has not started.
		hostSocket.send({ t: "transcript", reqId: request.reqId, text: "tail", newSize: 4 }, peer);
		expect(await read).toMatchObject({ text: "tail", newSize: 4 });
		hostSocket.send({ t: "snapshot-chunk", entries: [messageEntry("snap-1")], final: true }, peer);
		await joined;
	} finally {
		hostSocket.close();
		writeSpy.mockRestore();
		renameSpy.mockRestore();
		await guest.leave("test cleanup").catch(() => {});
	}
});

it("ends the session on a goodbye that arrives ahead of the snapshot's chunks", async () => {
	const writeSpy = spyOn(Bun, "write").mockResolvedValue(0);
	const renameSpy = spyOn(fsp, "rename").mockResolvedValue(undefined);
	const { hostSocket, hello, link } = await holdingHost("snapshot-live-frames-bye", 2);
	const statuses: string[] = [];
	const guest = new CollabGuestLink(guestContext({ showStatus: (message: string) => void statuses.push(message) }));
	try {
		const joined = guest.join(link);
		const settled = joined.then(
			() => "joined",
			(err: Error) => err.message,
		);
		const peer = await hello;
		hostSocket.send({ t: "bye", reason: "host left" }, peer);
		expect(await settled).toBe("Collab join cancelled");
		expect(statuses).toContain("Collab session ended (host left)");
	} finally {
		hostSocket.close();
		writeSpy.mockRestore();
		renameSpy.mockRestore();
		await guest.leave("test cleanup").catch(() => {});
	}
});
