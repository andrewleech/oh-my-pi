/**
 * Contract: the TUI guest's join and recovery paths leave it either on a replica that matches the host or on
 * its local session, never on a half-loaded replica and never driven by frames of a connection or hello it has
 * moved past. Drives a real `CollabGuestLink` against a scripted host over the in-memory relay.
 */
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fsp from "node:fs/promises";
import { generateRoomKey, importRoomKey } from "@oh-my-pi/pi-coding-agent/collab/crypto";
import { CollabGuestLink } from "@oh-my-pi/pi-coding-agent/collab/guest";
import { COLLAB_PROTO, type CollabFrame, formatCollabLink } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { CollabSocket } from "@oh-my-pi/pi-coding-agent/collab/relay-client";
import { AgentRegistry } from "@oh-my-pi/pi-coding-agent/registry/agent-registry";
import type { SessionEntry } from "@oh-my-pi/pi-coding-agent/session/session-entries";
import { guestContext } from "../helpers/tcodingagen21";
import { installInMemoryRelay, uninstallInMemoryRelay } from "./helpers/in-memory-relay";

const cleanups: (() => unknown)[] = [];
let mocks: { mockRestore(): void }[] = [];

beforeEach(() => {
	AgentRegistry.resetGlobalForTests();
	installInMemoryRelay();
	mocks = [spyOn(Bun, "write").mockResolvedValue(0), spyOn(fsp, "rename").mockResolvedValue(undefined)];
});

afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	for (const mock of mocks) mock.mockRestore();
	uninstallInMemoryRelay();
	AgentRegistry.resetGlobalForTests();
});

function messageEntry(id: string, parentId: string | null = null): SessionEntry {
	return {
		type: "message",
		id,
		parentId,
		timestamp: "2026-10-26T00:00:00Z",
		message: { role: "user", content: id, timestamp: 0 },
	};
}

function welcome(entryCount: number, leafId?: string | null): CollabFrame {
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
		...(leafId !== undefined && { leafId }),
	} as CollabFrame;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && Object.getPrototypeOf(value) === Object.prototype;
}

/** `over` laid onto `base`: plain objects merge, anything else replaces. */
function merge(base: Record<string, unknown>, over: Record<string, unknown>): Record<string, unknown> {
	const merged = { ...base };
	for (const [key, value] of Object.entries(over)) {
		const current = merged[key];
		merged[key] = isRecord(current) && isRecord(value) ? merge(current, value) : value;
	}
	return merged;
}

interface Options {
	/** Merged onto the guest's context. */
	ctx?: Record<string, unknown>;
	/** How the scripted host answers a hello; defaults to a one-entry welcome and snapshot. */
	answer?: (host: CollabSocket, peer: number) => void;
}

/** A guest joining a scripted host. `joined` settles with the join; `answer` can change per hello. */
async function startGuest(name: string, options: Options = {}) {
	const roomKey = generateRoomKey();
	const roomId = `guest-join-recovery-${name}`;
	const host = new CollabSocket({
		wsUrl: `ws://localhost:8788/r/${roomId}`,
		role: "host",
		key: await importRoomKey(roomKey),
	});
	cleanups.push(() => host.close());
	const opened = Promise.withResolvers<void>();
	host.onOpen = () => opened.resolve();
	const hellos: number[] = [];
	const room = {
		answer:
			options.answer ??
			((socket: CollabSocket, peer: number) => {
				socket.send(welcome(1), peer);
				socket.send({ t: "snapshot-chunk", entries: [messageEntry("snap-1")], final: true }, peer);
			}),
	};
	host.onFrame = (frame, peer) => {
		if (frame.t !== "hello") return;
		hellos.push(peer);
		room.answer(host, peer);
	};
	host.connect();
	await opened.promise;

	// The guest's own socket, to drive its handlers as the transport would.
	const sockets: CollabSocket[] = [];
	const connect = CollabSocket.prototype.connect;
	const connectSpy = spyOn(CollabSocket.prototype, "connect").mockImplementation(function (this: CollabSocket) {
		sockets.push(this);
		return connect.call(this);
	});
	cleanups.push(() => connectSpy.mockRestore());

	const errors: string[] = [];
	const statuses: string[] = [];
	const applied: string[] = [];
	const restored = Promise.withResolvers<void>();
	const ctx = guestContext(
		merge(
			{
				showError: (message: string) => void errors.push(message),
				showStatus: (message: string) => void statuses.push(message),
				sessionManager: { ingestReplicatedEntry: (entry: SessionEntry) => void applied.push(entry.id) },
				session: { switchSession: () => Promise.resolve(true), agent: { replaceMessages: () => {} } },
				showHookEditor: () => new Promise(() => {}),
			},
			options.ctx ?? {},
		),
	);
	// The guest hands the process back through setCollabGuest(undefined) once it restored the local session.
	const setCollabGuest = ctx.setCollabGuest.bind(ctx);
	Object.assign(ctx, {
		setCollabGuest: (guest: CollabGuestLink | undefined) => {
			setCollabGuest(guest);
			if (guest === undefined) restored.resolve();
		},
	});
	const guest = new CollabGuestLink(ctx);
	cleanups.push(() => guest.leave("test cleanup").catch(() => {}));
	const link = formatCollabLink("ws://localhost:8788", roomId, roomKey);
	const joined = guest.join(link);
	cleanups.push(() => joined.catch(() => {}));
	return {
		host,
		room,
		hellos,
		joined,
		errors,
		statuses,
		applied,
		restored: restored.promise,
		guestSocket: () => sockets[0] as CollabSocket,
	};
}

/** Resolve once every task queued so far has run, the guest's frame chain included. */
function settle(): Promise<void> {
	const { promise, resolve } = Promise.withResolvers<void>();
	setImmediate(resolve);
	return promise;
}

it("restores the local session when the host rejects a reconnect", async () => {
	const h = await startGuest("reject-reconnect");
	await h.joined;
	// The host asks for a resync and then refuses the guest's hello.
	h.room.answer = (socket, peer) => socket.send({ t: "error", message: "resync refused" }, peer);
	h.host.send({ t: "error", message: "rejoin", resync: true });
	await h.restored;
	expect(h.errors).toContain("Collab host: resync refused");
	expect(h.hellos).toHaveLength(2);
});

it.each([
	["fewer", 2, ["a"]],
	["more", 1, ["a", "b"]],
])("rejects a snapshot with %s entries than its welcome promised", async (_name, promised, entries) => {
	const h = await startGuest(`count-${promised}-${entries.length}`, {
		answer: (socket, peer) => {
			socket.send(welcome(promised), peer);
			socket.send({ t: "snapshot-chunk", entries: entries.map(id => messageEntry(id)), final: true }, peer);
		},
	});
	await expect(h.joined).rejects.toThrow("Snapshot entry count does not match the welcome");
	expect(h.applied).toEqual([]);
});

it("does not complete the join on a snapshot that lacks the host's leaf", async () => {
	const h = await startGuest("leaf-missing", {
		answer: (socket, peer) => {
			socket.send(welcome(1, "absent"), peer);
			socket.send({ t: "snapshot-chunk", entries: [messageEntry("snap-1")], final: true }, peer);
		},
	});
	// Each refusal asks the host for a fresh snapshot, until the rejoin budget runs out.
	await expect(h.joined).rejects.toThrow("its active branch is not in the snapshot");
	expect(h.hellos.length).toBeGreaterThan(1);
	expect(h.statuses).not.toContain("Joined collab session");
});

it.each([
	["a missing parent", [messageEntry("a", "gone")]],
	["a parent cycle", [messageEntry("a", "b"), messageEntry("b", "a")]],
])("refuses a snapshot whose active branch has %s and asks for another", async (name, entries) => {
	const h = await startGuest(`ancestry-${name.replaceAll(" ", "-")}`, {
		answer: (socket, peer) => {
			socket.send(welcome(entries.length, "a"), peer);
			socket.send({ t: "snapshot-chunk", entries, final: true }, peer);
		},
	});
	await expect(h.joined).rejects.toThrow("its active branch is not in the snapshot");
	expect(h.hellos.length).toBeGreaterThan(1);
	expect(h.statuses).not.toContain("Joined collab session");
});

it("rebuilds the model context from the host's branch once the snapshot's leaf is selected", async () => {
	// The host's leaf is "b"; "c" is an abandoned branch that happens to come last in the file.
	const entries = [messageEntry("a"), messageEntry("b", "a"), messageEntry("c", "a")];
	const log: string[] = [];
	const h = await startGuest("branch-context", {
		ctx: {
			sessionManager: {
				getEntry: (id: string) => entries.find(entry => entry.id === id),
				branch: (id: string) => void log.push(`branch ${id}`),
			},
			session: {
				buildDisplaySessionContext: () => {
					log.push("build context");
					return { messages: [] };
				},
				agent: { replaceMessages: () => void log.push("replace messages") },
			},
		},
		answer: (socket, peer) => {
			socket.send(welcome(entries.length, "b"), peer);
			socket.send({ t: "snapshot-chunk", entries, final: true }, peer);
		},
	});
	await h.joined;
	expect(log).toEqual(["branch b", "build context", "replace messages"]);
});

it("finishes a replayed branch change before it applies the frames behind it", async () => {
	const entries = [messageEntry("a"), messageEntry("b", "a")];
	const log: string[] = [];
	let leaf: string | null = "b";
	let renders = 0;
	const h = await startGuest("replayed-leaf", {
		ctx: {
			sessionManager: {
				getEntry: (id: string) => entries.find(entry => entry.id === id),
				getLeafId: () => leaf,
				branch: (id: string) => {
					leaf = id;
				},
				ingestReplicatedEntry: (entry: SessionEntry) => void log.push(`entry ${entry.id}`),
			},
			session: { buildDisplaySessionContext: () => ({ messages: [] }) },
			renderInitialMessages: async () => {
				// The join's own redraw is the first; the one that follows belongs to the replayed leaf frame.
				if (++renders === 1) return;
				log.push("redraw start");
				await Promise.resolve();
				log.push("redraw end");
			},
		},
		answer: (socket, peer) => {
			socket.send(welcome(entries.length, "b"), peer);
			// Live frames that arrive behind the welcome wait for the snapshot and replay after it.
			socket.send({ t: "leaf", leafId: "a" }, peer);
			socket.send({ t: "entry", entry: messageEntry("c", "a") }, peer);
			socket.send({ t: "snapshot-chunk", entries, final: true }, peer);
		},
	});
	await h.joined;
	expect(log).toEqual(["redraw start", "redraw end", "entry c"]);
});

it("holds a replayed host dialog open through the snapshot's transcript redraw", async () => {
	const presented = Promise.withResolvers<AbortSignal>();
	const h = await startGuest("dialog", {
		ctx: {
			showHookSelector: (_title: string, _options: unknown, opts: { signal: AbortSignal }) => {
				presented.resolve(opts.signal);
				return new Promise(() => {});
			},
		},
		answer: (socket, peer) => {
			socket.send(welcome(1), peer);
			socket.send({ t: "ui-request", request: { reqId: 7, kind: "select", title: "pick", options: [{ label: "a" }] } }, peer);
			socket.send({ t: "snapshot-chunk", entries: [messageEntry("snap-1")], final: true }, peer);
		},
	});
	await h.joined;
	expect((await presented.promise).aborted).toBe(false);
});

it("saves an unsaved local session before the replica replaces it, and only then", async () => {
	const log: string[] = [];
	const secondLoad = Promise.withResolvers<void>();
	const h = await startGuest("on-disk", {
		ctx: {
			sessionManager: {
				getSessionFile: () => "/local/session.jsonl",
				ensureOnDisk: () => {
					log.push("ensureOnDisk");
					return Promise.resolve();
				},
			},
			session: {
				switchSession: () => {
					log.push("switchSession");
					if (log.filter(entry => entry === "switchSession").length === 2) secondLoad.resolve();
					return Promise.resolve(true);
				},
			},
		},
	});
	await h.joined;
	// A resync loads the replica again, with the return point already saved.
	h.host.send(welcome(1));
	h.host.send({ t: "snapshot-chunk", entries: [messageEntry("snap-2")], final: true });
	await secondLoad.promise;
	expect(log).toEqual(["ensureOnDisk", "switchSession", "switchSession"]);
});

it("counts each replayed host question behind a welcome as snapshot progress, within a bound", async () => {
	const timeouts = spyOn(globalThis, "setTimeout");
	cleanups.push(() => timeouts.mockRestore());
	const progressTimers = (): number => timeouts.mock.calls.filter(([, delay]) => delay === 30_000).length;
	const barrier = Promise.withResolvers<number>();
	let before = 0;
	const h = await startGuest("ask-prefix", {
		ctx: {
			showError: (message: string) => {
				if (message === "Collab host: barrier") barrier.resolve(progressTimers() - before);
			},
		},
	});
	await h.joined;
	// A resync: the welcome and a run of replayed questions, then an error that is applied as soon as it arrives,
	// so it marks the point where every question before it was handled.
	h.room.answer = () => {};
	before = progressTimers();
	h.host.send(welcome(1));
	for (let reqId = 0; reqId < 70; reqId++) {
		h.host.send({ t: "ui-request", request: { reqId, kind: "editor", title: "pending" } });
	}
	h.host.send({ t: "error", message: "barrier" });
	// The welcome armed the snapshot timer once, and each of the first 64 questions armed it again; no more.
	expect(await barrier.promise).toBe(1 + 64);
});

it.each(["after", "before"] as const)(
	"ends the session on a goodbye delivered %s a reconnecting close",
	async order => {
		const h = await startGuest(`bye-${order}`);
		await h.joined;
		const socket = h.guestSocket();
		if (order === "after") {
			socket.onClose?.("connection lost", true);
			socket.onFrame?.({ t: "bye", reason: "host stopped" }, 0);
		} else {
			socket.onFrame?.({ t: "bye", reason: "host stopped" }, 0);
			socket.onClose?.("connection lost", true);
		}
		await h.restored;
		expect(h.statuses).toContain("Collab session ended (host stopped)");
	},
);

it("discards a frame queued behind a connection that has since closed", async () => {
	const h = await startGuest("closed-connection");
	await h.joined;
	h.applied.length = 0;
	const socket = h.guestSocket();
	socket.onFrame?.({ t: "entry", entry: messageEntry("late") }, 0);
	socket.onClose?.("connection lost", true);
	await settle();
	expect(h.applied).toEqual([]);
});
