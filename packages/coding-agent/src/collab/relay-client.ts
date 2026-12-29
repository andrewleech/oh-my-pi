/**
 * Client-side WebSocket wrapper for collab live-session sharing.
 *
 * Connects to a relay room, seals/opens AES-GCM frames, and reconnects with
 * exponential backoff on transient drops. Guests also survive the relay's
 * host-drop room teardown while the host recreates the room, and a host whose
 * connection dropped outlasts the relay still holding that connection; other
 * fatal relay close codes (host conflict, room full) and guest decryption
 * failures never reconnect. Hosts discard undecryptable guest frames without
 * closing the room.
 */
import { getProxyForUrl } from "@oh-my-pi/pi-ai/utils/proxy";
import { logger } from "@oh-my-pi/pi-utils";
import { sealText } from "@oh-my-pi/pi-utils/aes-gcm";
import { RelayRetry } from "@oh-my-pi/pi-wire/relay-retry";
import { open } from "./crypto";
import type { CollabFrame, EncodedFrame, RelayControlMessage } from "./protocol";
import { packEnvelope, unpackEnvelope } from "./protocol";

const RELAY_CLOSE_REASONS: Record<number, string> = {
	4001: "room closed",
	4004: "no such room",
	4009: "a host is already connected for this room",
	4029: "room is full",
};

/**
 * How long after a transient drop a host keeps retrying the relay's duplicate-host
 * close (4009). The client can see its connection end before the relay does, and
 * the relay refuses the reconnect until its liveness check retires the old socket:
 * the public relay took about 40 s for a connection that went silent, and Bun's
 * default WebSocket idle timeout, which the reference relay inherits, is 120 s. A
 * refusal after this window, or on a first connect, is a real second host.
 */
export const HOST_RECLAIM_WINDOW_MS = 150_000;
/**
 * Backoff cap for those reclaim retries. Each one is a single upgrade the relay
 * refuses at once, so a short cap costs little and lands the reclaim within a few
 * seconds of the relay retiring the old socket instead of up to 30 s later.
 */
export const HOST_RECLAIM_BACKOFF_MAX_MS = 5_000;
/**
 * How long a reclaim-time open stays provisional. The relay refuses a duplicate
 * host from its open handler, so the 4009 close frame follows the upgrade
 * response directly; an open that outlives this (or delivers any relay message
 * first) is accepted. Until then the room reset, `onOpen` and the send queue stay
 * untouched, so a refusal cannot drop the guest roster or drain the backlog into
 * a doomed socket.
 */
export const HOST_RECLAIM_CONFIRM_MS = 1_000;
/**
 * How often an open relay socket is pinged. A network that drops without a
 * reset (Wi-Fi lost, a laptop sleeping) leaves the socket reading as open, and
 * nothing reveals the loss until the next write: an idle host would stay
 * unreachable, its room long since retired by the relay, until someone typed.
 */
export const RELAY_PING_INTERVAL_MS = 15_000;
/** A socket that has heard nothing, not even a pong, for this long is dropped and retried. */
export const RELAY_SILENCE_LIMIT_MS = 40_000;
/**
 * Ceiling on the queue's summed charge: a frame's serialized length, or the bytes a
 * lazy batch's iterator keeps reachable, plus {@link PENDING_SEND_OVERHEAD_BYTES} per
 * entry. One entry's charge is waived (see {@link CollabSocket.#chargedBytes}), so the
 * true ceiling is this plus one entry. It is the queue's only global bound: a flood of
 * tiny frames is bounded by the same number as a few large ones. There is deliberately
 * no entry-count cap: a welcome snapshot drains for as long as the relay takes, and a
 * count cap would end the room for the live frames a busy agent emits meanwhile,
 * however little memory they hold (#17286). Those frames go out ahead of the
 * snapshot's chunks, so they only queue as long as the uplink is slower than the
 * agent; past this bound the host drops the backlog and resyncs its guests.
 */
const MAX_PENDING_SEND_BYTES = 16 * 1024 * 1024;
/** Charged per queued entry on top of its payload: the entry record, its iterator, and its seal promise. */
const PENDING_SEND_OVERHEAD_BYTES = 1024;
/** Entries one guest may hold. A peer at its share is shed, not the room. */
const MAX_PEER_PENDING_SENDS = 32;
/**
 * Settled retirement records kept, as a memory backstop only. Correctness is an
 * *ordering* obligation, not a count: a record must outlive the frames that were
 * already on {@link CollabSocket.#recvChain} when the departure arrived, so only
 * settled records are evicted. Needed because relay ids climb for the room's
 * lifetime, so a view-link client could add one entry per connect/disconnect cycle.
 */
const MAX_RETIRED_PEERS = 256;
const WS_BACKPRESSURE_THRESHOLD = 64 * 1024;
const WS_BACKPRESSURE_DRAIN_THRESHOLD = 32 * 1024;
const WS_BACKPRESSURE_DRAIN_RETRY_MS = 25;
/**
 * Regular bytes written before a waiting batch gets its next frame. Matches the
 * host's snapshot chunk size, so on a saturated uplink live traffic and
 * snapshots split it about evenly and neither stalls the other.
 */
const REGULAR_BYTES_PER_BATCH_TURN = 512 * 1024;

interface PendingSend {
	frames: Iterator<CollabFrame | string>;
	targetPeer: number;
	/** Payload charged against {@link MAX_PENDING_SEND_BYTES} on top of the per-entry overhead; waived for the queue's one waived entry (see {@link CollabSocket.#chargedBytes}). */
	bytes: number;
	/** Storage retained by several batches at once, charged once however many batches hold it. */
	shared?: SharedRetention;
	/** The welcome-plus-snapshot batch: it supersedes the peer's queued welcome and is materialized as the transport drains. */
	lazy: boolean;
	/** Whether the first frame has been sent. */
	started?: boolean;
	/** Frames at the start of a snapshot that must precede later regular traffic. */
	prefixRemaining?: number;
	/** Carries no replica state (notice mirrors, `state`, `agents`), so it is dropped under pressure. */
	advisory: boolean;
	cancelled: boolean;
	/** One regular frame; false for a lazy batch. */
	eager: boolean;
	/** Queue order; a batch never goes ahead of a regular frame queued before it. */
	seq: number;
	/** The frame's JSON while a later superseding send may still replace it; cleared once it is pulled for sealing. */
	replaceable?: string;
	onPrepared?: () => void;
	preparedEnvelope?: Uint8Array;
	/** Next batch frame, pulled right after a write so an exhausted batch leaves the queue at once. */
	head?: CollabFrame | string;
	/** Supersession key from {@link CollabSocket.sendLatest}; a newer send under it cancels this one while queued. */
	key?: string;
}

/** Bytes retained by every batch that references this object; the queue charges them once. */
export interface SharedRetention {
	retainedBytes: number;
}

export interface CollabSocketOptions {
	/** wss://host[:port]/r/<roomId> — no query string. */
	wsUrl: string;
	role: "host" | "guest";
	key: CryptoKey;
}

export class CollabSocket {
	/** Fires after every successful (re)connect. */
	onOpen?: () => void;
	onFrame?: (frame: CollabFrame, fromPeer: number) => void;
	onControl?: (msg: RelayControlMessage) => void;
	/** Fires on each close; `willReconnect` distinguishes retries from terminal shutdown. */
	onClose?: (reason: string, willReconnect: boolean) => void;
	/** A targeted backlog was discarded to keep the room alive; the peer must resync. Always deferred to a microtask. */
	onPeerOverload?: (peerId: number) => void;
	/**
	 * Host only: the send backlog crossed its bound and was discarded instead of
	 * ending the connection. Any peer may have missed frames, so the owner resyncs
	 * every peer it serves. Runs synchronously inside the send that crossed the
	 * bound. A guest ends instead: dropping its backlog would lose commands
	 * without saying so.
	 */
	onBacklogDropped?: () => void;

	readonly #opts: CollabSocketOptions;
	#ws: WebSocket | null = null;
	readonly #retry = new RelayRetry();
	#backpressureDrainTimer: NodeJS.Timeout | undefined;
	#attempt = 0;
	/** Terminal state: intentional close or fatal failure. Cleared by connect(). */
	#closed = false;
	/** Allows a previously joined guest to outlive room recreation races. */
	#retryMissingRoom = false;
	/** Set while a transient drop is being retried; the next open is a new room. */
	#rejoining = false;
	/**
	 * Until when a host takes the relay's duplicate-host close to be its own dropped connection.
	 * Left set after a reclaim holds: only a reconnect can draw a 4009, and every reconnect
	 * starts from the transient-drop path, which re-arms the window from that drop.
	 */
	#hostReclaimUntil: number | undefined;
	/** Backoff for those retries: the relay completes each upgrade before refusing it, so `onopen` cannot reset it. */
	#reclaimAttempt = 0;
	/** A reclaim-time open not yet confirmed by the relay: not writable, not reported open. */
	#provisional: WebSocket | undefined;
	#confirmTimer: NodeJS.Timeout | undefined;
	#heartbeatTimer: NodeJS.Timeout | undefined;
	/** When the current socket last received anything, pongs included. */
	#lastHeard = 0;
	#sending = false;
	#sendGeneration = 0;
	#wakeSender: (() => void) | undefined;
	/**
	 * Admitted regular sends not yet sealed or discarded; {@link flush} awaits a
	 * snapshot of it. A set, not a chain: refused and discarded sends leave no
	 * trace, so a backed-up head cannot accumulate history behind it.
	 */
	#preparing = new Set<Promise<void>>();
	/** Serializes open() so frames are delivered in arrival order. */
	#recvChain: Promise<void> = Promise.resolve();
	#pendingSends: PendingSend[] = [];
	#nextSeq = 0;
	/** Regular bytes sent since a batch last had a turn. */
	#regularBytesSinceBatch = 0;
	/**
	 * Peers the relay has retired. Sole authority for the queue invariant: **every
	 * entry in {@link #pendingSends} with a non-zero `targetPeer` is work for a
	 * peer absent from here** (and from {@link #shedPeers}).
	 *
	 * Entered synchronously in {@link #handleMessage}, before any owner callback
	 * runs, so it changes atomically with respect to anything that can enqueue.
	 * Kept past the departure because decryption reorders dispatch: a frame that
	 * finishes opening after its sender's `peer-left` must still be recognised as
	 * stale. The value is whether that obligation is met — whether the frames
	 * received before the departure have been dispatched; only settled records
	 * are evicted.
	 */
	#retiredPeers = new Map<number, boolean>();
	/** Peers whose backlog was just shed; cleared when {@link onPeerOverload} reports them. */
	#shedPeers = new Set<number>();
	/**
	 * Bumped when the relay recreates the room. Ids are reissued, so work deferred
	 * from the old room must not act on the new occupant of the same id.
	 */
	#roomGeneration = 0;

	constructor(opts: CollabSocketOptions) {
		this.#opts = opts;
	}

	get isOpen(): boolean {
		return this.#isWritable(this.#ws);
	}

	/**
	 * False once the relay has retired this peer. Owners read this instead of
	 * keeping their own departure bookkeeping: a frame that finishes decrypting
	 * after its sender's `peer-left` sees `false` here, because reception order is
	 * exact even though dispatch order is not.
	 */
	isServing(peerId: number): boolean {
		return !this.#retiredPeers.has(peerId);
	}

	/**
	 * False while targeted work for the peer is refused outright: it left, or it was
	 * shed and its overload report is pending. A targeted send refused while this
	 * holds was refused for capacity alone.
	 */
	isAdmitting(peerId: number): boolean {
		return !this.#retiredPeers.has(peerId) && !this.#shedPeers.has(peerId);
	}

	/** Fires on every reconnect: the relay recreated the room and reissues peer ids from 1. */
	onRoomRecreated?: () => void;

	connect(): void {
		if (this.#ws || this.#retry.pending) return;
		this.#closed = false;
		this.#retryMissingRoom = false;
		this.#hostReclaimUntil = undefined;
		this.#attempt = 0;
		this.#openSocket();
	}

	/** @returns whether the frame was admitted to the queue; a caller awaiting a reply to it has to settle when it was not. */
	send(frame: CollabFrame | EncodedFrame, targetPeer = 0): boolean {
		if (this.#closed) return false;
		return this.#sendOne(frame, targetPeer);
	}

	/**
	 * Queue a broadcast frame that supersedes every frame still waiting under the
	 * same `key`, for cumulative snapshots where only the newest matters: the
	 * host's streaming `message_update` carries the whole message so far. Bounds
	 * the queue by live keys instead of by emitted frames, so a stream that
	 * outpaces the uplink does not hit the admission cap and end the room (#16956).
	 *
	 * With `merge`, the newest waiting frame under `key` that has not been pulled
	 * for sealing is first passed to it as JSON. A frame it returns is queued in
	 * place of both; undefined keeps both frames.
	 *
	 * The queue head is never superseded: it may already be sealing or waiting on
	 * backpressure, and cancelling it on every newer frame would starve the guest
	 * of updates for as long as the stream outpaces the drain. Survivors keep
	 * emission order: the newest frame is appended, never moved ahead of frames
	 * queued before it.
	 *
	 * @returns whether the newest frame was admitted.
	 */
	sendLatest(
		key: string,
		frame: CollabFrame | EncodedFrame,
		merge?: (waiting: string) => CollabFrame | EncodedFrame | undefined,
	): boolean {
		const head = this.#nextPending();
		let queued = frame;
		if (merge) {
			let waiting: PendingSend | undefined;
			for (const pending of this.#pendingSends) {
				if (pending !== head && pending.eager && pending.key === key && pending.replaceable !== undefined) {
					waiting = pending;
				}
			}
			const merged = waiting?.replaceable === undefined ? undefined : merge(waiting.replaceable);
			if (merged !== undefined) {
				this.#discardWhere(pending => pending === waiting);
				queued = merged;
			}
		} else {
			this.#discardWhere(pending => pending !== head && pending.key === key);
		}
		return this.#sendOne(queued, 0, key, false, merge !== undefined);
	}

	#sendOne(
		frame: CollabFrame | EncodedFrame,
		targetPeer: number,
		key?: string,
		advisory = false,
		replaceable = false,
	): boolean {
		if (this.#closed) return false;
		let serialized: string;
		try {
			serialized = typeof frame === "string" ? frame : JSON.stringify(frame);
		} catch (err) {
			this.#failFatal(`could not serialize collab frame: ${String(err)}; rejoin to resync`);
			return false;
		}
		const prepared = Promise.withResolvers<void>();
		let done = false;
		const onPrepared = (): void => {
			done = true;
			this.#preparing.delete(prepared.promise);
			prepared.resolve();
		};
		const admitted = this.#enqueueSend({
			frames: [serialized].values(),
			targetPeer,
			bytes: Buffer.byteLength(serialized),
			lazy: false,
			advisory,
			cancelled: false,
			eager: true,
			seq: this.#nextSeq++,
			replaceable: replaceable ? serialized : undefined,
			onPrepared,
			key,
		});
		if (admitted && !done) this.#preparing.add(prepared.promise);
		return admitted;
	}

	/**
	 * Admit a batch atomically. Welcome batches supersede earlier welcomes for
	 * the same peer. After a welcome, live frames and batches share the uplink.
	 *
	 * @param retainedBytes bytes {@link frames} keeps reachable until it drains; the batch's charge.
	 * @param prefix how many leading frames precede regular frames queued after the batch: a
	 * welcome's own frames by default, none for other batches. A live entry sent as fragments
	 * needs its first fragment ahead of the frames that follow it, which refer to it.
	 * @returns whether the batch was admitted.
	 */
	sendBatch(
		frames: Iterable<CollabFrame | EncodedFrame>,
		targetPeer: number,
		retainedBytes: number,
		supersede = true,
		prefix = supersede ? 1 : 0,
		shared?: SharedRetention,
	): boolean {
		if (this.#closed) return false;
		return this.#enqueueSend({
			frames: frames[Symbol.iterator](),
			targetPeer,
			bytes: retainedBytes,
			shared,
			lazy: supersede,
			prefixRemaining: prefix,
			advisory: false,
			cancelled: false,
			eager: false,
			seq: this.#nextSeq++,
		});
	}

	/** Broadcast carrying no replica state; dropped rather than shedding a peer or ending the room. */
	broadcastAdvisory(frame: CollabFrame | EncodedFrame): boolean {
		return this.#sendOne(frame, 0, undefined, true);
	}

	/**
	 * Discard everything still queued for a peer that left. A half-delivered
	 * snapshot would otherwise keep taking uplink from every other peer, the next
	 * guest's snapshot included, for frames the relay drops on arrival.
	 *
	 * @returns how many queued entries were discarded.
	 */
	dropPeer(peerId: number): number {
		if (peerId === 0) return 0;
		return this.#discardWhere(pending => pending.targetPeer === peerId);
	}

	/** Single eviction path: cancels an in-flight entry cleanly and refunds its accounting. */
	#discardWhere(match: (pending: PendingSend) => boolean): number {
		if (this.#pendingSends.length === 0) return 0;
		const keep: PendingSend[] = [];
		for (const pending of this.#pendingSends) {
			if (!match(pending)) {
				keep.push(pending);
				continue;
			}
			pending.cancelled = true;
			pending.onPrepared?.();
			pending.onPrepared = undefined;
			pending.frames.return?.(undefined);
		}
		const discarded = this.#pendingSends.length - keep.length;
		this.#pendingSends = keep;
		return discarded;
	}

	/**
	 * A reconnect lands in a room the relay recreated: `local-relay.ts` deletes the
	 * room when the host socket closes, closes every guest with 4001, and hands
	 * out peer ids from 1 again. No `peer-left` announces any of it, so every id
	 * this socket knew is meaningless and may already have been reissued.
	 *
	 * Targeted work is therefore undeliverable and must go. A lazy batch is the
	 * pressing case: nothing else stops it iterating a whole session at a retired
	 * id while every new guest's welcome waits behind it. Retirement records go too —
	 * keeping them would permanently refuse a reissued id, and so does the owner's
	 * view of who is in the room — see {@link onRoomRecreated}, because an id is
	 * also what the owner keys write permission off. Broadcast work is addressed to
	 * whoever is in the room and survives, which is the reconnect backlog contract
	 * the drain tests pin.
	 */
	#resetForRecreatedRoom(): void {
		this.#roomGeneration++;
		this.#retiredPeers.clear();
		this.#shedPeers.clear();
		const discarded = this.#discardWhere(pending => pending.targetPeer !== 0);
		if (discarded > 0) logger.debug("collab: discarded targeted sends across a reconnect", { discarded });
	}

	/**
	 * The single admission point. One FIFO serves every peer, so pressure is kept
	 * attributable to the peer that causes it:
	 *
	 * - Targeted work for a retired or just-shed peer is refused.
	 * - An admitted batch supersedes the same peer's queued batch: only the newest welcome is consistent.
	 * - A peer at its {@link MAX_PEER_PENDING_SENDS} share is shed, not the room.
	 * - Over capacity, advisories and targeted work never evict another peer: an
	 *   advisory is refused, targeted work may only displace queued advisories.
	 *   A replica-bearing broadcast displaces advisories, then sheds the peer
	 *   holding most of the exhausted resource, as long as shedding peers can make
	 *   room. A queue the broadcasts alone fill is the sender's own overload: a
	 *   host drops it and has its owner resync every guest ({@link onBacklogDropped}),
	 *   a guest ends.
	 * - One welcome is not charged, so a session larger than the budget is shareable.
	 *
	 * @returns whether the entry was queued; a refused entry's `onPrepared` has run.
	 */
	#enqueueSend(entry: PendingSend): boolean {
		const peer = entry.targetPeer;
		if (peer !== 0) {
			if (this.#retiredPeers.has(peer) || this.#shedPeers.has(peer)) return this.#refuse(entry);
			const superseded = entry.lazy
				? (pending: PendingSend) => pending.targetPeer === peer && pending.lazy
				: undefined;
			if (this.#pendingForPeer(peer, superseded) >= MAX_PEER_PENDING_SENDS) {
				this.#shedPeer(peer);
				return this.#refuse(entry);
			}
			// Decided against the queue the supersede would leave, so a refused batch
			// keeps the peer's queued one instead of leaving it with neither.
			if (!this.#fits(entry, false, superseded)) return this.#refuse(entry);
			if (superseded) this.#discardWhere(superseded);
		}
		if (!this.#fits(entry, true)) {
			if (entry.advisory) return this.#refuse(entry);
			this.#discardWhere(pending => pending.advisory);
			while (!this.#fits(entry, true)) {
				// Shedding guests only helps if it can make room: when the broadcasts alone
				// fill the queue it would cost every guest its backlog for nothing, so the
				// overload is the host's own.
				if (this.#broadcastsFit(entry) && this.#shedHeaviestPeer(entry)) continue;
				this.#failOverload();
				return this.#refuse(entry);
			}
		}
		this.#pendingSends.push(entry);
		this.#pumpSends();
		return true;
	}

	#refuse(entry: PendingSend): false {
		logger.debug("collab: send refused", { targetPeer: entry.targetPeer, advisory: entry.advisory });
		entry.onPrepared?.();
		return false;
	}

	/**
	 * Whether the entry fits after the selected entries are excluded. Reserve the
	 * waiver for one snapshot when present, including an incoming snapshot.
	 */
	#fits(entry: PendingSend, withAdvisories: boolean, without?: (pending: PendingSend) => boolean): boolean {
		const eligible = this.#pendingSends.filter(
			pending => (withAdvisories || !pending.advisory) && !without?.(pending),
		);
		return this.#chargedBytes(eligible, entry) <= MAX_PENDING_SEND_BYTES;
	}

	/**
	 * What the queue holds, plus {@link entry}, less the one waived entry.
	 */
	#chargedBytes(eligible: PendingSend[], entry: PendingSend): number {
		const all = [...eligible, entry];
		return this.#charge(all, this.#waivedEntry(all));
	}

	/**
	 * The entry whose charge is waived: the largest welcome (the one draining, among
	 * equals), which lets a session larger than the budget through however small the
	 * welcomes queued beside it; with no welcome, the first entry. Welcomes rotate
	 * through the queue as they drain, so the waiver follows the welcome, not a queue
	 * position.
	 */
	#waivedEntry(all: PendingSend[]): PendingSend {
		const weight = (pending: PendingSend): number => pending.bytes + (pending.shared?.retainedBytes ?? 0);
		let waived: PendingSend | undefined;
		for (const pending of all) {
			if (!pending.lazy) continue;
			if (
				!waived ||
				weight(pending) > weight(waived) ||
				(weight(pending) === weight(waived) && pending.started && !waived.started)
			) {
				waived = pending;
			}
		}
		return waived ?? all[0]!;
	}

	/** The charge of {@link entries}, less {@link waived} and storage a waived entry shares with them. */
	#charge(entries: PendingSend[], waived: PendingSend): number {
		const shared = new Set<SharedRetention>();
		if (waived.shared) shared.add(waived.shared);
		let charged = 0;
		for (const pending of entries) {
			if (pending === waived) continue;
			charged += pending.bytes + PENDING_SEND_OVERHEAD_BYTES;
			if (pending.shared && !shared.has(pending.shared)) {
				shared.add(pending.shared);
				charged += pending.shared.retainedBytes;
			}
		}
		return charged;
	}

	/**
	 * Whether the broadcasts alone fit once every guest is shed. A welcome's waiver
	 * passes to the first broadcast then, since the welcome's bytes really are freed;
	 * a waiver held by a targeted entry that is no welcome is lost, not moved: shedding
	 * that guest frees only the entry, and must not count as room for the next broadcast.
	 */
	#broadcastsFit(entry: PendingSend): boolean {
		const all = [...this.#pendingSends, entry];
		const waived = this.#waivedEntry(all);
		const broadcasts = all.filter(pending => pending.targetPeer === 0);
		const waiver = waived.lazy ? (broadcasts[0] ?? waived) : waived;
		return this.#charge(broadcasts, waiver) <= MAX_PENDING_SEND_BYTES;
	}

	#pendingForPeer(peerId: number, without?: (pending: PendingSend) => boolean): number {
		let count = 0;
		for (const pending of this.#pendingSends) {
			if (pending.targetPeer === peerId && !without?.(pending)) count++;
		}
		return count;
	}

	/**
	 * Shed the peer whose backlog frees the most of the queue's charge, measured as
	 * what the charge falls by without it: bytes shared with another peer's batch
	 * stay charged, and a waived welcome frees only the entry that takes over its
	 * waiver. False when no peer holds any entries.
	 */
	#shedHeaviestPeer(entry: PendingSend): boolean {
		const peers = new Set<number>();
		for (const pending of this.#pendingSends) {
			if (pending.targetPeer !== 0) peers.add(pending.targetPeer);
		}
		const charged = this.#chargedBytes(this.#pendingSends, entry);
		let heaviest = 0;
		let most = Number.NEGATIVE_INFINITY;
		for (const peerId of peers) {
			const freed =
				charged -
				this.#chargedBytes(
					this.#pendingSends.filter(pending => pending.targetPeer !== peerId),
					entry,
				);
			if (freed > most) {
				heaviest = peerId;
				most = freed;
			}
		}
		if (heaviest === 0) return false;
		this.#shedPeer(heaviest);
		return true;
	}

	/**
	 * Drop a peer's backlog and report it. The report is deferred so the owner's
	 * reaction (a resync error, a notice) cannot re-enter the admission that shed it;
	 * until then the peer is refused, so it is shed and reported once.
	 */
	#shedPeer(peerId: number): void {
		this.dropPeer(peerId);
		if (this.#shedPeers.has(peerId)) return;
		this.#shedPeers.add(peerId);
		const generation = this.#roomGeneration;
		queueMicrotask(() => {
			if (generation !== this.#roomGeneration || !this.#shedPeers.delete(peerId)) return;
			if (this.isServing(peerId)) this.onPeerOverload?.(peerId);
		});
	}

	/**
	 * A host drops the backlog and lets its owner resync every guest, so the room
	 * outlives a relay that stays unreachable, or an uplink slower than the live
	 * traffic, for long. A guest ends: its backlog holds commands.
	 */
	#failOverload(): void {
		if (this.#opts.role === "host") {
			logger.warn("collab: send backlog exceeded its limit; discarding it and resyncing guests", {
				pending: this.#pendingSends.length,
			});
			this.discardPendingSends();
			this.onBacklogDropped?.();
			return;
		}
		this.#failFatal(
			"collab send backlog exceeded its limit; rejoin to resync and check whether pending commands ran before retrying",
		);
	}

	#pumpSends(): void {
		if (this.#sending || this.#closed) return;
		this.#sending = true;
		const generation = this.#sendGeneration;
		void this.#sendPending(generation)
			.catch((err: unknown) => {
				if (generation === this.#sendGeneration) {
					this.#failFatal(`collab send failed: ${String(err)}; rejoin to resync`);
				}
			})
			.finally(() => {
				if (generation !== this.#sendGeneration) return;
				this.#sending = false;
				if (this.#pendingSends.length > 0) this.#pumpSends();
			});
	}

	/** Order each snapshot's prefix before later live traffic, then share capacity. */
	#nextPending(): PendingSend | undefined {
		const regular = this.#pendingSends.find(pending => pending.eager);
		let prefix: PendingSend | undefined;
		for (const pending of this.#pendingSends) {
			if ((pending.prefixRemaining ?? 0) > 0 && (!prefix || pending.seq < prefix.seq)) prefix = pending;
		}
		if (prefix && (!regular || prefix.seq < regular.seq)) return prefix;
		const batch = this.#pendingSends.find(pending => !pending.eager && (!regular || pending.seq < regular.seq));
		if (!regular || !batch) return regular ?? batch;
		if (batch.lazy && !batch.started) return batch;
		return this.#regularBytesSinceBatch >= REGULAR_BYTES_PER_BATCH_TURN ? batch : regular;
	}

	#removePending(pending: PendingSend): void {
		const index = this.#pendingSends.indexOf(pending);
		if (index < 0) return;
		this.#pendingSends.splice(index, 1);
	}

	async #sendPending(generation: number): Promise<void> {
		while (!this.#closed && generation === this.#sendGeneration) {
			const pending = this.#nextPending();
			if (!pending) return;
			// Batch iterators stay lazy under backpressure. Regular sends are prepared
			// eagerly so flush() can settle before close() hands their envelope to the
			// open socket, preserving graceful-goodbye delivery.
			if (!pending.eager) {
				if (!(await this.#waitForWritable(generation))) return;
				if (this.#closed || generation !== this.#sendGeneration) return;
				// A frame that became due during the wait goes first.
				if (this.#nextPending() !== pending) continue;
			}
			if (pending.cancelled) continue;
			pending.replaceable = undefined;
			let value = pending.head;
			pending.head = undefined;
			if (value === undefined) {
				const next = pending.frames.next();
				if (next.done) {
					this.#removePending(pending);
					continue;
				}
				value = next.value;
			}
			const serialized = typeof value === "string" ? value : JSON.stringify(value);
			const sealed = await sealText(this.#opts.key, serialized);
			if (this.#closed || generation !== this.#sendGeneration) return;
			if (pending.cancelled) continue;
			const envelope = packEnvelope(pending.targetPeer, sealed);
			pending.preparedEnvelope = envelope;
			pending.onPrepared?.();
			pending.onPrepared = undefined;
			const outcome = await this.#sendEnvelope(pending, envelope, generation);
			if (outcome === "stop") return;
			if (outcome === "sent" && !pending.cancelled) {
				pending.started = true;
				if (pending.prefixRemaining) pending.prefixRemaining--;
				pending.preparedEnvelope = undefined;
				if (pending.eager) {
					this.#regularBytesSinceBatch += envelope.byteLength;
					this.#removePending(pending);
				} else {
					this.#regularBytesSinceBatch = 0;
					const next = pending.frames.next();
					if (next.done) this.#removePending(pending);
					else {
						pending.head = next.value;
						this.#pendingSends.splice(this.#pendingSends.indexOf(pending), 1);
						this.#pendingSends.push(pending);
					}
				}
			}
		}
	}

	async #sendEnvelope(
		pending: PendingSend,
		envelope: Uint8Array,
		generation: number,
	): Promise<"sent" | "cancelled" | "stop"> {
		while (!this.#closed && generation === this.#sendGeneration) {
			if (pending.cancelled) return "cancelled";
			const ws = await this.#waitForWritable(generation);
			if (!ws || this.#closed || generation !== this.#sendGeneration) return "stop";
			if (pending.cancelled) return "cancelled";
			if (ws !== this.#ws || !this.#isWritable(ws) || ws.bufferedAmount >= WS_BACKPRESSURE_THRESHOLD) continue;
			ws.send(envelope);
			return "sent";
		}
		return "stop";
	}

	async #waitForWritable(generation: number): Promise<WebSocket | undefined> {
		let threshold = WS_BACKPRESSURE_THRESHOLD;
		while (!this.#closed && generation === this.#sendGeneration) {
			const ws = this.#ws;
			if (this.#isWritable(ws) && !(ws.bufferedAmount >= threshold)) return ws;
			const wake = Promise.withResolvers<void>();
			this.#wakeSender = wake.resolve;
			let timer: NodeJS.Timeout | undefined;
			if (this.#isWritable(ws)) {
				threshold = WS_BACKPRESSURE_DRAIN_THRESHOLD;
				timer = setTimeout(wake.resolve, WS_BACKPRESSURE_DRAIN_RETRY_MS);
				this.#backpressureDrainTimer = timer;
			}
			await wake.promise;
			if (this.#backpressureDrainTimer === timer) this.#clearBackpressureDrain();
			if (this.#wakeSender === wake.resolve) this.#wakeSender = undefined;
		}
		return undefined;
	}

	/**
	 * Resolves once regular sends queued before this call have been sealed and are
	 * either written to the transport or retained as a prepared envelope.
	 */
	flush(): Promise<void> {
		if (this.#preparing.size === 0) return Promise.resolve();
		return Promise.all(this.#preparing).then(() => {});
	}

	/** Revoke unsent frames, including sealing work, before admitting a final frame. */
	discardPendingSends(): void {
		this.#sendGeneration++;
		for (const pending of this.#pendingSends) {
			pending.cancelled = true;
			pending.onPrepared?.();
			pending.frames.return?.(undefined);
		}
		this.#pendingSends.length = 0;
		this.#sending = false;
		this.#preparing.clear();
		this.#clearBackpressureDrain();
		this.#wakeSender?.();
	}

	/** Terminal-only: every caller is closing for good, so no peer is served any more. */
	#discardPendingSends(): void {
		this.discardPendingSends();
		// The room ends here as surely as it does on a reconnect, and `connect()` may
		// reopen this same socket onto a new one — a documented, tested reuse. Advance
		// the generation with the records it clears, or bookkeeping deferred from the
		// closed room applies to the reopened one, which is the reconnect hole with a
		// synchronous trigger instead of a timer.
		this.#roomGeneration++;
		this.#retiredPeers.clear();
		this.#shedPeers.clear();
	}

	#clearBackpressureDrain(): void {
		if (this.#backpressureDrainTimer !== undefined) {
			clearTimeout(this.#backpressureDrainTimer);
			this.#backpressureDrainTimer = undefined;
		}
	}

	/** Intentional close: clears any retry timer, suppresses reconnect. A later connect() starts fresh. */
	close(): void {
		const hadActivity = this.#ws !== null || this.#retry.pending;
		this.#retry.clear();
		this.#clearProvisional();
		this.#stopHeartbeat();
		const wasClosed = this.#closed;
		this.#closed = true;
		this.#retryMissingRoom = false;
		const ws = this.#ws;
		this.#ws = null;
		const prepared = this.#pendingSends.flatMap(pending =>
			pending.preparedEnvelope ? [pending.preparedEnvelope] : [],
		);
		this.#discardPendingSends();
		if (ws) {
			try {
				// Closing is terminal, so backpressure no longer matters: every
				// prepared envelope (typically a final `bye`) enters the socket buffer
				// ahead of the close frame.
				if (ws.readyState === WebSocket.OPEN) {
					for (const envelope of prepared) ws.send(envelope);
				}
				ws.close(1000);
			} catch {
				// already closing/closed
			}
		}
		if (hadActivity && !wasClosed) this.onClose?.("closed", false);
	}

	#openSocket(): void {
		this.#clearBackpressureDrain();
		const url = `${this.#opts.wsUrl}?role=${this.#opts.role}`;
		const options = {
			proxy: getProxyForUrl("collab", new URL(url)),
		} satisfies Bun.WebSocketOptions;
		const ws: WebSocket = Reflect.construct(WebSocket, [url, options]);
		ws.binaryType = "arraybuffer";
		this.#ws = ws;
		ws.onopen = () => {
			if (this.#ws !== ws) return;
			this.#startHeartbeat(ws);
			if (this.#rejoining && this.#hostReclaimUntil !== undefined && Date.now() < this.#hostReclaimUntil) {
				// The relay may still refuse this socket as a duplicate host; commit only
				// once it has had the chance to.
				this.#provisional = ws;
				this.#confirmTimer = setTimeout(() => this.#commitOpen(ws), HOST_RECLAIM_CONFIRM_MS);
				return;
			}
			this.#commitOpen(ws);
		};
		ws.onmessage = (event: MessageEvent) => {
			if (this.#ws !== ws) return;
			this.#lastHeard = Date.now();
			// The relay only talks to a host it accepted; commit before dispatching so
			// the room reset still precedes every frame.
			if (this.#provisional === ws) this.#commitOpen(ws);
			this.#handleMessage(ws, event.data);
		};
		ws.addEventListener("pong", () => {
			if (this.#ws === ws) this.#lastHeard = Date.now();
		});
		ws.onerror = () => {
			// The paired close event carries the actionable state; nothing to do here.
		};
		ws.onclose = (event: CloseEvent) => {
			if (this.#ws !== ws) return;
			this.#clearBackpressureDrain();
			this.#clearProvisional();
			this.#stopHeartbeat();
			this.#ws = null;
			this.#handleClose(event.code, event.reason);
		};
	}

	/**
	 * Pings `ws` every {@link RELAY_PING_INTERVAL_MS} and treats it as a transient
	 * drop once it has heard nothing for {@link RELAY_SILENCE_LIMIT_MS}. No close
	 * handshake can finish over a dead network, so the socket is terminated and the
	 * drop handled here rather than waiting for a close event that may never come.
	 */
	#startHeartbeat(ws: WebSocket): void {
		this.#stopHeartbeat();
		this.#lastHeard = Date.now();
		this.#heartbeatTimer = setInterval(() => {
			if (this.#ws !== ws) {
				this.#stopHeartbeat();
				return;
			}
			if (Date.now() - this.#lastHeard <= RELAY_SILENCE_LIMIT_MS) {
				try {
					ws.ping();
				} catch {
					// A failed write surfaces as the socket's own close event.
				}
				return;
			}
			logger.debug("collab: relay connection went silent; reconnecting", { role: this.#opts.role });
			this.#clearBackpressureDrain();
			this.#clearProvisional();
			this.#stopHeartbeat();
			this.#ws = null;
			try {
				ws.terminate();
			} catch {
				// already gone
			}
			this.#handleClose(1006, "relay stopped responding");
		}, RELAY_PING_INTERVAL_MS);
	}

	#stopHeartbeat(): void {
		if (this.#heartbeatTimer !== undefined) {
			clearInterval(this.#heartbeatTimer);
			this.#heartbeatTimer = undefined;
		}
	}

	#commitOpen(ws: WebSocket): void {
		if (this.#ws !== ws) return;
		this.#clearProvisional();
		if (!this.#retryMissingRoom) this.#attempt = 0;
		// Before waking the sender, or it resumes a stale targeted iterator.
		if (this.#rejoining) {
			this.#rejoining = false;
			this.#resetForRecreatedRoom();
			// Before onOpen, and before onmessage can dispatch anything: the owner
			// keys permissions off peer ids the relay is about to reissue.
			this.onRoomRecreated?.();
		}
		this.#wakeSender?.();
		this.onOpen?.();
	}

	#isWritable(ws: WebSocket | null | undefined): ws is WebSocket {
		return ws?.readyState === WebSocket.OPEN && ws !== this.#provisional;
	}

	#clearProvisional(): void {
		if (this.#confirmTimer !== undefined) {
			clearTimeout(this.#confirmTimer);
			this.#confirmTimer = undefined;
		}
		this.#provisional = undefined;
	}

	#handleMessage(ws: WebSocket, data: unknown): void {
		if (typeof data === "string") {
			let msg: RelayControlMessage;
			try {
				msg = JSON.parse(data) as RelayControlMessage;
			} catch {
				logger.debug("collab: ignoring malformed control message");
				return;
			}
			this.#applyPeerLifecycle(msg);
			this.onControl?.(msg);
			return;
		}
		const bytes = data instanceof ArrayBuffer ? new Uint8Array(data) : data instanceof Uint8Array ? data : null;
		if (!bytes) return;
		const envelope = unpackEnvelope(bytes);
		if (!envelope) return;
		// A frame received on the live socket belongs to this room even if the
		// socket closes while it is still decrypting — a host's goodbye lands just
		// before the relay tears the room down. Only a terminal close or a room
		// recreation makes it stale; a mere disconnect ahead of a retry does not.
		const generation = this.#roomGeneration;
		const stale = (): boolean => this.#closed || generation !== this.#roomGeneration;
		this.#recvChain = this.#recvChain
			.then(async () => {
				if (stale()) return;
				let frame: CollabFrame;
				try {
					frame = await open(this.#opts.key, envelope.payload);
				} catch {
					if (stale()) return;
					if (this.#opts.role === "host") {
						logger.debug("collab: ignoring undecryptable guest frame", { peer: envelope.peerId });
					} else {
						this.#failFatal("bad key or corrupted frame");
					}
					return;
				}
				if (stale()) return;
				if (this.#ws === ws) {
					this.#retryMissingRoom = false;
					this.#attempt = 0;
				}
				this.onFrame?.(frame, envelope.peerId);
			})
			.catch((err: unknown) => {
				logger.debug("collab: frame handler failed", { error: String(err) });
			});
	}

	/**
	 * Peer lifetime, applied synchronously so no owner callback can enqueue for a
	 * peer whose departure this socket has already seen. Dropping the backlog here
	 * rather than in the owner keeps the invariant with the set that defines it.
	 */
	#applyPeerLifecycle(msg: RelayControlMessage): void {
		if (msg.t !== "peer-left") return;
		const peer = msg.peer;
		const generation = this.#roomGeneration;
		this.#retiredPeers.set(peer, false);
		this.dropPeer(peer);
		// The obligation is discharged once everything received before this control
		// message has been dispatched; nothing can arrive from the id afterwards.
		//
		// In this room only. The chain outlives a reconnect, so a settlement queued
		// behind a held decryption can run after the room was recreated — and by
		// then the id has been reissued and the records cleared, so marking "peer"
		// settled marks the *new* occupant's record instead. That record is then
		// evictable before the frames received ahead of its departure have been
		// dispatched, and once it is gone the id reads as served again: a departed
		// peer's frame reaches the owner with authority the relay already withdrew.
		void this.#recvChain.then(() => {
			if (generation !== this.#roomGeneration) return;
			if (this.#retiredPeers.has(peer)) this.#retiredPeers.set(peer, true);
			this.#trimRetired();
		});
	}

	/** Forget the oldest *settled* retirements past the cap; insertion order is Map order. */
	#trimRetired(): void {
		if (this.#retiredPeers.size <= MAX_RETIRED_PEERS) return;
		for (const [peer, settled] of this.#retiredPeers) {
			if (this.#retiredPeers.size <= MAX_RETIRED_PEERS) return;
			if (settled) this.#retiredPeers.delete(peer);
		}
	}

	#handleClose(code: number, reason: string): void {
		if (this.#closed) return;
		if (code === 4009 && this.#hostReclaimUntil !== undefined && Date.now() < this.#hostReclaimUntil) {
			logger.debug("collab: relay still holds this host's dropped connection; retrying", {
				attempt: this.#reclaimAttempt,
			});
			this.#rejoining = true;
			this.onClose?.("the relay still holds this host's previous connection", true);
			this.#scheduleRetry(this.#reclaimAttempt++, HOST_RECLAIM_BACKOFF_MAX_MS);
			return;
		}
		const fatalReason = RELAY_CLOSE_REASONS[code];
		const closeReason = fatalReason ?? (reason || `connection lost (code ${code})`);
		const retryRoom = this.#opts.role === "guest" && (code === 4001 || (code === 4004 && this.#retryMissingRoom));
		if (retryRoom) {
			this.#retryMissingRoom = true;
			this.#rejoining = true;
			this.onClose?.(closeReason, true);
			this.#scheduleRetry(this.#attempt++);
			return;
		}
		if (fatalReason !== undefined) {
			this.#closed = true;
			this.#discardPendingSends();
			this.onClose?.(fatalReason, false);
			return;
		}
		this.#clearBackpressureDrain();
		this.#rejoining = true;
		if (this.#opts.role === "host") {
			this.#hostReclaimUntil = Date.now() + HOST_RECLAIM_WINDOW_MS;
			this.#reclaimAttempt = 0;
		}
		this.onClose?.(closeReason, true);
		this.#scheduleRetry(this.#attempt++);
	}

	/** Decryption failure: wrong key or corrupted frame. Never reconnect. */
	#failFatal(reason: string): void {
		if (this.#closed) return;
		this.#closed = true;
		this.#retry.clear();
		this.#clearProvisional();
		this.#stopHeartbeat();
		this.#discardPendingSends();
		const ws = this.#ws;
		this.#ws = null;
		if (ws) {
			try {
				ws.close(1000);
			} catch {
				// already closing/closed
			}
		}
		this.onClose?.(reason, false);
	}

	#scheduleRetry(attempt: number, maxMs?: number): void {
		this.#retry.schedule(
			attempt,
			() => {
				if (!this.#closed) this.#openSocket();
			},
			maxMs,
		);
	}
}
