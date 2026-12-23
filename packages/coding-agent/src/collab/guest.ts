/**
 * Guest side of a collab live session.
 *
 * `/join <link>` writes the host's snapshot to a replica session file and
 * drives it through the normal `/resume` machinery, then applies live frames:
 * entries → SessionManager + agent.replaceMessages, events →
 * EventController.handleEvent, state → status-line overrides plus real
 * model/thinking state applied to the replica agent. Lifecycle-relevant
 * mirrored events additionally reach the local extension runner, so
 * lifecycle integrations (Herdr pane state, RPC trackers, stats) observe host
 * activity even though the guest's own agent loop never runs. The host's
 * subagent ecosystem is mirrored too: agent snapshots populate a local
 * AgentRegistry (Agent Hub), EventBus traffic (observer HUD) is republished,
 * and hub actions (chat/kill/revive/transcript reads) round-trip over the
 * wire. Host ask dialogs (`ui-request` select/editor) present through the
 * same hook selector/editor seam and answer with `ui-response`;
 * `ui-request-end` dismisses a pending presentation without responding.
 * Everything renders through the same components, so ctrl+o, theming, and
 * transcript behavior are native by construction.
 */
import * as fs from "node:fs/promises";
import * as path from "node:path";
import type { ThinkingLevel } from "@oh-my-pi/pi-agent-core";
import type { AssistantMessage, AssistantMessageEvent, ImageContent } from "@oh-my-pi/pi-ai";
import { getConfigRootDir, isRecord, logger, toError } from "@oh-my-pi/pi-utils";
import { type CompactionFragment, CompactionFragmentAssembler, takeAutoRejoin } from "@oh-my-pi/pi-wire";
import type { AgentHubRemote, AgentHubRemoteTranscript } from "../modes/view-model/overlays/agent-hub";
import type { GuestHostActivity } from "../modes/controllers/event-controller";
import type { InteractiveModeContext } from "../modes/types";
import { AgentRegistry } from "../registry/agent-registry";
import type { AgentSessionEvent } from "../session/agent-session";
import { fromWireEvent } from "../session/loop-end-wire";
import type { SessionEntry } from "../session/session-entries";
import { mintSessionId, SessionManager } from "../session/session-manager";
import { FileSessionStorage } from "../session/session-storage";
import { shouldDisableReasoning, toReasoningEffort } from "../thinking/levels";
import { emitSubagentFrame } from "../utils/event-bus";
import { GuestLifecycleEmitter } from "../extensibility/extensions/lifecycle-mirror";
import { setSessionTerminalTitle } from "../utils/title-generator";
import { importRoomKey } from "./crypto";
import { collabDisplayName } from "./display-name";
import {
	type AgentSnapshot,
	COLLAB_PROTO,
	type CollabFrame,
	collabProtoFallback,
	type CollabSessionState,
	type CollabUiRequest,
	mergeMessageUpdates,
	parseCollabLink,
} from "./protocol";
import { CollabSocket } from "./relay-client";

/** Commands a guest may run locally; everything else is host-only. */
export const COLLAB_GUEST_ALLOWED_COMMANDS: Record<string, true> = {
	dump: true,
	export: true,
	copy: true,
	// Opens a link in the guest's own browser; nothing reaches the host.
	open: true,
	help: true,
	hotkeys: true,
	theme: true,
	settings: true,
	leave: true,
	collab: true,
	exit: true,
	quit: true,
};
/**
 * How long the guest waits for the host's small `welcome` frame before giving
 * up on the join. The welcome carries metadata only (`entryCount`, header,
 * state, agents), so it lands well under one second on any working relay.
 */
const WELCOME_TIMEOUT_MS = 30_000;
/**
 * How long the guest waits between `snapshot-chunk` frames during the initial
 * sync. Resets on each chunk arrival, so a multi-MB snapshot only fails when
 * the relay genuinely stalls — not because the total wall-clock crossed the
 * welcome budget. The default relay sustains ~350 KB/s; a 512 KB chunk lands
 * in under two seconds with comfortable headroom.
 */
const SNAPSHOT_PROGRESS_TIMEOUT_MS = 30_000;
const TRANSCRIPT_TIMEOUT_MS = 20_000;

type WelcomeFrame = Extract<CollabFrame, { t: "welcome" }>;
type SnapshotChunkFrame = Extract<CollabFrame, { t: "snapshot-chunk" }>;

/** A compaction entry arriving as fragments; its place in {@link CollabGuestLink}'s live queue until it completes. */
interface LiveTransfer {
	transferId: string;
	entry?: SessionEntry;
}

/** Live frames (and unfinished transfers) held behind the snapshot or an earlier transfer. */
type LiveItem = CollabFrame | LiveTransfer;

/** Whether a held live item is a transfer's place, not a frame (frames carry `t`). */
function isLiveTransfer(item: LiveItem): item is LiveTransfer {
	return !("t" in item);
}

/** Most live items held behind an unfinished compaction transfer. */
const MAX_HELD_LIVE_ITEMS = 4096;
/** Most abandoned transfers whose remaining fragments are still ignored. */
const MAX_STALE_TRANSFERS = 128;

/** Accumulator for an in-flight chunked welcome — see {@link CollabGuestLink}. */
interface PendingSnapshot {
	header: WelcomeFrame["header"];
	state: WelcomeFrame["state"];
	agents: AgentSnapshot[];
	readOnly: boolean;
	canRewind: boolean;
	entryCount: number;
	entries: SessionEntry[];
	isResync: boolean;
	leafId?: string | null;
}

/** Minimal context surface the idle-state reconciler mutates. */
export interface GuestIdleReconcilerCtx {
	statusLine: { markActivityEnd: () => void };
	clearWorking: InteractiveModeContext["clearWorking"];
	eventController: Pick<InteractiveModeContext["eventController"], "reconcileMainRun" | "reconcileHostViewActivity">;
}

/**
 * Why `leafId` does not lead through `entries` to the root: an entry on the way is `missing`, or the
 * parent links loop (`cycle`). `undefined` when the whole branch is held.
 */
function snapshotBranchFault(entries: readonly SessionEntry[], leafId: string): "missing" | "cycle" | undefined {
	const byId = new Map(entries.map(entry => [entry.id, entry]));
	const seen = new Set<string>();
	let id: string | null = leafId;
	while (id !== null) {
		const entry = byId.get(id);
		if (!entry) return "missing";
		if (seen.has(id)) return "cycle";
		seen.add(id);
		id = entry.parentId;
	}
	return undefined;
}

/**
 * Close the guest UI state held open by an earlier `agent_start` whose
 * matching `agent_end` never reached us — most often because a reconnect
 * dropped the event mid-stream. Reached via {@link reconcileGuestSnapshotHostState}
 * (the live `state`-frame and welcome/resync reconciler) when the host reports `isStreaming === false`:
 * folds the in-flight active-time window into the per-session meter (so
 * `time_spent` stops ticking), takes down the turn's `Working…` row if one
 * still shows, and settles the run status and progress. No-op when the host is
 * still streaming.
 *
 * Exported for direct unit testing.
 */
export function reconcileGuestIdleHostState(
	ctx: GuestIdleReconcilerCtx,
	isStreaming: boolean,
	activity: GuestHostActivity = {},
): void {
	if (isStreaming) return;
	ctx.statusLine.markActivityEnd();
	ctx.clearWorking("turn");
	ctx.eventController.reconcileMainRun(false, activity);
	reconcileHostViewRows(ctx, false, activity);
}

/** Retry/compaction rows settle behind the mirrored events already queued; see `reconcileHostViewActivity`. */
function reconcileHostViewRows(ctx: GuestIdleReconcilerCtx, running: boolean, activity: GuestHostActivity): void {
	if (activity.isCompacting !== false && activity.isRetrying !== false) return;
	ctx.eventController.reconcileHostViewActivity(running, activity).catch(err => {
		logger.warn("collab guest activity reconcile failed", { error: String(err) });
	});
}

/** Reconcile a welcome/resync snapshot's host activity state into the guest meter. */
export interface GuestSnapshotActivityReconcilerCtx extends GuestIdleReconcilerCtx {
	statusLine: GuestIdleReconcilerCtx["statusLine"] & { markActivityStart: () => void };
	/**
	 * Show the turn's "Working…" row unless a compaction or retry row holds the status row.
	 * `EventController` calls it on `agent_start`; a guest that missed an earlier `agent_start`
	 * (a reconnect dropped it mid-stream) needs it when the host later reports it is streaming.
	 */
	ensureWorkingRow: InteractiveModeContext["ensureWorkingRow"];
}

export function reconcileGuestSnapshotHostState(
	ctx: GuestSnapshotActivityReconcilerCtx,
	isStreaming: boolean,
	activity: GuestHostActivity = {},
): void {
	if (isStreaming) {
		ctx.statusLine.markActivityStart();
		ctx.ensureWorkingRow();
		ctx.eventController.reconcileMainRun(true, activity);
		reconcileHostViewRows(ctx, true, activity);
		return;
	}
	reconcileGuestIdleHostState(ctx, false, activity);
}

/** Streamed text of a text or thinking block; `undefined` for blocks speech never reads. */
function streamedText(block: AssistantMessage["content"][number] | undefined): string | undefined {
	if (block?.type === "text") return block.text;
	if (block?.type === "thinking") return block.thinking;
	return undefined;
}

/**
 * Text and thinking deltas that grew `message` past `previous` without arriving
 * in `own`, the update's own delta. Non-empty only when the host superseded the
 * updates in between (#16956); one delta per grown block, in block order.
 */
function omittedStreamDeltas(
	previous: AssistantMessage,
	message: AssistantMessage,
	own: AssistantMessageEvent,
): AssistantMessageEvent[] {
	const omitted: AssistantMessageEvent[] = [];
	for (const [contentIndex, block] of message.content.entries()) {
		const text = streamedText(block);
		if (text === undefined) continue;
		const prior = previous.content[contentIndex];
		const start = prior?.type === block.type ? (streamedText(prior)?.length ?? 0) : 0;
		const ownsTail =
			(own.type === "text_delta" || own.type === "thinking_delta") &&
			own.contentIndex === contentIndex &&
			own.type === `${block.type}_delta`;
		const end = text.length - (ownsTail ? own.delta.length : 0);
		if (end <= start) continue;
		const delta = text.slice(start, end);
		omitted.push(
			block.type === "text"
				? { type: "text_delta", contentIndex, delta, partial: message }
				: { type: "thinking_delta", contentIndex, delta, partial: message },
		);
	}
	return omitted;
}

export class CollabGuestLink {
	#ctx: InteractiveModeContext;
	#socket: CollabSocket | null = null;
	#roomId = "";
	/**
	 * This guest's replica: its own session id and file for the guest's
	 * lifetime. Ownership is keyed by session id, so the replica must not reuse
	 * the host's id (a guest on the host's machine would contend with the
	 * host), must not change on a resync (a lease handoff would leave the file
	 * briefly unowned), and must not share a file with another local guest of
	 * the same room.
	 */
	readonly #replicaId = mintSessionId();
	/**
	 * The replica's ownership lease, held from the first snapshot write until
	 * the guest has left. Opening and reloading the replica never claims it, so
	 * without this an idle guest would leave its live replica unowned (and
	 * collectable by `omp gc`).
	 */
	#replicaLease: (() => void) | undefined;
	/** Previous session file to restore on leave; null = previous session was unsaved. */
	#returnSessionFile: string | null = null;
	/** Frames apply strictly in arrival order through this chain. */
	#applyChain: Promise<void> = Promise.resolve();
	/** True after the initial snapshot has been written to disk and resumed. */
	#welcomed = false;
	#autoRejoins: number[] = [];
	#left = false;
	#replicaActivated = false;
	/** One owner spans cancellation, queued snapshot work, and local restoration. */
	#restoration: Promise<boolean> | undefined;
	/**
	 * Buffer for the in-flight chunked welcome. Set by the small `welcome`
	 * frame, accumulated by every `snapshot-chunk`, drained when the final
	 * chunk lands (or the snapshot-progress timer fires).
	 */
	#pendingSnapshot: PendingSnapshot | null = null;
	/** Reassembles compaction entries the host sent as `compaction-fragment` frames. */
	readonly #fragments = new CompactionFragmentAssembler();
	/** Snapshot-scope transfers still arriving; snapshot chunks may not interleave with them. */
	#snapshotTransfers = new Map<string, true>();
	/**
	 * Live frames held behind the snapshot, in arrival order, and behind an unfinished live
	 * transfer, which holds its place until its last fragment lands.
	 */
	#liveQueue: LiveItem[] = [];
	#liveTransfers = new Map<string, LiveTransfer>();
	/** Transfers dropped mid-way, whose remaining fragments are ignored on arrival. */
	#staleTransfers = new Set<string>();
	#fragmentProgressTimer: Timer | null = null;
	/**
	 * Fires `firstWelcome.reject` from a stalled welcome/snapshot during the
	 * initial join. Set in {@link join}, cleared on resolve/reject; a stall after
	 * that point rejoins instead.
	 */
	#joinReject: ((err: Error) => void) | null = null;
	#welcomeTimer: Timer | null = null;
	#snapshotProgressTimer: Timer | null = null;
	/** Set in {@link join}: fails the first join, or rejoins once joined. */
	#onSnapshotTimeout: (() => void) | null = null;
	/** Say hello again from outside the frame handler; set while {@link join} runs. */
	#requestRejoin: ((message: string) => void) | null = null;
	/** Bumped when a connection closes: work begun on an earlier connection must not touch the replica. */
	#connectionGeneration = 0;
	/** Bumped by every hello: frames and snapshot work of an earlier sync no longer describe the replica. */
	#syncGeneration = 0;
	/** Frames at the start of a welcome (replayed host questions) that still count as snapshot progress. */
	#snapshotPrefixRemaining = 0;
	/** base64url write token from a full link; absent when joined via a view link. */
	#writeToken: string | undefined;
	/** True when the host marked this peer read-only (view link). */
	#readOnly = false;
	/** True when the host advertises writable transcript rewind. */
	#canRewind = false;
	/** False until the first assistant message_start (real or synthesized) since (re)sync. */
	#assistantStreamSynced = false;
	/** Last snapshot received for the streaming assistant message; diffed against the next update. */
	#streamedSnapshot: AssistantMessage | undefined;
	/** Mirrors host lifecycle events into the local extension runner while joined. */
	#lifecycleEmitter = new GuestLifecycleEmitter();
	state: CollabSessionState | null = null;
	/** Local mirror of the host's agent ecosystem (refs carry `session: null`). */
	readonly agentRegistry = new AgentRegistry();
	/** Per-agent `hasSessionFile` from the last snapshot; gates remote transcript fetches. */
	#agentHasTranscript = new Map<string, boolean>();
	#pendingTranscripts = new Map<number, (r: AgentHubRemoteTranscript | null) => void>();
	/** Host `ui-request`s presented (or queued) locally, keyed by reqId; aborting dismisses. */
	#pendingUiRequests = new Map<number, AbortController>();
	#nextReqId = 1;
	/** Rewind requests awaiting their targeted host result; the flag marks a retry that resends the restored prompt. */
	#pendingRewinds = new Map<number, boolean>();
	#nextRewindReqId = 1;
	readonly #hubRemote: AgentHubRemote = {
		chat: (id, text) => {
			if (this.#rejectReadOnly()) return;
			this.#socket?.send({ t: "agent-cmd", cmd: "chat", agentId: id, text });
		},
		kill: id => {
			if (this.#rejectReadOnly()) return;
			this.#socket?.send({ t: "agent-cmd", cmd: "kill", agentId: id });
		},
		revive: id => {
			if (this.#rejectReadOnly()) return;
			this.#socket?.send({ t: "agent-cmd", cmd: "revive", agentId: id });
		},
		readTranscript: (id, fromByte, options) => {
			const socket = this.#socket;
			if (!socket || this.#agentHasTranscript.get(id) === false) {
				return Promise.resolve(null);
			}
			const reqId = this.#nextReqId++;
			const { promise, resolve } = Promise.withResolvers<AgentHubRemoteTranscript | null>();
			const timer = setTimeout(() => {
				this.#pendingTranscripts.delete(reqId);
				resolve(null);
			}, TRANSCRIPT_TIMEOUT_MS);
			this.#pendingTranscripts.set(reqId, result => {
				clearTimeout(timer);
				resolve(result);
			});
			socket.send({
				t: "fetch-transcript",
				reqId,
				agentId: id,
				fromByte,
				atRecordStart: options?.atRecordStart ? true : undefined,
				file: options?.file,
			});
			return promise;
		},
	};

	/** Agent Hub actions routed to the host over the wire. */
	get hubRemote(): AgentHubRemote {
		return this.#hubRemote;
	}

	/** True when this guest joined through a read-only (view) link. */
	get readOnly(): boolean {
		return this.#readOnly;
	}
	/** True when the host supports writable transcript rewind for this guest. */
	get canRewind(): boolean {
		return this.#canRewind && !this.#readOnly;
	}

	/** Shows the read-only status hint when applicable; true when the action must be dropped. */
	#rejectReadOnly(): boolean {
		if (!this.#readOnly) return false;
		this.#ctx.showStatus("This collab link is read-only");
		return true;
	}

	constructor(ctx: InteractiveModeContext) {
		this.#ctx = ctx;
	}

	async join(link: string): Promise<void> {
		const parsed = parseCollabLink(link);
		if ("error" in parsed) throw new Error(parsed.error);
		if (this.#ctx.collabGuest || this.#left) throw new Error("Already in a collab session (/leave first)");
		this.#roomId = parsed.roomId;
		this.#writeToken = parsed.writeToken ? Buffer.from(parsed.writeToken).toString("base64url") : undefined;
		this.#returnSessionFile = this.#ctx.sessionManager.getSessionFile() ?? null;
		// Claim the process before any async setup or replica session transition.
		this.#ctx.setCollabGuest(this);
		let key: CryptoKey;
		try {
			key = await importRoomKey(parsed.key);
			if (this.#left) throw new Error("Collab join cancelled");
		} catch (err) {
			await this.#restoreLocalSession();
			throw err;
		}

		const socket = new CollabSocket({ wsUrl: parsed.wsUrl, role: "guest", key });
		this.#socket = socket;

		const firstWelcome = Promise.withResolvers<void>();
		let joined = false;
		let connectionOpen = false;
		this.#joinReject = err => firstWelcome.reject(err);

		const finishJoin = (): void => {
			if (joined || this.#left) return;
			joined = true;
			firstWelcome.resolve();
		};

		let helloProto = COLLAB_PROTO;
		const sendHello = (): void => {
			socket.send({
				t: "hello",
				proto: helloProto,
				name: collabDisplayName(this.#ctx),
				compactionFragments: true,
				writeToken: this.#writeToken,
			});
		};
		const introduce = (): void => {
			this.#syncGeneration++;
			this.#welcomed = false;
			this.#pendingSnapshot = null;
			this.#resetFragments();
			this.#clearSnapshotProgressTimer();
			this.#armWelcomeTimer(onWelcomeTimeout);
			sendHello();
		};
		// The host dropped us (or never answered) while the relay link stayed up: say
		// hello again, within the auto-rejoin budget.
		const rejoin = (message: string, preserveOnLimit = false): void => {
			if (this.#left) return;
			if (!takeAutoRejoin(this.#autoRejoins)) {
				// Out of rejoins: a replica that never finished loading is no use, so
				// go back to the local session. One that did stays readable when the
				// host asked for the resync (`preserveOnLimit`).
				if (joined) {
					this.#ctx.showError(`Collab host: ${message}`);
					if (!preserveOnLimit || !this.#welcomed) this.#restoreAfterDisconnect();
				} else {
					firstWelcome.reject(new Error(message));
				}
				return;
			}
			this.#ctx.showStatus(`Collab host: ${message}; rejoining…`, { dim: true });
			// The host no longer counts us as a recipient of its open dialogs.
			this.#clearUiRequests();
			introduce();
		};
		this.#requestRejoin = rejoin;
		this.#onSnapshotTimeout = () => {
			const message = "timed out waiting for the host's session snapshot";
			if (joined) rejoin(message);
			else firstWelcome.reject(new Error(message));
		};
		const onWelcomeTimeout = (): void => {
			const message = "timed out waiting for the host's welcome";
			if (joined) rejoin(message);
			else firstWelcome.reject(new Error(message));
		};
		socket.onOpen = () => {
			if (this.#left) return;
			connectionOpen = true;
			helloProto = COLLAB_PROTO;
			introduce();
		};
		socket.onFrame = frame => {
			// A transcript reply changes nothing in the replica, so it need not wait
			// for the snapshot to load or its replica to activate.
			if (frame.t === "transcript") {
				if (!this.#left && connectionOpen) this.#applyFrame(frame);
				return;
			}
			const connection = this.#connectionGeneration;
			const sync = this.#syncGeneration;
			this.#applyChain = this.#applyChain
				.then(async () => {
					if (this.#left) return;
					// The host's goodbye can arrive ahead of the snapshot's chunks, and it ends the session
					// whatever the snapshot's state. One queued behind a connection that has just closed still
					// counts; one from a connection since replaced does not.
					if (frame.t === "bye") {
						const closed = !connectionOpen && connection + 1 === this.#connectionGeneration;
						if (connection === this.#connectionGeneration || closed) this.#applyFrame(frame);
						return;
					}
					// A frame of a closed connection, or one answering an earlier hello, describes a replica
					// this guest has already replaced.
					if (this.#isStale(connection, sync)) return;
					if (frame.t === "welcome") {
						this.#clearWelcomeTimer();
						this.#beginWelcome(frame, joined);
						if (frame.entryCount === 0) {
							if (await this.#finalizeSnapshot()) finishJoin();
						}
						return;
					}
					if (frame.t === "snapshot-chunk") {
						// The host sends a fragmented entry's fragments back to back, so a chunk
						// that arrives between them is out of order.
						if (this.#snapshotTransfers.size > 0)
							throw new Error("Snapshot chunk interleaved with a compaction transfer");
						const ready = this.#accumulateSnapshotChunk(frame);
						if (ready) {
							if (await this.#finalizeSnapshot()) finishJoin();
						}
						return;
					}
					if (frame.t === "compaction-fragment") {
						if (await this.#applyFragment(frame)) finishJoin();
						return;
					}
					if (frame.t === "error" && frame.resync) {
						// A hello still awaiting its welcome is retried by the welcome timer.
						if (this.#welcomeTimer === null) rejoin(frame.message, true);
						return;
					}
					if (frame.t === "error" && joined && this.#pendingSnapshot) {
						// An error is about now, not about the snapshot behind it.
						this.#applyFrame(frame);
						return;
					}
					if (frame.t === "error" && !this.#welcomed && !this.#left) {
						// Pre-welcome errors are the host's targeted reply to our
						// hello (e.g. protocol mismatch): no welcome will follow.
						// Fail the join with the host's message instead of hanging
						// until the welcome timeout.
						this.#clearWelcomeTimer();
						const fallback = collabProtoFallback(frame.message, helloProto);
						if (fallback !== undefined) {
							helloProto = fallback;
							this.#armWelcomeTimer(onWelcomeTimeout);
							sendHello();
							return;
						}
						if (joined) {
							// A host that refuses the hello of a joined guest has no replica to offer it any more.
							this.#ctx.showError(`Collab host: ${frame.message}`);
							this.#restoreAfterDisconnect();
						} else firstWelcome.reject(new Error(frame.message));
						return;
					}
					// The host sends live traffic alongside the chunks, and all of it
					// follows the snapshot; it also follows a live compaction transfer
					// still arriving.
					if (this.#pendingSnapshot || this.#liveQueue.length > 0) {
						// Replayed host questions precede the chunks; each one is progress, within a bound.
						if (this.#pendingSnapshot && frame.t === "ui-request" && this.#snapshotPrefixRemaining > 0) {
							this.#snapshotPrefixRemaining--;
							this.#armSnapshotProgressTimer();
						}
						this.#holdLive(frame);
						return;
					}
					if (!this.#welcomed) return;
					const result = this.#applyFrame(frame);
					if (result) await result;
				})
				.catch(err => {
					if (this.#isStale(connection, sync)) return;
					logger.warn("collab guest frame apply failed", { type: frame.t, error: String(err) });
					if (!joined) {
						firstWelcome.reject(toError(err));
						return;
					}
					if (frame.t === "compaction-fragment") this.#resetFragments();
					this.#ctx.showError(`Collab replication failed: ${String(err)}`);
					if (
						frame.t === "welcome" ||
						frame.t === "snapshot-chunk" ||
						(frame.t === "compaction-fragment" && frame.scope === "snapshot") ||
						!this.#welcomed
					) {
						// The replica never loaded, so there is nothing to keep.
						this.#restoreAfterDisconnect();
					} else {
						// A replica that missed or mangled a frame no longer matches the host's; load it again.
						rejoin(frame.t === "leaf" ? "its active branch is not in the replica" : "replication failed");
					}
				});
		};
		socket.onClose = (reason, willReconnect) => {
			connectionOpen = false;
			this.#connectionGeneration++;
			this.#welcomed = false;
			this.#pendingSnapshot = null;
			this.#clearWelcomeTimer();
			this.#clearSnapshotProgressTimer();
			this.#resetFragments();
			this.#flushPendingTranscripts();
			if (this.#left) return;
			if (!joined) {
				firstWelcome.reject(new Error(reason));
				return;
			}
			if (willReconnect) {
				this.#ctx.showStatus(`Collab connection lost (${reason}), reconnecting…`, { dim: true });
				return;
			}
			this.#ctx.showStatus(`Collab session ended (${reason})`);
			this.#restoreAfterDisconnect();
		};
		try {
			socket.connect();
			// Cover a blackholed WebSocket handshake too; onOpen resets the timer.
			this.#armWelcomeTimer(onWelcomeTimeout);
			await firstWelcome.promise;
			if (this.#left) throw new Error("Collab join cancelled");
		} catch (err) {
			this.#joinReject = null;
			try {
				await this.#restoreLocalSession();
			} catch (restoreError) {
				throw new AggregateError([err, restoreError], `${err}; local restoration failed: ${restoreError}`);
			}
			throw err;
		} finally {
			this.#joinReject = null;
			this.#clearWelcomeTimer();
			this.#clearSnapshotProgressTimer();
		}
	}

	/** User-initiated leave (or post-disconnect cleanup): restore the previous session. */
	async leave(_reason: string): Promise<void> {
		await this.#restoreLocalSession();
	}

	sendPrompt(text: string, images?: ImageContent[]): void {
		if (this.#rejectReadOnly()) return;
		this.#socket?.send({ t: "prompt", text, images: images && images.length > 0 ? images : undefined });
	}

	/**
	 * Ask the host to rewind its active branch to a transcript entry. With `resend`, the guest sends the
	 * restored prompt again once the host confirms the rewind, instead of leaving it in the composer.
	 */
	rewind(entryId: string, resend = false): void {
		if (this.#rejectReadOnly()) return;
		if (!this.canRewind) {
			this.#ctx.showStatus("This collab host does not support rewind");
			return;
		}
		const socket = this.#socket;
		if (!socket) return;
		const reqId = this.#nextRewindReqId++;
		this.#pendingRewinds.set(reqId, resend);
		socket.send({ t: "rewind", reqId, entryId });
	}

	sendAbort(): void {
		if (this.#rejectReadOnly()) return;
		this.#socket?.send({ t: "abort" });
	}

	/**
	 * Latch the welcome metadata and prime the snapshot accumulator. The
	 * heavy resume work (file write, `switchSession`, render) only happens in
	 * {@link #finalizeSnapshot}, so the small welcome frame clears the join
	 * timeout immediately even when the transcript still has to stream in.
	 */
	#beginWelcome(frame: WelcomeFrame, isResync: boolean): void {
		if (this.#left) return;
		// The welcome replays every dialog the host still has open to this guest,
		// whether it answers our hello or a resync the host started itself.
		this.#clearUiRequests();
		// It also supersedes whatever the previous one had in flight.
		this.#resetFragments();
		this.#pendingSnapshot = {
			header: frame.header,
			state: frame.state,
			agents: frame.agents,
			readOnly: frame.readOnly === true,
			canRewind: frame.rewind === true,
			entryCount: frame.entryCount,
			entries: [],
			isResync,
			leafId: frame.leafId,
		};
		this.#snapshotPrefixRemaining = 64;
		this.#armSnapshotProgressTimer();
	}

	/**
	 * Append a chunk to the pending snapshot. Returns `true` when the
	 * accumulator has gathered every entry the welcome promised, or the host
	 * tagged this chunk as `final`. The caller is responsible for invoking
	 * {@link #finalizeSnapshot} on the same applyChain microtask.
	 */
	#accumulateSnapshotChunk(frame: SnapshotChunkFrame): boolean {
		const pending = this.#pendingSnapshot;
		if (!pending) {
			logger.debug("collab guest dropping orphan snapshot-chunk");
			return false;
		}
		pending.entries.push(...frame.entries);
		if (
			pending.entries.length > pending.entryCount ||
			(frame.final && pending.entries.length !== pending.entryCount)
		) {
			throw new Error("Snapshot entry count does not match the welcome");
		}
		this.#snapshotPrefixRemaining = 0;
		const complete = pending.entries.length === pending.entryCount;
		if (complete) {
			this.#clearSnapshotProgressTimer();
		} else {
			this.#armSnapshotProgressTimer();
		}
		return complete;
	}

	/**
	 * Write the accumulated welcome snapshot to the replica file, (re)load it
	 * through the resume machinery, then apply the live frames that arrived
	 * behind the welcome.
	 *
	 * @returns whether the replica loaded and the guest is welcomed. A snapshot that cannot be
	 * used (its leaf is missing, a newer hello overtook it) returns false: the guest has not joined.
	 */
	async #finalizeSnapshot(): Promise<boolean> {
		const pending = this.#pendingSnapshot;
		this.#pendingSnapshot = null;
		this.#clearSnapshotProgressTimer();
		if (!pending || this.#left) return false;
		const fault = pending.leafId ? snapshotBranchFault(pending.entries, pending.leafId) : undefined;
		if (fault) {
			logger.warn("collab guest snapshot does not hold the host's active branch; requesting a fresh snapshot", {
				leafId: pending.leafId,
				fault,
			});
			this.#requestRejoin?.("its active branch is not in the snapshot");
			return false;
		}
		const connection = this.#connectionGeneration;
		const sync = this.#syncGeneration;
		const replicaPath = path.join(getConfigRootDir(), "collab", `${this.#roomId}-${this.#replicaId}.jsonl`);
		// A child of the host's session, as a sibling move is.
		const header = {
			...pending.header,
			id: this.#replicaId,
			parentSession: pending.header.id,
			forkTrigger: "collab",
			providerPromptCacheKey: SessionManager.getInheritedProviderPromptCacheKey(pending.header),
		};
		const lines = [header, ...pending.entries].map(entry => JSON.stringify(entry)).join("\n");
		const storage = new FileSessionStorage();
		this.#replicaLease ??= storage.claimSession(this.#replicaId, replicaPath) ?? undefined;
		// Published atomically: `omp gc` reads the replica's header to find its
		// lease, so a resync must never expose a truncated, headerless file.
		const tempPath = `${replicaPath}.${mintSessionId()}.tmp`;
		try {
			await Bun.write(tempPath, `${lines}\n`);
			await fs.rename(tempPath, replicaPath);
		} catch (err) {
			await fs.unlink(tempPath).catch(() => {});
			throw err;
		}
		if (this.#isStale(connection, sync)) return false;
		if (!this.#replicaActivated && this.#returnSessionFile) {
			// The local session becomes the return point only once it is on disk; an unwritten one would be lost.
			await this.#ctx.sessionManager.ensureOnDisk();
			this.#returnSessionFile = this.#ctx.sessionManager.getSessionFile() ?? null;
			if (this.#isStale(connection, sync)) return false;
		}

		// Resume through AgentSession without adopting the host's cwd. The replica
		// keeps its model: #applyHostState mirrors the host's, which runs inference.
		const switched = await this.#ctx.session.switchSession(replicaPath, { preserveLocalCwd: true, keepModel: true });
		if (switched === false) {
			throw new Error("Collab replica activation was cancelled");
		}
		this.#replicaActivated = true;
		if (pending.leafId === null) this.#ctx.sessionManager.resetLeaf();
		else if (pending.leafId && this.#ctx.sessionManager.getEntry(pending.leafId))
			this.#ctx.sessionManager.branch(pending.leafId);
		if (this.#isStale(connection, sync)) return false;
		// The replica loads with the context of its last entry; the host's leaf can name an earlier branch.
		if (pending.leafId !== undefined) {
			this.#ctx.session.agent.replaceMessages(this.#ctx.session.buildDisplaySessionContext().messages);
		}
		this.#ctx.eventController.resetTranscriptAnchors();
		this.#clearAgentMirror();
		this.state = pending.state;
		this.#reconcileLifecycle(pending.state.isStreaming);
		this.#applyHostState(pending.state);
		this.#ctx.resetObserverRegistry();
		this.#applyAgentSnapshots(pending.agents);
		this.#ctx.syncRunningSubagentBadge();
		this.#assistantStreamSynced = false;
		this.#streamedSnapshot = undefined;
		setSessionTerminalTitle(pending.state.sessionName ?? pending.header.title, pending.state.cwd);
		// #clearTransientUi() already cleared working rows; at the welcome/resync boundary,
		// absent host flags default to false so a reconnect to an older host clears stale
		// mirrored compaction/retry latches.
		await this.#renderReplicaTranscript({
			isCompacting: pending.state.isCompacting ?? false,
			isRetrying: pending.state.isRetrying ?? false,
		});
		if (this.#isStale(connection, sync)) return false;
		await this.#ctx.reloadTodos();
		if (this.#isStale(connection, sync)) return false;
		this.#updateStatusSegment();
		this.#readOnly = pending.readOnly;
		this.#canRewind = pending.canRewind;
		this.#welcomed = true;
		const suffix = this.#readOnly ? " (read-only)" : "";
		this.#ctx.showStatus(
			pending.isResync ? `Reconnected to collab session${suffix}` : `Joined collab session${suffix}`,
		);
		await this.#drainLive(connection, sync);
		return this.#welcomed;
	}

	/**
	 * Apply held live items in arrival order, up to the first transfer still arriving.
	 * A replayed frame can start a fresh hello, which empties the queue: the remaining
	 * frames belong to the old snapshot. A frame that fails to apply ends the drain and
	 * loads the replica again.
	 */
	async #drainLive(connection: number, sync: number): Promise<void> {
		while (!this.#isStale(connection, sync) && this.#welcomed && !this.#pendingSnapshot) {
			const item = this.#liveQueue[0];
			if (!item) return;
			let frame: CollabFrame;
			if (isLiveTransfer(item)) {
				if (!item.entry) return;
				frame = { t: "entry", entry: item.entry };
			} else {
				frame = item;
			}
			this.#liveQueue.shift();
			try {
				await this.#applyFrame(frame);
			} catch (err) {
				logger.warn("collab guest frame apply failed", { type: frame.t, error: String(err) });
				this.#ctx.showError(`Collab replication failed: ${String(err)}`);
				this.#requestRejoin?.("replication failed");
				return;
			}
		}
	}

	/** Render the replica's current branch without abandoning visible rows on render failure. */
	async #renderReplicaTranscript(activity: GuestHostActivity = {}): Promise<void> {
		const orphanedLiveBlocks = [
			...this.#ctx.pendingTools.values(),
			...this.#ctx.eventController.takeDisplaceableComponents(),
		];
		this.#clearTransientUi();
		try {
			await this.#ctx.renderInitialMessages({ clearTerminalHistory: true });
		} catch (err) {
			// The render rollback leaves old rows visible; seal their ticker handles
			// instead of disposing resources those rows still use.
			for (const handle of orphanedLiveBlocks) handle.seal();
			throw err;
		}
		reconcileGuestSnapshotHostState(this.#ctx, this.state?.isStreaming ?? false, activity);
	}

	/**
	 * Hold a live frame behind the snapshot or an unfinished compaction transfer. Consecutive
	 * updates of one message merge into the latest, keeping every streamed delta; another
	 * session event in between, or a transfer, ends the run.
	 */
	#holdLive(frame: CollabFrame): void {
		const live = this.#liveQueue;
		let held = frame;
		if (frame.t === "event" && frame.event.type === "message_update") {
			for (let i = live.length - 1; i >= 0; i--) {
				const prior = live[i];
				if (!prior || isLiveTransfer(prior)) break;
				if (prior.t !== "event") continue;
				const merged =
					prior.event.type === "message_update" ? mergeMessageUpdates(prior.event, frame.event) : undefined;
				if (merged) {
					live.splice(i, 1);
					held = { t: "event", event: merged };
				}
				break;
			}
		}
		if (live.length >= MAX_HELD_LIVE_ITEMS) throw new Error("Collab live frame backlog exceeded its limit");
		live.push(held);
	}

	/**
	 * Take one `compaction-fragment`. A finished snapshot transfer joins the snapshot as an
	 * entry of its own; a finished live transfer applies as an `entry`, in the order its first
	 * fragment arrived relative to other live frames.
	 *
	 * @returns whether this completed the snapshot and the guest is welcomed, so the join is finished.
	 * @throws when the fragment is malformed or out of order; the caller discards every transfer.
	 */
	async #applyFragment(frame: CompactionFragment): Promise<boolean> {
		const connection = this.#connectionGeneration;
		const sync = this.#syncGeneration;
		// This guest never asks for history pages.
		if (frame.scope === "history") return false;
		if (this.#staleTransfers.has(frame.transferId)) {
			if (frame.part === frame.parts - 1) this.#staleTransfers.delete(frame.transferId);
			return false;
		}
		const pending = this.#pendingSnapshot;
		if ((!this.#welcomed && !pending) || (frame.scope === "snapshot" && !pending)) {
			// Left over from a welcome this guest has since replaced.
			if (frame.part < frame.parts - 1) this.#rememberStaleTransfer(frame.transferId);
			return false;
		}
		// The wire entry type is the stored one without its closed unions; the host sent a stored entry.
		const entry = this.#fragments.accept(frame) as SessionEntry | undefined;
		if (frame.scope === "snapshot") {
			if (!entry) {
				this.#snapshotTransfers.set(frame.transferId, true);
				this.#armSnapshotProgressTimer();
				return false;
			}
			this.#snapshotTransfers.delete(frame.transferId);
			if (!this.#accumulateSnapshotChunk({ t: "snapshot-chunk", entries: [entry], final: false })) return false;
			return this.#finalizeSnapshot();
		}
		let transfer = this.#liveTransfers.get(frame.transferId);
		if (!transfer) {
			if (this.#liveQueue.length >= MAX_HELD_LIVE_ITEMS)
				throw new Error("Collab live frame backlog exceeded its limit");
			transfer = { transferId: frame.transferId };
			this.#liveTransfers.set(frame.transferId, transfer);
			this.#liveQueue.push(transfer);
		}
		if (entry) {
			transfer.entry = entry;
			this.#liveTransfers.delete(frame.transferId);
		}
		if (this.#liveTransfers.size > 0) this.#armFragmentProgressTimer();
		else this.#clearFragmentProgressTimer();
		await this.#drainLive(connection, sync);
		return false;
	}

	#rememberStaleTransfer(transferId: string): void {
		this.#staleTransfers.delete(transferId);
		this.#staleTransfers.add(transferId);
		for (const id of this.#staleTransfers) {
			if (this.#staleTransfers.size <= MAX_STALE_TRANSFERS) break;
			this.#staleTransfers.delete(id);
		}
	}

	/**
	 * Drop every compaction transfer and live frame held behind them. The fragments of a
	 * transfer that had not finished may still be on their way, and are ignored when they
	 * arrive instead of being taken for a protocol error.
	 */
	#resetFragments(): void {
		for (const id of this.#snapshotTransfers.keys()) this.#rememberStaleTransfer(id);
		for (const id of this.#liveTransfers.keys()) this.#rememberStaleTransfer(id);
		this.#snapshotTransfers.clear();
		this.#liveTransfers.clear();
		this.#liveQueue = [];
		this.#fragments.reset();
		this.#clearFragmentProgressTimer();
	}

	/** A live transfer that stops making progress ends in a fresh join, like a stalled snapshot. */
	#armFragmentProgressTimer(): void {
		this.#clearFragmentProgressTimer();
		this.#fragmentProgressTimer = setTimeout(() => {
			this.#fragmentProgressTimer = null;
			this.#applyChain = this.#applyChain.then(() => {
				if (this.#left || this.#liveTransfers.size === 0) return;
				this.#requestRejoin?.("timed out waiting for a compaction transfer");
			});
		}, SNAPSHOT_PROGRESS_TIMEOUT_MS);
	}

	#clearFragmentProgressTimer(): void {
		if (this.#fragmentProgressTimer !== null) {
			clearTimeout(this.#fragmentProgressTimer);
			this.#fragmentProgressTimer = null;
		}
	}

	/** Whether the work begun at these generations was overtaken by a close, a newer hello or leaving. */
	#isStale(connection: number, sync: number): boolean {
		return this.#left || connection !== this.#connectionGeneration || sync !== this.#syncGeneration;
	}

	#armWelcomeTimer(onTimeout: () => void): void {
		this.#clearWelcomeTimer();
		this.#welcomeTimer = setTimeout(() => {
			this.#welcomeTimer = null;
			onTimeout();
		}, WELCOME_TIMEOUT_MS);
	}

	#clearWelcomeTimer(): void {
		if (this.#welcomeTimer !== null) {
			clearTimeout(this.#welcomeTimer);
			this.#welcomeTimer = null;
		}
	}

	#armSnapshotProgressTimer(): void {
		const onTimeout = this.#onSnapshotTimeout;
		if (this.#left || onTimeout === null) return;
		this.#clearSnapshotProgressTimer();
		this.#snapshotProgressTimer = setTimeout(() => {
			this.#snapshotProgressTimer = null;
			onTimeout();
		}, SNAPSHOT_PROGRESS_TIMEOUT_MS);
	}

	#clearSnapshotProgressTimer(): void {
		if (this.#snapshotProgressTimer !== null) {
			clearTimeout(this.#snapshotProgressTimer);
			this.#snapshotProgressTimer = null;
		}
	}

	async #applyLeafFrame(leafId: string | null): Promise<void> {
		const previousLeafId = this.#ctx.sessionManager.getLeafId();
		if (leafId === null) this.#ctx.sessionManager.resetLeaf();
		else if (this.#ctx.sessionManager.getEntry(leafId)) this.#ctx.sessionManager.branch(leafId);
		else {
			logger.warn("collab guest leaf was not held; requesting a fresh snapshot", { leafId });
			this.#requestRejoin?.("its active branch is not in the replica");
			return;
		}
		if (this.#ctx.sessionManager.getLeafId() === previousLeafId) return;
		this.#ctx.session.agent.replaceMessages(this.#ctx.session.buildDisplaySessionContext().messages);
		await this.#renderReplicaTranscript();
		if (this.#left) return;
		await this.#ctx.reloadTodos();
		if (this.#left) return;
		this.#updateStatusSegment();
	}

	#applyFrame(frame: CollabFrame): void | Promise<void> {
		switch (frame.t) {
			case "leaf":
				return this.#applyLeafFrame(frame.leafId);
			case "rewind-result": {
				const resend = this.#pendingRewinds.get(frame.reqId);
				if (resend === undefined) break;
				this.#pendingRewinds.delete(frame.reqId);
				if (frame.error) {
					this.#ctx.showError(`Collab rewind failed: ${frame.error}`);
					break;
				}
				if (resend && frame.replaceDraft === true) {
					this.sendPrompt(frame.draft ?? "", frame.images);
					break;
				}
				if (frame.replaceDraft === true) {
					this.#ctx.composer.setDraft(frame.draft ?? "", frame.images);
					this.#ctx.updateEditorBorderColor();
				}
				break;
			}
			case "entry": {
				// Entries are never rendered directly — rendering is events-only
				// (prevents double-render). They keep the replica file, the agent's
				// message array (/dump, context estimates), and todos current.
				this.#ctx.sessionManager.ingestReplicatedEntry(frame.entry);
				if (frame.entry.type === "message") {
					this.#ctx.session.agent.replaceMessages([...this.#ctx.session.messages, frame.entry.message]);
				} else if (frame.entry.type === "compaction" || frame.entry.type === "branch_summary") {
					// Compaction/branch entries rewrite the host's model context: the
					// pre-boundary transcript collapses behind a summary. Appending
					// the entry alone leaves the replica holding the stale full
					// history, so rebuild the message array from the ingested entries
					// exactly as the host does after appendCompaction/branchWithSummary
					// (session-maintenance.ts, agent-session.ts).
					this.#ctx.session.agent.replaceMessages(this.#ctx.session.buildDisplaySessionContext().messages);
					// A selected-range Snapcompact replaces the transcript the host shows, and
					// no event describes it, so draw it from the replica.
					if (
						frame.entry.type === "compaction" &&
						isRecord(frame.entry.details) &&
						frame.entry.details.selectedRange === true
					)
						return this.#renderReplicaTranscript();
				}
				break;
			}
			case "event":
				// Hosts send every stopped loop as a flagged `agent_end` (see loop-end-wire.ts).
				this.#applyEvent(fromWireEvent(frame.event));
				break;
			case "state": {
				this.state = frame.state;
				this.#applyHostState(frame.state);
				setSessionTerminalTitle(frame.state.sessionName, frame.state.cwd);
				this.#updateStatusSegment();
				reconcileGuestSnapshotHostState(this.#ctx, frame.state.isStreaming, frame.state);
				this.#reconcileLifecycle(frame.state.isStreaming);
				break;
			}
			case "bus":
				// Mirrored host EventBus traffic (task subagent lifecycle/progress)
				// feeding the observer HUD and Agent Hub progress columns. The
				// observer registry listens on the shared observability bus.
				emitSubagentFrame(this.#ctx.eventBus, this.#ctx.subagentEventBus, frame.channel, frame.data);
				break;
			case "agents":
				this.#applyAgentSnapshots(frame.agents);
				this.#ctx.syncRunningSubagentBadge();
				break;
			case "ui-request":
				this.#presentUiRequest(frame.request);
				break;
			case "ui-request-end":
				this.#endUiRequest(frame.reqId);
				break;
			case "transcript": {
				const resolve = this.#pendingTranscripts.get(frame.reqId);
				if (resolve) {
					this.#pendingTranscripts.delete(frame.reqId);
					resolve({ text: frame.text, newSize: frame.newSize, error: frame.error, file: frame.file });
				}
				break;
			}
			case "bye": {
				this.#ctx.showStatus(`Collab session ended (${frame.reason})`);
				this.#restoreAfterDisconnect();
				break;
			}
			case "error":
				this.#ctx.showError(`Collab host: ${frame.message}`);
				break;
			default:
				logger.debug("collab guest ignoring unexpected frame", { type: frame.t });
		}
	}

	#applyEvent(event: AgentSessionEvent): void {
		// Orphan-delta guard: when joining mid-turn the message_start for the
		// in-flight assistant message predates the snapshot. message_update
		// carries the full accumulating message, so synthesize the missing start
		// before the first orphaned update; every other handler is tolerant of
		// unknown anchors (guarded by streaming/pendingTools lookups).
		if (event.type === "message_start" && event.message.role === "assistant") {
			this.#assistantStreamSynced = true;
			this.#streamedSnapshot = event.message;
		} else if (event.type === "message_update" && event.message.role === "assistant") {
			if (!this.#assistantStreamSynced) {
				this.#assistantStreamSynced = true;
				this.#streamedSnapshot = event.message;
				this.#dispatchEvent({ type: "message_start", message: event.message });
			}
			// The host supersedes still-queued updates of a streaming message, so
			// their per-update deltas (speech, extensions) never arrive. Replay the
			// text they carried, recovered from the cumulative snapshots.
			if (this.#streamedSnapshot) {
				for (const omitted of omittedStreamDeltas(
					this.#streamedSnapshot,
					event.message,
					event.assistantMessageEvent,
				)) {
					this.#mirrorEvent({ type: "message_update", message: event.message, assistantMessageEvent: omitted });
				}
			}
			this.#streamedSnapshot = event.message;
		} else if (event.type === "message_end") {
			this.#streamedSnapshot = undefined;
		}
		this.#mirrorEvent(event);
	}

	#mirrorEvent(event: AgentSessionEvent): void {
		this.#dispatchEvent(event);
		// Lifecycle mirror: the guest's own agent loop never runs, so the session's
		// extension-event path stays silent. Route the mirrored wire event through
		// the same mapping the session uses so extension-installed lifecycle
		// integrations (Herdr pane state, RPC trackers, stats) observe host
		// working/idle transitions while joined. Emissions chain (ordered but never
		// awaited inline) so a slow extension handler neither stalls frame
		// application nor completes out of order.
		const runner = this.#ctx.session.extensionRunner;
		if (runner) this.#lifecycleEmitter.emit(runner, event);
	}

	/**
	 * Feed a mirrored event through the same pipeline as a local session:
	 * `message_update` joins the controller's coalesced streaming rebuild and
	 * every other event runs serialized behind it, so a mirrored stream tail
	 * cannot reorder (message_update → message_end → agent_end). The host's run
	 * is the guest's main run, so it drives the run status and progress too.
	 */
	#dispatchEvent(event: AgentSessionEvent): void {
		this.#ctx.eventController.dispatchMainEvent(event).catch(err => {
			logger.warn("collab guest event dispatch failed", { type: event.type, error: String(err) });
		});
	}

	/**
	 * Reconcile the lifecycle mirror with a host activity snapshot. A guest that
	 * joins (or resyncs) mid-run missed the host's `agent_start`, and the mirror
	 * must not assume the wire's first event after (re)sync carries the boundary;
	 * a host that reports `isStreaming === false` may equally have settled before
	 * the guest ever saw a start. Synthesize the missing edge so extension
	 * handlers never miss a working/idle transition. This is not an exact replay
	 * of a local session: a `state` frame landing during host prompt setup
	 * synthesizes an `agent_start` that the real one then repeats, and the
	 * host's intermediate `willContinue` settles never reach the wire.
	 */
	#reconcileLifecycle(isStreaming: boolean): void {
		const runner = this.#ctx.session.extensionRunner;
		if (!runner) return;
		if (isStreaming) {
			if (!this.#lifecycleEmitter.sawAgentStart) {
				this.#lifecycleEmitter.emit(runner, { type: "agent_start" });
			}
		} else if (this.#lifecycleEmitter.sawAgentStart) {
			this.#lifecycleEmitter.emit(runner, { type: "agent_end", messages: [...this.#ctx.session.messages] });
		}
	}

	/**
	 * Apply the host's real model/thinking state to the replica agent so model
	 * display and context-window math are native (no display-string overrides).
	 * Pure agent-state mutation: session.setModel/setThinkingLevel would
	 * persist entries and clamp to local credentials. Display only: the session
	 * is a collab replica while this guest holds it, so no local request ever
	 * reaches the host's endpoint with this process's credentials.
	 */
	#applyHostState(state: CollabSessionState): void {
		const session = this.#ctx.session;
		if (
			state.model &&
			(session.agent.state.model?.id !== state.model.id ||
				session.agent.state.model?.provider !== state.model.provider)
		) {
			session.agent.setModel(state.model);
		}
		const level = state.thinkingLevel as ThinkingLevel | undefined;
		session.agent.setThinkingLevel(toReasoningEffort(level));
		session.agent.setDisableReasoning(shouldDisableReasoning(level));
	}

	/** Diff a host agent snapshot into the local registry (refs keep `session: null`). */
	#applyAgentSnapshots(agents: AgentSnapshot[]): void {
		const seen = new Set<string>();
		for (const snap of agents) seen.add(snap.id);
		for (const ref of this.agentRegistry.list()) {
			if (!seen.has(ref.id)) {
				this.agentRegistry.unregister(ref.id);
				this.#agentHasTranscript.delete(ref.id);
			}
		}
		for (const snap of agents) {
			if (this.agentRegistry.get(snap.id)) {
				this.agentRegistry.setStatus(snap.id, snap.status);
			} else {
				this.agentRegistry.register({
					id: snap.id,
					displayName: snap.displayName,
					kind: snap.kind,
					parentId: snap.parentId,
					session: null,
					status: snap.status,
				});
			}
			// Refs are returned by reference: patch host timestamps directly so
			// hub age/activity columns reflect the host, not local registration.
			const ref = this.agentRegistry.get(snap.id);
			if (ref) {
				ref.createdAt = snap.createdAt;
				ref.lastActivity = snap.lastActivity;
				ref.displayName = snap.displayName;
			}
			this.#agentHasTranscript.set(snap.id, snap.hasSessionFile);
		}
	}

	#clearAgentMirror(): void {
		for (const ref of this.agentRegistry.list()) {
			this.agentRegistry.unregister(ref.id);
		}
		this.#agentHasTranscript.clear();
	}

	/** Resolve every in-flight transcript request with null (resolvers clear their own timers). */
	#flushPendingTranscripts(): void {
		for (const resolve of this.#pendingTranscripts.values()) {
			resolve(null);
		}
		this.#pendingTranscripts.clear();
	}

	/**
	 * Surface a host `ui-request` (ask select/editor) through the local
	 * hook-dialog seam. The dialog settles on user submit/cancel — both send a
	 * `ui-response` (cancel carries `value: undefined`, mirroring the web
	 * client's Cancel button) — or when {@link #endUiRequest} aborts it because
	 * the host settled the request elsewhere; that path must NOT respond.
	 */
	#presentUiRequest(request: CollabUiRequest): void {
		// The host only targets writable peers; drop defensively on a read-only link.
		if (this.#readOnly || this.#pendingUiRequests.has(request.reqId)) return;
		if (request.kind === "form") return;
		const abort = new AbortController();
		this.#pendingUiRequests.set(request.reqId, abort);
		const dialog =
			request.kind === "select"
				? this.#ctx.showHookSelector(
						request.title,
						request.options,
						{
							signal: abort.signal,
							initialIndex: request.initialIndex,
							selectionMarker: request.selectionMarker,
							checkedIndices: request.checkedIndices,
							markableCount: request.markableCount,
							helpText: request.helpText,
						},
						{ kind: request.approval ? "permission" : "question" },
					)
				: this.#ctx.showHookEditor(request.title, request.prefill, { signal: abort.signal });
		dialog
			.then(value => {
				// Identity check: only the presentation that still owns the reqId
				// may respond. An abort from #endUiRequest / #clearUiRequests
				// removes (or replaces, on resync replay) the entry before this
				// microtask runs, so a dismissed dialog stays silent.
				if (this.#pendingUiRequests.get(request.reqId) !== abort) return;
				this.#pendingUiRequests.delete(request.reqId);
				this.#socket?.send({ t: "ui-response", reqId: request.reqId, value });
			})
			.catch(err => {
				if (this.#pendingUiRequests.get(request.reqId) === abort) {
					this.#pendingUiRequests.delete(request.reqId);
				}
				logger.warn("collab guest ui-request presentation failed", {
					reqId: request.reqId,
					error: String(err),
				});
			});
	}

	/** Host settled the request (answered elsewhere or aborted): dismiss without responding. */
	#endUiRequest(reqId: number): void {
		const abort = this.#pendingUiRequests.get(reqId);
		if (!abort) return;
		this.#pendingUiRequests.delete(reqId);
		abort.abort();
	}

	/**
	 * Dismiss every locally presented `ui-request` without responding: on
	 * resync the host replays the ones still pending, and on leave they are no
	 * longer ours to answer. Queued dialogs abort before the presented one
	 * (reverse insertion order) so settling the active dialog cannot flash the
	 * next queued one onto the surface first.
	 */
	#clearUiRequests(): void {
		if (this.#pendingUiRequests.size === 0) return;
		const aborts = [...this.#pendingUiRequests.values()];
		this.#pendingUiRequests.clear();
		for (const abort of aborts.reverse()) abort.abort();
	}

	#clearTransientUi(): void {
		this.#clearUiRequests();
		// The view's transient rows, streaming state and pending tools go; the compaction queue
		// belonged to the session being left, so it is dropped rather than handed to the editor.
		this.#ctx.clearTransientSessionUi({ viewOnly: true });
		this.#ctx.compactionQueuedMessages = [];
		this.#ctx.updatePendingMessagesDisplay();
	}

	#restoreAfterDisconnect(): void {
		void this.#restoreLocalSession().catch(err => {
			logger.warn("Collab local restoration failed", { error: String(err) });
			this.#ctx.showError(`Failed to restore local session: ${err instanceof Error ? err.message : String(err)}`);
		});
	}

	#restoreLocalSession(): Promise<boolean> {
		if (this.#restoration) return this.#restoration;
		this.#left = true;
		this.#joinReject?.(new Error("Collab join cancelled"));
		this.#clearSnapshotProgressTimer();
		this.#resetFragments();
		this.#pendingSnapshot = null;
		this.#pendingRewinds.clear();
		this.#socket?.close();
		this.#socket = null;
		// The host's terminal `agent_end` may never arrive (leave mid-run,
		// disconnect, `bye`): unlatch the pane before the local session takes
		// over so extensions do not stay stuck on the host's last `agent_start`,
		// and the run status and progress do not stay on the host's run.
		this.#reconcileLifecycle(false);
		this.#ctx.eventController.reconcileMainRun(false);
		this.#restoration = this.#runRestoreLocalSession();
		this.#ctx.collabController?.resumeAfterGuest(this.#restoration);
		return this.#restoration;
	}

	async #runRestoreLocalSession(): Promise<boolean> {
		// An already-running switch cannot be cancelled halfway through. Drain
		// it before rollback; no queued frame may reactivate the replica later.
		await this.#applyChain;
		try {
			if (this.#replicaActivated) await this.#resumeLocalSession();
		} finally {
			this.#replicaLease?.();
			this.#replicaLease = undefined;
		}
		if (this.#ctx.collabGuest !== this) return false;
		this.#ctx.setCollabGuest(undefined);
		this.#ctx.syncRunningSubagentBadge();
		return this.#replicaActivated;
	}

	async #resumeLocalSession(): Promise<void> {
		this.#ctx.statusLine.setCollabStatus(null);
		this.#flushPendingTranscripts();
		// A pending coalesced mirror message_update must not flush after leave.
		this.#ctx.eventController.resetTranscriptAnchors();
		this.#clearAgentMirror();
		this.#ctx.syncRunningSubagentBadge();
		this.#ctx.resetObserverRegistry();
		this.#clearTransientUi();
		this.#ctx.eventController.resetMainRun();
		// Replica file stays on disk: it is a valid session file outside the
		// sessions dir, so it never shows up in /resume but remains readable.
		if (this.#returnSessionFile) {
			await this.#ctx.handleResumeSession(this.#returnSessionFile);
			// The TUI resume wrapper returns void even when a hook or settings
			// flush cancels it. Only the actual local file can release ownership.
			if (this.#ctx.sessionManager.getSessionFile() !== this.#returnSessionFile) {
				throw new Error("Local session restoration was cancelled");
			}
			return;
		}
		if ((await this.#ctx.session.newSession()) === false) {
			throw new Error("Local session restoration was cancelled");
		}
		setSessionTerminalTitle(this.#ctx.sessionManager.getSessionName(), this.#ctx.sessionManager.getCwd());
		this.#ctx.statusLine.refresh();
		this.#ctx.statusLine.resetActiveTime();
		this.#ctx.updateEditorBorderColor();
		await this.#ctx.renderInitialMessages({ clearTerminalHistory: true });
		await this.#ctx.reloadTodos();
	}

	#updateStatusSegment(): void {
		this.#ctx.statusLine.setCollabStatus({
			role: "guest",
			participantCount: this.state?.participants.length ?? 1,
			stateOverride: this.state,
		});
	}
}
