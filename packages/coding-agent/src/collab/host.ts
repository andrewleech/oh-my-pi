/**
 * Host side of a collab live session.
 *
 * Taps the host session's event stream and SessionManager append chokepoint,
 * broadcasting entries/events/state to guests through the relay. Guests prompt
 * and abort through us; the host machine runs the agent and tools. The host's
 * subagent ecosystem is mirrored too: task EventBus traffic (observer HUD),
 * agent-registry snapshots (Agent Hub table), hub chat/kill/revive commands,
 * and incremental subagent-transcript reads.
 */

import { randomBytes, timingSafeEqual } from "node:crypto";
import * as fs from "node:fs/promises";
import type { ImageContent, TextContent } from "@oh-my-pi/pi-ai";
import { base64ImageDataFailureReason, isRecord, logger, SUPPORTED_IMAGE_MIME_TYPES } from "@oh-my-pi/pi-utils";
import {
	type BusChannel,
	COLLAB_ENTRY_OMITTED_CUSTOM_TYPE,
	COMPACTION_FRAGMENT_CHARS,
	MAX_COMPACTION_FRAGMENT_BYTES,
	type CollabUiRequest,
	type CollabUiRequestDraft,
	type CollabUiResponseValue,
	type AgentEvent as WireAgentEvent,
	type SessionEntry as WireSessionEntry,
} from "@oh-my-pi/pi-wire";
import { PRESERVE_KEY as SNAPCOMPACT_PRESERVE_KEY } from "@oh-my-pi/snapcompact";
import { isUserRequestEntry } from "../session/transcript/transcript-entry";
import { isTranscriptEntry } from "../session/session-context";
import { rewindToTranscriptEntry } from "../modes/rewind";
import type { InteractiveModeContext } from "../modes/types";
import { isBlobRef } from "../session/blob-store";
import { AgentLifecycleManager } from "../registry/agent-lifecycle";
import { type AgentRef, AgentRegistry } from "../registry/agent-registry";
import type { AgentSessionEvent } from "../session/agent-session";
import { toWireEvent } from "../session/loop-end-wire";
import { stripImagesFromMessage, USER_INTERRUPT_LABEL } from "../session/messages";
import type { SessionHeader, SessionEntry as StoredSessionEntry } from "../session/session-entries";
import { SideRequestError, startSideRequest } from "../task/side-request";
import { TASK_SUBAGENT_LIFECYCLE_CHANNEL, TASK_SUBAGENT_PROGRESS_CHANNEL } from "../task/types";
import { MAX_IMAGE_INPUT_BYTES } from "../utils/image-input";
import { generateRoomKey, generateWriteToken, importRoomKey } from "./crypto";
import { collabDisplayName } from "./display-name";
import type { CollabCommandOutcome } from "./host-commands";
import {
	type AgentSnapshot,
	COLLAB_PROMPT_MESSAGE_TYPE,
	COLLAB_PROTO,
	type CollabCommand,
	type CollabFrame,
	type CollabParticipant,
	type CollabPromptDetails,
	type CollabSessionState,
	encodeEntryFrame,
	encodeEventFrame,
	encodeFrame,
	encodeHistoryChunk,
	encodeSnapshotChunk,
	type EncodedFrame,
	formatCollabLink,
	formatCollabWebLink,
	generateRoomId,
	type HistoryWindow,
	mergeMessageUpdates,
	parseCollabLink,
} from "./protocol";
import {
	type CollabAccess,
	type CollabHostPublication,
	type CollabHostRegistrySource,
	type CollabHostSnapshot,
	publishCollabHost,
} from "./registry";
import { CollabSocket } from "./relay-client";
import { collabValueHash, placeholdImagesForReplication } from "./replication-images";
import {
	copyForReplication,
	MAX_REPLICATED_PAYLOAD_BYTES,
	oversizedEntryNotice,
	type ReplicatedEntry,
	replicationByteLength,
	serializeReplicatedEntry,
	serializeReplicatedEvent,
} from "./replication-shrink";
import { parseBudget, parseTailRequest, selectTurnWindow, type TailRequest } from "./tail";

/** A joined guest: `canWrite` is decided once at hello by the write token. */
interface CollabPeer {
	name: string;
	canWrite: boolean;
	/** `reqId` of this peer's side request that has no result yet; one at a time. */
	sideRequestInFlight: number | null;
}

/** Longest side request text, in characters. Prompt frames have no limit of their own. */
const MAX_SIDE_REQUEST_TEXT_CHARS = 32_768;
const MAX_SIDE_REQUEST_IMAGES = 4;

/**
 * Attachments rebuilt as `{ type, data, mimeType }`, or why they are unusable. Applies the session's image input
 * rules (supported mime type, canonical base64) with a cap on the total decoded size.
 */
export function validateSideRequestImages(
	images: unknown,
	maxTotalBytes = MAX_IMAGE_INPUT_BYTES,
): { images: ImageContent[] } | { problem: string } {
	if (images === undefined) return { images: [] };
	if (!Array.isArray(images)) return { problem: "side request images must be a list" };
	if (images.length > MAX_SIDE_REQUEST_IMAGES) {
		return { problem: `side requests take at most ${MAX_SIDE_REQUEST_IMAGES} images` };
	}
	const accepted: ImageContent[] = [];
	let totalBytes = 0;
	for (const [index, image] of images.entries()) {
		const label = `side request image ${index + 1}`;
		if (!isRecord(image) || image.type !== "image" || typeof image.data !== "string") {
			return { problem: `${label} is not an image` };
		}
		if (typeof image.mimeType !== "string" || !SUPPORTED_IMAGE_MIME_TYPES.has(image.mimeType)) {
			return { problem: `${label} has an unsupported type` };
		}
		const failure = base64ImageDataFailureReason(image.data);
		if (failure) return { problem: `${label}: ${failure}` };
		const padding = image.data.endsWith("==") ? 2 : image.data.endsWith("=") ? 1 : 0;
		totalBytes += Math.floor(((image.data.length - padding) * 3) / 4);
		if (totalBytes > maxTotalBytes) return { problem: "side request images are too large" };
		accepted.push({ type: "image", data: image.data, mimeType: image.mimeType });
	}
	return { images: accepted };
}

/** Events that change the footer state guests render. */
const STATE_TRIGGER_EVENTS: Record<string, true> = {
	agent_start: true,
	agent_pause: true,
	agent_end: true,
	message_end: true,
	tool_execution_end: true,
	thinking_level_changed: true,
	model_changed: true,
	advisor_cost_changed: true,
	auto_compaction_end: true,
};

const STATE_DEBOUNCE_MS = 100;
const AGENTS_DEBOUNCE_MS = 100;
/** Retry period for a resync notice the queue refused; a shed guest has no timer of its own. */
const RESYNC_RETRY_MS = 1_000;
const STREAMING_STATE_INTERVAL_MS = 2000;
const WELCOME_IMAGE_STRIP_THRESHOLD = 24 * 1024 * 1024;
const WIRE_AGENT_EVENT_TYPES: Record<WireAgentEvent["type"], true> = {
	agent_start: true,
	agent_end: true,
	turn_start: true,
	turn_end: true,
	message_start: true,
	message_update: true,
	message_end: true,
	tool_execution_start: true,
	tool_execution_update: true,
	tool_execution_end: true,
	notice: true,
	auto_compaction_start: true,
	auto_compaction_end: true,
	auto_retry_start: true,
	auto_retry_end: true,
	thinking_level_changed: true,
};

const WIRE_SESSION_ENTRY_TYPES: Record<WireSessionEntry["type"], true> = {
	message: true,
	custom_message: true,
	compaction: true,
	branch_summary: true,
	model_change: true,
	thinking_level_change: true,
};
const COLLAB_BUS_CHANNELS = [
	TASK_SUBAGENT_LIFECYCLE_CHANNEL,
	TASK_SUBAGENT_PROGRESS_CHANNEL,
] as const satisfies readonly BusChannel[];

let hostCommandsModule: Promise<typeof import("./host-commands")> | undefined;

/** Dispatch depends on the builtin registry, which imports the Collab host. */
function loadHostCommands(): Promise<typeof import("./host-commands")> {
	return (hostCommandsModule ??= import("./host-commands"));
}

function isWireAgentEvent(event: AgentSessionEvent): event is AgentSessionEvent & WireAgentEvent {
	return event.type in WIRE_AGENT_EVENT_TYPES;
}

function isWireSessionEntry(entry: StoredSessionEntry): entry is StoredSessionEntry & WireSessionEntry {
	return entry.type in WIRE_SESSION_ENTRY_TYPES;
}

/**
 * The nearest of entry `id` and its ancestors that guests receive ({@link isWireSessionEntry}); `id` itself when
 * the host holds no such entry. Null when the walk reaches the root, a `/clear` boundary (the host's context
 * starts after it, and guests never receive it), or the first repeat of a parent cycle, which a corrupt file can
 * hold and where the host's own walks stop too.
 */
function wireAncestorId(id: string | null, getEntry: (id: string) => StoredSessionEntry | undefined): string | null {
	let current = id;
	let seen: Set<string> | undefined;
	while (current !== null) {
		const entry = getEntry(current);
		if (!entry || isWireSessionEntry(entry)) return current;
		if (entry.type === "reset_boundary") return null;
		seen ??= new Set();
		if (seen.has(current)) return null;
		seen.add(current);
		current = entry.parentId;
	}
	return null;
}

/**
 * `entry` as guests receive it: its `parentId`, and its `activeLeafId` when that names an entry, is the nearest
 * ancestor guests receive. Guests receive no other entry (the `tool_execution_start` record before each tool
 * result, model usage, a mode change), so a link to one would name an entry no guest holds, and each walk of a
 * guest's parent links (the replica a guest resumes, the context it builds again after a compaction) would stop
 * there. The host holds the whole tree, so the link follows the host's own branch, also after a `/tree` move,
 * and is null past a `/clear` boundary, where the host's context starts ({@link wireAncestorId}).
 * Returns a copy when a link changes, else `entry` itself; never changes `entry`.
 */
function linkToWireAncestors<E extends StoredSessionEntry>(
	entry: E,
	getEntry: (id: string) => StoredSessionEntry | undefined,
): E {
	const parentId = wireAncestorId(entry.parentId, getEntry);
	if (typeof entry.activeLeafId !== "string") return parentId === entry.parentId ? entry : { ...entry, parentId };
	const activeLeafId = wireAncestorId(entry.activeLeafId, getEntry);
	if (parentId === entry.parentId && activeLeafId === entry.activeLeafId) return entry;
	return { ...entry, parentId, activeLeafId };
}

/**
 * The queue key one subagent's progress frames share: its agent id, which is unique where index and parent tool
 * call are not (eval `agent()` and workpool spawns all report index 0 with no parent call). Undefined for an
 * unkeyable payload, which then goes out unsuperseded.
 */
function progressKey(data: unknown): string | undefined {
	if (!isRecord(data) || !isRecord(data.progress) || typeof data.progress.id !== "string") return undefined;
	return `bus-progress:${data.progress.id}`;
}
const CONNECT_TIMEOUT_MS = 15_000;
/**
 * Max serialized size of one `transcript` reply frame. The hub relay rejects frames over 1 MiB (closing the host
 * socket), so this leaves room for the AES-GCM seal and the envelope header. JSON escaping can inflate the text,
 * so the reply is measured after serialization, not by raw bytes.
 */
const TRANSCRIPT_REPLY_MAX_BYTES = 900_000;
/**
 * Max raw transcript bytes read per fetch-transcript reply (guest re-requests from `newSize`). Escaping never
 * shrinks text, so no larger slice can fit {@link TRANSCRIPT_REPLY_MAX_BYTES}.
 */
export const TRANSCRIPT_READ_CAP = TRANSCRIPT_REPLY_MAX_BYTES;
const TRANSCRIPT_ENTRY_TOO_LARGE_ERROR = `transcript entry exceeds transcript fetch cap (${TRANSCRIPT_READ_CAP} bytes)`;
/**
 * Soft byte cap per `snapshot-chunk` frame. The first MB of a snapshot takes
 * ~3s through the default relay, so a 512 KB chunk lands well under the
 * guest's 30 s per-chunk progress timeout; oversized single entries still
 * ship in a chunk of their own. Measured in UTF-8 bytes — the unit the relay
 * and the seal step care about — not UTF-16 code units (#11433).
 */
const SNAPSHOT_CHUNK_BYTES = 512 * 1024;
const COMPACTION_FRAGMENT_ERROR =
	"This session contains a large Snapcompact archive. Reconnect with a guest that supports compaction fragments.";
const COMPACTION_LIMIT_ERROR = "The Snapcompact archive exceeds the collab transfer size limit.";
const MAX_RETAINED_BATCH_BYTES = 512 * 1024 * 1024;
const MAX_RETAINED_BATCH_WIRE_BYTES = 256 * 1024 * 1024;
const BATCH_LIMIT_ERROR = "Collab transfer backlog is full; reconnect to resync.";

class SnapcompactTransferLimitError extends Error {}

function* compactionFragments(
	json: string,
	entryId: string,
	scope: "snapshot" | "live" | "history",
	byteLength: number,
	reqId?: number,
): Generator<CollabFrame> {
	const transferId = randomBytes(16).toString("hex");
	const parts = Math.ceil(json.length / COMPACTION_FRAGMENT_CHARS);
	for (let part = 0; part < parts; part++) {
		const frame = {
			t: "compaction-fragment" as const,
			transferId,
			entryId,
			part,
			parts,
			byteLength,
			data: json.slice(part * COMPACTION_FRAGMENT_CHARS, (part + 1) * COMPACTION_FRAGMENT_CHARS),
		};
		if (scope === "history") {
			if (reqId === undefined) throw new Error("History fragment requires a request id");
			yield { ...frame, scope, reqId };
		} else {
			yield { ...frame, scope };
		}
	}
}
const MAX_PENDING_UI_REQUESTS = 64;
const RESYNC_MESSAGE = "the host discarded your backlog; rejoin to resync. Pending commands may have run; check before retrying";
/**
 * Value slices one peer may have queued at once. Every reply is a lazy batch
 * holding one slot of the peer's send queue. History pages get one slot, see
 * {@link CollabPeer.paging}.
 */
const MAX_PENDING_FETCHES_PER_PEER = 16;
/**
 * Frame bytes kept free around a `value` frame's `data`: its keys, `reqId`,
 * `offset`, `total` and `final`. Every number is at most 16 digits, so the
 * envelope stays under a hundred bytes.
 */
const VALUE_FRAME_ENVELOPE_BYTES = 256;
/**
 * Fetch-value transfers one peer keeps serialized between slice requests. A
 * guest loading several values at once interleaves their slices; one evicted
 * early is only re-serialized, and re-checked against its hash.
 */
const MAX_VALUE_TRANSFERS_PER_PEER = 4;

/**
 * End (exclusive, in UTF-16 units) of the `value` slice of `json` starting at
 * `offset`, sized so the slice costs at most `budget` UTF-8 bytes once the
 * frame re-escapes it. The guest counts offsets in UTF-16 units, but the
 * relay and seal step see UTF-8 bytes: a slice of CJK text costs 3 bytes per
 * unit, and a quote or backslash of the value's JSON is escaped again (2
 * bytes). Never splits a surrogate pair.
 */
function valueSliceEnd(json: string, offset: number, budget: number): number {
	let bytes = 0;
	let i = offset;
	while (i < json.length) {
		const unit = json.charCodeAt(i);
		let units = 1;
		let cost = 3;
		if (unit === 0x22 || unit === 0x5c) cost = 2;
		else if (unit < 0x20) cost = 6;
		else if (unit < 0x80) cost = 1;
		else if (unit < 0x800) cost = 2;
		else if (unit >= 0xd800 && unit <= 0xdfff) {
			const next = json.charCodeAt(i + 1);
			if (unit <= 0xdbff && next >= 0xdc00 && next <= 0xdfff) {
				units = 2;
				cost = 4;
			} else {
				// A lone surrogate serializes as a `\uXXXX` escape.
				cost = 6;
			}
		}
		if (bytes + cost > budget) break;
		bytes += cost;
		i += units;
	}
	return i;
}

/**
 * Outcome of {@link CollabHost.requestGuestUi}. `answered` carries the guest's
 * response (an `undefined` value is a genuine guest cancel); `unavailable`
 * means delivery was refused or interrupted; neither is a guest cancel.
 * `legacy` means a form needs a per-field fallback for a legacy writer.
 */
export type CollabGuestUiResult =
	| { kind: "answered"; value: CollabUiResponseValue }
	| { kind: "unavailable" }
	| { kind: "legacy" };

interface PendingCollabUiRequest {
	request: CollabUiRequest;
	promise: Promise<CollabGuestUiResult>;
	settle(result: CollabGuestUiResult): void;
	responsePending?: boolean;
	retriesPending?: number;
	/** Peers that were handed this dialog and can still answer it. */
	recipients: Set<number>;
	holders: Set<number>;
	audience?: "legacy" | "form";
	signal?: AbortSignal;
	retainOnReconnect?: boolean;
	validate?: (value: CollabUiResponseValue) => boolean;
	canDeliverForm?: () => boolean;
	formDeliveryChecked?: boolean;
}

/** The JSON a fetch-value transfer serves, fixed when its first slice passed the hash check. */
interface ValueTransfer {
	hash: string;
	json: string;
}

interface TailSnapshot {
	header: SessionHeader;
	entries: (StoredSessionEntry & WireSessionEntry)[];
	history: HistoryWindow;
}

interface SharedSnapshot {
	entries: { json: string[]; bytes: number[]; fragments: (string | undefined)[] };
	retainedBytes: number;
	wireBytes: number;
	refs: number;
}

interface CollabPeer {
	name: string;
	canWrite: boolean;
	capabilities: string[];
	compactionFragments: boolean;
	historyCompactionFragments: boolean;
	fetches: number;
	/**
	 * A history page is queued. A page is a deep copy of up to the whole
	 * branch (`maxBytes` is optional), so only one is held per peer; the guest
	 * pages one at a time anyway.
	 */
	paging: boolean;
	/** The tail the guest asked for at hello; every welcome it gets, a resync's included, honours it. */
	tailRequest: TailRequest | null;
	/** The last welcome sent the guest a tail, so it may page in earlier history. */
	tail: boolean;
	/**
	 * Fetch-value transfers in progress, keyed by entry id and path, oldest
	 * first. Without it every slice request re-serializes and re-hashes the
	 * whole original, which is quadratic in a large value; it also cuts every
	 * slice of one transfer from the same string. Dropped with the peer record.
	 */
	values: Map<string, ValueTransfer>;
}


/**
 * Identity a host publishes to the local registry. The controller that owns
 * hosting supplies a process-lifetime `instanceId` and bumps `generation` for
 * every room it starts; `access` caps what the registry hands out for this
 * room (the room itself always carries a write token for its own links).
 */
export interface CollabHostOptions {
	instanceId?: string;
	generation?: number;
	access?: CollabAccess;
	/**
	 * Whether guests may drive the session yet: prompts, interrupts, and agent
	 * commands are refused with an error frame while this returns false. Joins,
	 * transcript fetches, and dialog answers are always accepted, so a writer
	 * can still answer a question raised while the session is starting up.
	 * Defaults to always ready.
	 */
	guestActionsReady?: () => boolean;
	/**
	 * Called once when the relay ends the room for good after it opened —
	 * a non-retryable close or fatal socket failure (e.g. send backlog), not
	 * `stop()`. Teardown has already begun; the owner may start a successor.
	 */
	onEnded?: () => void;
}

/**
 * `start()` rejects with this when `stop()` deliberately ends the room while it
 * is still connecting (session switch, access upgrade, `/collab stop`,
 * shutdown), as opposed to a relay failure.
 */
export class CollabHostStoppedError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "CollabHostStoppedError";
	}
}

/**
 * `start()` rejects with this when the relay never opened the room: the first
 * connection closed or timed out. The room was never joinable or published, so
 * an owner may retry it without guests or the registry having seen it.
 */
export class CollabRelayUnavailableError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "CollabRelayUnavailableError";
	}
}

export class CollabHost {
	#ctx: InteractiveModeContext;
	#socket: CollabSocket | null = null;
	#link = "";
	#webLink = "";
	#viewLink = "";
	#webViewLink = "";
	#writeToken: Uint8Array | null = null;
	#sessionId: string;
	#startedAt = 0;
	readonly #instanceId: string;
	readonly #generation: number;
	readonly #guestActionsReady: () => boolean;
	readonly #onEnded: (() => void) | undefined;
	readonly #access: CollabAccess;
	#relayConnected = false;
	#registryPublication: CollabHostPublication | null = null;
	/** Publication still being created; teardown awaits and withdraws it. */
	#pendingPublication: Promise<CollabHostPublication | null> | null = null;
	/** Set by the first teardown (explicit stop or fatal relay close); every later stop() awaits it. */
	#teardownDone: Promise<void> | null = null;
	/** Rejects the in-flight first-open wait when `stop()` overtakes `start()`. */
	#abortStart: ((reason: Error) => void) | null = null;
	#unsubscribe?: () => void;
	/**
	 * Guest identity and permission, keyed by relay peer id. Drives the
	 * participant list, notices, the status segment and the writable-peer fan-out.
	 * Deliverability is not its job: {@link CollabSocket.isServing} owns that, and
	 * the two disagree on purpose while a peer is connected but has not said hello
	 * yet, and after a shed, when the peer leaves the participant list but is
	 * still owed a resync error.
	 */
	#peers = new Map<number, CollabPeer>();
	#retainedBatchBytes = 0;
	#retainedBatchWireBytes = 0;
	/**
	 * Never reset, including across a room recreation: ids must not be reissued, or
	 * a late `ui-response` carrying an old id would settle an unrelated new request.
	 * An old id that maps to nothing is harmless.
	 */
	#uiReqSeq = 0;
	#pendingUi = new Map<number, PendingCollabUiRequest>();
	#lastStateJson = "";
	#stateDebounce: Timer | null = null;
	/** Notices refused by the queue, retried until admitted or the peer leaves. */
	#unnotified = new Map<number, Extract<CollabFrame, { t: "error" | "bye" }>>();
	/** Terminal notices remain authoritative until the relay reports the peer left. */
	#queuedTerminalNotices = new Set<number>();
	#resyncRetry: Timer | null = null;
	#streamingInterval: Timer | null = null;
	#agentsDebounce: Timer | null = null;
	#busUnsubscribers: (() => void)[] = [];
	#registryUnsubscribe?: () => void;
	#commandsUnsubscribe?: () => void;
	/** Guest-runnable commands; `undefined` until built and again after the set changes. */
	#commands: CollabCommand[] | undefined;
	/** Build shared by concurrent callers; dropped when the set changes mid-build. */
	#commandsBuild: Promise<CollabCommand[] | undefined> | undefined;
	/** Bumped on every command-set change so a stale build is neither cached nor broadcast. */
	#commandsVersion = 0;
	/**
	 * Guest command running per peer id, one at a time. The token lets a run
	 * that outlived its peer (left, or room recreated) skip its reply instead of
	 * answering whoever holds the id now.
	 */
	#commandRuns = new Map<number, object>();
	#guestLeafId: string | null = null;
	#leafSyncScheduled = false;
	#rewindRunning = false;
	#snapcompactInProgress = false;
	#forkingPeers = new Set<CollabPeer>();
	/** Set the moment `stop()` begins; `#stopped` follows once teardown has run. */
	#stopping = false;
	/** The in-flight or finished `stop()`; concurrent callers share it. */
	#stopDone: Promise<void> | undefined;
	#stopped = false;
	/** Bumped on every `message_start`; keys a streaming message's superseding updates. */
	#messageSeq = 0;
	/** A resync is waiting to take its snapshot; further overflows join it. */
	#resyncQueued = false;
	#resyncSnapshot: { header: SessionHeader; entries: readonly StoredSessionEntry[] } | undefined;
	#resyncSerialized = new Map<string, SharedSnapshot>();
	/** The last `message_update` queued for broadcast, as sent, for merging into the next one. */
	#lastUpdate: { event: Extract<AgentSessionEvent, { type: "message_update" }>; frame: EncodedFrame } | undefined;

	constructor(ctx: InteractiveModeContext, options: CollabHostOptions = {}) {
		this.#ctx = ctx;
		this.#instanceId = options.instanceId ?? randomBytes(8).toString("hex");
		this.#generation = options.generation ?? 1;
		this.#access = options.access ?? "control";
		this.#guestActionsReady = options.guestActionsReady ?? (() => true);
		this.#onEnded = options.onEnded;
		// The room mirrors the session that is active when it is created; the
		// frame guard and the registry snapshot compare against this from then on.
		this.#sessionId = ctx.sessionManager.getSessionId();
	}

	/** Registry identity shared by every room this process hosts. */
	get instanceId(): string {
		return this.#instanceId;
	}

	/** Registry generation of this room; a later room in the same process has a higher one. */
	get generation(): number {
		return this.#generation;
	}

	/** Highest access the registry hands out for this room. */
	get access(): CollabAccess {
		return this.#access;
	}

	/** Session this room mirrors; fixed at `start()`. */
	get sessionId(): string {
		return this.#sessionId;
	}

	get stopped(): boolean {
		return this.#stopped;
	}

	/**
	 * The room is ending or gone. Checked before any guest action or mirrored
	 * frame: `stop()` drains the goodbye and awaits registry withdrawal before
	 * the socket closes, and no guest prompt, abort, answer, or join may reach
	 * the session — nor may any frame reach guests — once it has begun. The
	 * controller treats an ending room as absent, so `/collab` starts a new
	 * room instead of re-printing one that is about to close.
	 */
	get ending(): boolean {
		return this.#stopping || this.#stopped;
	}

	/** True while a host-side question is retained for (or shown to) a writable guest. */
	get inputRequired(): boolean {
		return this.#pendingUi.size > 0;
	}

	get relayConnected(): boolean {
		return this.#relayConnected;
	}

	get link(): string {
		return this.#link;
	}

	/** Browser deep link for the configured collab web UI. */
	get webLink(): string {
		return this.#webLink;
	}

	/** Read-only variant of {@link link}: bare room key, no write token. */
	get viewLink(): string {
		return this.#viewLink;
	}

	/** Read-only variant of {@link webLink}. */
	get webViewLink(): string {
		return this.#webViewLink;
	}

	get participants(): CollabParticipant[] {
		const list: CollabParticipant[] = [{ name: collabDisplayName(this.#ctx), role: "host" }];
		for (const peer of this.#peers.values()) {
			list.push({ name: peer.name, role: "guest", readOnly: peer.canWrite ? undefined : true });
		}
		return list;
	}

	/**
	 * Mirror a host-side question to writable guests. Requests are retained while
	 * connecting. A form returns `legacy` when only legacy writers are available.
	 * Before the first form delivery, `canDeliverForm` can refuse delivery. A form's
	 * non-cancel response must pass `validate`, when supplied.
	 * Set `retainOnReconnect` only for a request backed by a local dialog whose
	 * lifetime still owns the signal: authenticated writers can then resume it
	 * after a transport reconnect. Stop and session replacement always discard it.
	 * All current production callers opt in. The false default is a safeguard for
	 * future guest-only callers without a local dialog to own cancellation: their
	 * waits settle as unavailable when the relay recreates the room.
	 *
	 * Refused, and the room ended, once the active session is no longer the
	 * one this room mirrors: `/resume` runs the new session's `session_switch`
	 * hooks before the session-change callbacks fire, so a dialog raised there
	 * must stay local rather than reach the previous session's guests.
	 */
	requestGuestUi(
		request: CollabUiRequestDraft,
		signal?: AbortSignal,
		options?: {
			retainOnReconnect?: boolean;
			validate?: (value: CollabUiResponseValue) => boolean;
			canDeliverForm?: () => boolean;
			audience?: "legacy" | "form";
		},
	): Promise<CollabGuestUiResult> | null {
		if (!this.#guestTrafficAllowed() || signal?.aborted || this.#pendingUi.size >= MAX_PENDING_UI_REQUESTS)
			return null;
		if (request.kind === "form" && !options?.audience && !this.#hasFormPeers() && this.#hasWritablePeers())
			return Promise.resolve({ kind: "legacy" });
		const formDeliveryChecked = request.kind === "form" && this.#hasFormPeers();
		if (formDeliveryChecked && options?.canDeliverForm && !options.canDeliverForm())
			return Promise.resolve({ kind: "unavailable" });
		const reqId = ++this.#uiReqSeq;
		const fullRequest: CollabUiRequest = { ...request, reqId };
		const { promise, resolve } = Promise.withResolvers<CollabGuestUiResult>();
		const recipients = new Set<number>();
		const holders = new Set<number>();
		let settled = false;
		const settle = (result: CollabGuestUiResult): void => {
			if (settled) return;
			settled = true;
			signal?.removeEventListener("abort", onAbort);
			this.#pendingUi.delete(reqId);
			this.#endUiRequest(reqId, holders);
			resolve(result);
		};
		const onAbort = (): void => settle({ kind: "unavailable" });
		signal?.addEventListener("abort", onAbort, { once: true });
		// The queue can refuse a targeted frame and the caller has no timeout, so track
		// who actually holds the dialog. With no writer connected yet, the ask waits for
		// the first one to join; writers that all refused it can never answer.
		const hadWritable = this.#hasEligiblePeers(options?.audience ?? (request.kind === "form" ? "form" : undefined));
		for (const peerId of this.#sendWritablePeers(
			{ t: "ui-request", request: fullRequest },
			undefined,
			options?.audience,
		)) {
			recipients.add(peerId);
			holders.add(peerId);
		}
		this.#pendingUi.set(reqId, {
			request: fullRequest,
			promise,
			recipients,
			holders,
			audience: options?.audience,
			signal,
			retainOnReconnect: options?.retainOnReconnect,
			settle,
			validate: options?.validate,
			canDeliverForm: options?.canDeliverForm,
			formDeliveryChecked,
		});
		if (hadWritable && recipients.size === 0) settle({ kind: "unavailable" });
		return promise;
	}

	/** Allow form-capable writers to take an existing legacy field request. */
	allowFormPeersForFields(signal: AbortSignal): void {
		if (signal.aborted) return;
		for (const pending of this.#pendingUi.values()) {
			if (pending.signal !== signal || pending.audience !== "legacy") continue;
			pending.audience = undefined;
			if (pending.responsePending) continue;
			for (const peer of this.#sendWritablePeers(
				{ t: "ui-request", request: pending.request },
				pending.recipients,
			)) {
				pending.recipients.add(peer);
				pending.holders.add(peer);
			}
			if (pending.recipients.size === 0 && this.#hasWritablePeers()) pending.settle({ kind: "unavailable" });
		}
	}

	#hasWritablePeers(): boolean {
		for (const peer of this.#peers.values()) {
			if (peer.canWrite) return true;
		}
		return false;
	}

	#hasFormPeers(): boolean {
		for (const peer of this.#peers.values()) {
			if (peer.canWrite && peer.capabilities.includes("form-v2")) return true;
		}
		return false;
	}

	#hasEligiblePeers(audience?: "legacy" | "form"): boolean {
		for (const peer of this.#peers.values()) {
			if (peer.canWrite && (!audience || peer.capabilities.includes("form-v2") === (audience === "form")))
				return true;
		}
		return false;
	}

	/** @returns the writable peers outside {@link skip} the frame was admitted for. */
	#sendWritablePeers(frame: CollabFrame, skip?: ReadonlySet<number>, audience?: "legacy" | "form"): number[] {
		const socket = this.#socket;
		if (!socket || this.#sendSuppressed(frame)) return [];
		const admitted: number[] = [];
		for (const [peerId, peer] of this.#peers) {
			if (!peer.canWrite || skip?.has(peerId)) continue;
			if (audience && peer.capabilities.includes("form-v2") !== (audience === "form")) continue;
			if (frame.t === "ui-request" && frame.request.kind === "form" && !peer.capabilities.includes("form-v2"))
				continue;
			if (socket.send(frame, peerId)) admitted.push(peerId);
		}
		return admitted;
	}

	/**
	 * Dismiss a settled ask on every holder. A holder the queue refused for capacity
	 * alone would keep the dialog open with nothing left to close it, so the end falls
	 * back to a broadcast, which replica-bearing admission delivers or ends the room
	 * over. Guests ignore an end for a request they never held. A holder that left or
	 * was shed needs none: its rejoin clears every presentation.
	 */
	#endUiRequest(reqId: number, recipients: ReadonlySet<number>): void {
		const frame: CollabFrame = { t: "ui-request-end", reqId };
		const socket = this.#socket;
		if (!socket || this.#sendSuppressed(frame)) return;
		for (const peerId of recipients) {
			if (!this.#peers.get(peerId)?.canWrite || socket.send(frame, peerId) || !socket.isAdmitting(peerId)) continue;
			this.#broadcast(frame);
			return;
		}
	}

	/**
	 * Drop {@link peer} from every outstanding ask once it can no longer answer
	 * (departure, shed, or demotion). An ask left with no holder follows the posting
	 * rule in {@link requestGuestUi}: writers still present refused it, so it settles;
	 * with none, it waits for the next writer, which a shed guest's rejoin is. An
	 * answer awaiting a session transition owns the outcome instead.
	 */
	#dropAskRecipient(peer: number, formOnly = false): void {
		const writersRemain = this.#hasWritablePeers();
		const formWritersRemain = this.#hasFormPeers();
		for (const pending of this.#pendingUi.values()) {
			if (formOnly && pending.request.kind !== "form") continue;
			pending.holders.delete(peer);
			if (!pending.recipients.delete(peer) || pending.recipients.size > 0) continue;
			if (pending.responsePending || pending.retriesPending) continue;
			if (pending.request.kind === "form" && !pending.audience && !formWritersRemain && writersRemain)
				pending.settle({ kind: "legacy" });
			else if (this.#hasEligiblePeers(pending.audience ?? (pending.request.kind === "form" ? "form" : undefined)))
				pending.settle({ kind: "unavailable" });
		}
	}

	async start(relayUrl: string, webUrl = ""): Promise<void> {
		if (this.ending) throw new CollabHostStoppedError("collab host already stopped");
		const rawKey = generateRoomKey();
		const writeToken = generateWriteToken();
		const roomId = generateRoomId();
		this.#writeToken = writeToken;
		this.#link = formatCollabLink(relayUrl, roomId, rawKey, writeToken);
		this.#webLink = formatCollabWebLink(relayUrl, roomId, rawKey, writeToken, webUrl);
		this.#viewLink = formatCollabLink(relayUrl, roomId, rawKey);
		this.#webViewLink = formatCollabWebLink(relayUrl, roomId, rawKey, undefined, webUrl);
		const parsed = parseCollabLink(this.#link);
		if ("error" in parsed) throw new Error(parsed.error);
		const firstOpen = Promise.withResolvers<void>();
		// stop() may reject this before start() reaches its await (during key
		// import); mark the rejection handled so it can only surface at the await.
		firstOpen.promise.catch(() => {});
		this.#abortStart = firstOpen.reject;
		const key = await importRoomKey(rawKey);
		if (this.ending) throw new CollabHostStoppedError("collab host stopped before connecting");

		const socket = new CollabSocket({ wsUrl: parsed.wsUrl, role: "host", key });
		this.#socket = socket;

		const relayStatus = { key: "collab-relay" };
		let opened = false;
		socket.onOpen = () => {
			this.#relayConnected = true;
			if (opened) {
				if (!this.ending) this.#ctx.showStatus("Collab relay reconnected", relayStatus);
			} else {
				opened = true;
				firstOpen.resolve();
			}
		};
		socket.onRoomRecreated = () => this.#handleRoomRecreated();
		socket.onPeerOverload = peer => this.#handlePeerOverload(peer);
		socket.onBacklogDropped = () => {
			this.#queuedTerminalNotices.clear();
			this.#scheduleResyncRetry();
			for (const peer of this.#peers.values()) {
				peer.fetches = 0;
				peer.paging = false;
			}
			void this.#resyncPeers();
		};
		socket.onFrame = (frame, fromPeer) => this.#handleFrame(frame, fromPeer);
		socket.onControl = msg => {
			if (msg.t === "peer-left") this.#handlePeerLeft(msg.peer);
		};
		socket.onClose = (reason, willReconnect) => {
			this.#relayConnected = false;
			if (this.#stopping || this.#stopped) return;
			if (!opened) {
				// A close the socket would retry (unreachable relay, dropped handshake)
				// means the relay is unavailable; a fatal one means it refused the room.
				firstOpen.reject(willReconnect ? new CollabRelayUnavailableError(reason) : new Error(reason));
				return;
			}
			if (willReconnect) {
				this.#ctx.showStatus(`Collab relay connection lost (${reason}), reconnecting…`, relayStatus);
			} else {
				void this.#teardown();
				this.#ctx.session.emitNotice("warning", `Collab ended: ${reason}`, "collab");
				this.#onEnded?.();
			}
		};
		socket.connect();

		const timeout = setTimeout(
			() => firstOpen.reject(new CollabRelayUnavailableError("timed out connecting to relay")),
			CONNECT_TIMEOUT_MS,
		);
		try {
			await firstOpen.promise;
		} catch (err) {
			this.#stopped = true;
			socket.close();
			this.#socket = null;
			// A question retained while connecting has no room to reach anymore.
			for (const pending of this.#pendingUi.values()) pending.settle({ kind: "unavailable" });
			this.#pendingUi.clear();
			throw err;
		} finally {
			clearTimeout(timeout);
			this.#abortStart = null;
		}

		this.#startedAt = Date.now();
		// Subscribe as soon as the relay is open. A guest can join as soon as the
		// link is visible (auto-start installs the room before this resolves).
		// Frames are mirrored only while #broadcastAllowed() holds (at least one
		// peer); a joining guest's welcome snapshot covers everything before that.
		// The local registry work below is independent of this.
		this.#unsubscribe = this.#ctx.session.subscribe(event => {
			// Guests speak the per-loop `agent_end` wire shape (see loop-end-wire.ts).
			const wireEvent = toWireEvent(event);
			if (isWireAgentEvent(wireEvent)) this.#broadcastEvent(wireEvent);
			this.#onEventForState(event);
		});
		// Subagent frames publish on the session tree's observability bus at
		// any spawn depth; mirroring from it is what lets nested agents reach
		// guests at all. Embedders on the previous constructor signature only
		// wire a session bus — fall back to it so depth-1 frames keep flowing.
		const observabilityBus = this.#ctx.subagentEventBus ?? this.#ctx.eventBus;
		if (observabilityBus) {
			for (const channel of COLLAB_BUS_CHANNELS) {
				this.#busUnsubscribers.push(
					observabilityBus.on(channel, data => {
						if (!this.#broadcastAllowed()) return;
						// A progress frame is the subagent's whole progress so far, so a newer one
						// supersedes any still queued for the same subagent (as message_update does):
						// a busy host's subagents can't fill the queue behind a slow welcome.
						const key = channel === TASK_SUBAGENT_PROGRESS_CHANNEL ? progressKey(data) : undefined;
						if (key) this.#socket?.sendLatest(key, { t: "bus", channel, data });
						else this.#send({ t: "bus", channel, data });
					}),
				);
			}
		}
		this.#registryUnsubscribe = AgentRegistry.global().onChange(() => this.#scheduleAgentsBroadcast());
		this.#commandsUnsubscribe = this.#ctx.session.subscribeCommandMetadataChanged(() => this.#commandsChanged());
		this.#ctx.sessionManager.onEntryAppended = entry => {
			if (isWireSessionEntry(entry) && this.#broadcastAllowed()) {
				let replicated: ReplicatedEntry;
				try {
					replicated = this.#replicateEntry(entry);
				} catch {
					for (const peerId of this.#peers.keys()) {
						this.#send({ t: "bye", reason: "Could not resolve Snapcompact archive; rejoin to resync" }, peerId);
					}
					this.#peers.clear();
					this.#updateStatusSegment();
					return;
				}
				if (replicated.type === "compaction" && replicated.preserveData?.[SNAPCOMPACT_PRESERVE_KEY] != null) {
					let json: string;
					try {
						json = JSON.stringify(replicated);
					} catch {
						for (const peerId of this.#peers.keys()) {
							this.#send(
								{ t: "bye", reason: "Could not serialize Snapcompact archive; rejoin to resync" },
								peerId,
							);
						}
						this.#peers.clear();
						this.#updateStatusSegment();
						return;
					}
					const bytes = Buffer.byteLength(json, "utf8");
					if (bytes > MAX_REPLICATED_PAYLOAD_BYTES) {
						for (const [peerId, peer] of this.#peers) {
							if (!peer.compactionFragments || bytes > MAX_COMPACTION_FRAGMENT_BYTES) {
								this.#send(
									{
										t: "bye",
										reason:
											bytes > MAX_COMPACTION_FRAGMENT_BYTES
												? COMPACTION_LIMIT_ERROR
												: COMPACTION_FRAGMENT_ERROR,
									},
									peerId,
								);
								this.#peers.delete(peerId);
							} else if (
								this.#retainedBatchBytes + json.length * 2 > MAX_RETAINED_BATCH_BYTES ||
								this.#retainedBatchWireBytes + bytes > MAX_RETAINED_BATCH_WIRE_BYTES ||
								!this.#socket
							) {
								this.#send({ t: "bye", reason: BATCH_LIMIT_ERROR }, peerId);
								this.#peers.delete(peerId);
							} else {
								const fragments = compactionFragments(json, entry.id, "live", bytes);
								if (!this.#queueBatch(fragments, peerId, json.length * 2, bytes, false, 1, undefined, true)) {
									this.#send({ t: "bye", reason: BATCH_LIMIT_ERROR }, peerId);
									this.#peers.delete(peerId);
								}
							}
						}
						this.#updateStatusSegment();
						this.#guestLeafId = entry.id;
						this.#scheduleLeafSync();
						this.#scheduleStateBroadcast();
						return;
					}
				}
				const bounded = serializeReplicatedEntry(replicated);
				const shrunk = bounded.value;
				if (shrunk.type === "custom_message" && shrunk.customType === COLLAB_ENTRY_OMITTED_CUSTOM_TYPE) {
					this.#send({ t: "event", event: oversizedEntryNotice(entry.type) });
				}
				this.#socket?.send(encodeEntryFrame(bounded.json));
				this.#guestLeafId = entry.id;
			}
			this.#scheduleLeafSync();
			this.#scheduleStateBroadcast();
		};
		this.#ctx.sessionManager.onLeafChanged = () => this.#scheduleLeafSync();
		this.#updateStatusSegment();

		// Publish to the local host registry only after the relay connection
		// succeeded. Publication failure warns but never breaks hosting (#6099).
		// The in-flight task is tracked so a stop() that overtakes it withdraws
		// the result before resolving: a successor room reuses this endpoint.
		const publishing = publishCollabHost(this.#registrySource(), { instanceId: this.#instanceId }).then(
			publication => publication,
			err => {
				logger.warn("Collab host registry publication failed", { error: String(err) });
				this.#ctx.showStatus("Collab host discovery unavailable (omp collab list will not show this session)", {
					dim: true,
				});
				return null;
			},
		);
		this.#pendingPublication = publishing;
		const publication = await publishing;
		this.#pendingPublication = null;
		if (this.ending) {
			// stop() began, or the relay closed fatally, while publication was in
			// flight: withdraw it here too (close is idempotent) and refuse to
			// finish startup instead of installing a dead host that stays discoverable.
			if (publication) {
				await publication
					.close()
					.catch(err => logger.warn("Collab host registry withdrawal failed", { error: String(err) }));
			}
			if (this.#stopping) throw new CollabHostStoppedError("collab host stopped during startup");
			throw new Error("relay connection closed during startup");
		}
		this.#registryPublication = publication;
	}

	/**
	 * Broadcast a goodbye, detach all taps, withdraw the registry entry, and
	 * close the socket. Resolves once the room is fully gone — including a
	 * teardown the room started on its own after a fatal relay close — so a
	 * successor can safely reuse this instance's registry endpoint.
	 */
	async stop(reason: string): Promise<void> {
		if (this.#teardownDone) return this.#teardownDone;
		if (this.#stopped) return;
		this.#stopDone ??= this.#runStop(reason);
		return this.#stopDone;
	}

	async #runStop(reason: string): Promise<void> {
		this.#stopping = true;
		// Leave the public slot at once: `/collab` must not re-print, and `/join`
		// must not see as hosting, a room that already refuses frames.
		if (this.#ctx.collabHost === this) this.#ctx.collabHost = undefined;
		this.#abortStart?.(new CollabHostStoppedError(`collab host stopped: ${reason}`));
		const socket = this.#socket;
		if (socket) {
			// Revocation drops queued application data; only the goodbye may drain.
			socket.discardPendingSends();
			// Sealing is asynchronous; without the flush the goodbye would still be
			// in the send chain when #teardown closes the socket and drops it.
			socket.send({ t: "bye", reason });
			await socket.flush();
		}
		await this.#teardown();
	}

	#teardown(): Promise<void> {
		this.#teardownDone ??= this.#runTeardown();
		return this.#teardownDone;
	}

	async #runTeardown(): Promise<void> {
		if (this.#stopped) return;
		this.#stopped = true;
		// A room that ended on its own (fatal relay close) reaches here without
		// `#runStop`: leave the public slot before the first await as well.
		if (this.#ctx.collabHost === this) this.#ctx.collabHost = undefined;
		const publication = this.#registryPublication;
		this.#registryPublication = null;
		if (publication) {
			// close() removes discovery metadata synchronously before awaiting the
			// server shutdown, so a stopped room disappears from lists immediately;
			// awaiting it lets a successor room reuse the same instance endpoint.
			await publication
				.close()
				.catch(err => logger.warn("Collab host registry withdrawal failed", { error: String(err) }));
		}
		this.#ctx.sessionManager.onEntryAppended = undefined;
		this.#ctx.sessionManager.onLeafChanged = undefined;
		this.#unsubscribe?.();
		this.#unsubscribe = undefined;
		for (const unsubscribe of this.#busUnsubscribers) unsubscribe();
		this.#busUnsubscribers = [];
		this.#registryUnsubscribe?.();
		this.#registryUnsubscribe = undefined;
		this.#commandsUnsubscribe?.();
		this.#commandsUnsubscribe = undefined;
		this.#commandRuns.clear();
		clearTimeout(this.#stateDebounce ?? undefined);
		this.#stateDebounce = null;
		this.#unnotified.clear();
		this.#queuedTerminalNotices.clear();
		clearTimeout(this.#resyncRetry ?? undefined);
		this.#resyncRetry = null;
		clearTimeout(this.#agentsDebounce ?? undefined);
		this.#agentsDebounce = null;
		clearInterval(this.#streamingInterval ?? undefined);
		this.#streamingInterval = null;
		for (const pending of this.#pendingUi.values()) pending.settle({ kind: "unavailable" });
		this.#pendingUi.clear();
		this.#peers.clear();
		this.#socket?.close();
		this.#socket = null;
		this.#ctx.statusLine.setCollabStatus(null);
		// A publication still being created when the room ended is withdrawn
		// before stop() resolves: a successor room reuses this instance
		// endpoint, and this room's late cleanup must never unlink the winner.
		const pending = this.#pendingPublication;
		this.#pendingPublication = null;
		const late = pending ? await pending : null;
		if (late) {
			await late.close().catch(err => logger.warn("Collab host registry withdrawal failed", { error: String(err) }));
		}
	}

	/**
	 * The session this room mirrors is still the active one. Every path that
	 * reads or mutates session state on a guest's behalf (broadcasts, joins,
	 * prompts, registry queries) checks this first and refuses on a mismatch:
	 * the room mirrors nothing, welcomes nobody, and is absent from discovery
	 * while another session is active. It is suspended rather than ended
	 * because `switchSession()` adopts the target id before it commits and a
	 * failed switch restores the previous id without notifying anyone; only
	 * the committed change, delivered to the controller through the
	 * session-change callback, stops the room. A rolled-back switch simply
	 * finds the room current again.
	 */
	#sessionStillCurrent(): boolean {
		return this.#ctx.sessionManager.getSessionId() === this.#sessionId;
	}

	/** Live metadata and capability lookups served over the registry IPC. */
	#registrySource(): CollabHostRegistrySource {
		return {
			snapshot: () => this.#registrySnapshot(),
			link: access => (access === "view" ? this.#webViewLink : this.#webLink),
		};
	}

	/**
	 * Non-capability snapshot; URLs are only ever returned by `link`. A host
	 * that is ending, or whose session is not the active one, answers
	 * `snapshot_unavailable` to every registry op (the link op reads the
	 * snapshot first), so a listing omits it — without pruning — and no link
	 * is handed out for a room that already refuses joins.
	 */
	#registrySnapshot(): CollabHostSnapshot {
		if (!this.#guestTrafficAllowed()) throw new Error("collab room unavailable");
		if (this.#ctx.session.isSessionTransitioning) throw new Error("session transition in progress");
		const model = this.#ctx.session.model;
		return {
			instanceId: this.#instanceId,
			generation: this.#generation,
			pid: process.pid,
			sessionId: this.#sessionId,
			sessionName: this.#ctx.session.sessionName ?? null,
			cwd: this.#ctx.sessionManager.getCwd(),
			model: model ? { provider: model.provider, id: model.id } : null,
			startedAt: this.#startedAt,
			participants: this.participants.length,
			relayConnected: this.#relayConnected,
			inputRequired: this.inputRequired,
			// Same source as the guest footer's `isStreaming`, read at query time:
			// true for the whole turn, including tool execution, and false once
			// the agent ends — so a poller sees the session stop while the room
			// is still published.
			busy: this.#ctx.session.isStreaming,
			access: this.#access,
		};
	}

	/** Shared liveness and session-identity gate for guest traffic and deferred actions. */
	#guestTrafficAllowed(): boolean {
		return !this.ending && this.#sessionStillCurrent();
	}

	/**
	 * Outbound path for frame objects; stop() deliberately bypasses it for the
	 * final goodbye. Pre-serialized broadcasts gate on {@link #broadcastAllowed},
	 * which applies the same liveness/session checks.
	 */
	#send(frame: CollabFrame, toPeer = 0): void {
		// Existing dialog, Snapcompact and side request replies can settle during a
		// provisional session transition without exposing current-session data.
		if (this.#sendSuppressed(frame)) return;
		this.#socket?.send(frame, toPeer);
	}
	#queueBatch(
		frames: IterableIterator<CollabFrame | EncodedFrame>,
		peerId: number,
		retainedBytes: number,
		wireBytes: number,
		supersedeBatch = false,
		prefix = 1,
		shared?: SharedSnapshot,
		ordered = false,
	): boolean {
		const socket = this.#socket;
		const sharedRetained = shared && shared.refs === 0 ? shared.retainedBytes : 0;
		const sharedWire = shared && shared.refs === 0 ? shared.wireBytes : 0;
		if (
			!socket ||
			this.#retainedBatchBytes + retainedBytes + sharedRetained > MAX_RETAINED_BATCH_BYTES ||
			this.#retainedBatchWireBytes + wireBytes + sharedWire > MAX_RETAINED_BATCH_WIRE_BYTES
		) {
			try {
				frames.return?.(undefined);
			} catch (error) {
				logger.warn("collab: rejected batch cleanup failed", { error: String(error) });
			}
			return false;
		}
		this.#retainedBatchBytes += retainedBytes;
		this.#retainedBatchWireBytes += wireBytes;
		if (shared) {
			if (shared.refs++ === 0) {
				this.#retainedBatchBytes += shared.retainedBytes;
				this.#retainedBatchWireBytes += shared.wireBytes;
			}
		}
		let released = false;
		const release = () => {
			if (released) return;
			released = true;
			this.#retainedBatchBytes -= retainedBytes;
			this.#retainedBatchWireBytes -= wireBytes;
			if (shared && --shared.refs === 0) {
				this.#retainedBatchBytes -= shared.retainedBytes;
				this.#retainedBatchWireBytes -= shared.wireBytes;
				for (const [key, cached] of this.#resyncSerialized) {
					if (cached === shared) this.#resyncSerialized.delete(key);
				}
			}
		};
		const iterator: IterableIterator<CollabFrame | EncodedFrame> = {
			[Symbol.iterator]() {
				return this;
			},
			next() {
				try {
					const result = frames.next();
					if (result.done) release();
					return result;
				} catch (error) {
					release();
					throw error;
				}
			},
			return() {
				try {
					return frames.return?.(undefined) ?? { done: true, value: undefined };
				} finally {
					release();
				}
			},
		};
		return socket.sendBatch(iterator, peerId, retainedBytes, supersedeBatch, prefix, shared, ordered);
	}

	#nearestReplicatedAncestor(entryId: string | null): string | null {
		const id = wireAncestorId(entryId, id => this.#ctx.sessionManager.getEntry(id));
		return id !== null && this.#ctx.sessionManager.getEntry(id) ? id : null;
	}

	#replicateEntry(
		entry: StoredSessionEntry & WireSessionEntry,
		budget: { remaining: number } = { remaining: MAX_COMPACTION_FRAGMENT_BYTES },
	): ReplicatedEntry {
		entry = linkToWireAncestors(entry, id => this.#ctx.sessionManager.getEntry(id));
		if (entry.type !== "compaction" || !entry.preserveData) return entry as ReplicatedEntry;
		const archive = entry.preserveData[SNAPCOMPACT_PRESERVE_KEY];
		if (!isRecord(archive)) return entry as ReplicatedEntry;
		let archiveBytes = 0;
		const limit = Math.min(MAX_COMPACTION_FRAGMENT_BYTES, budget.remaining);
		const blobs = new WeakMap<object, { bytes: number; read(): string }>();
		const active = new Set<object>();
		const charge = (bytes: number): void => {
			archiveBytes += bytes;
			if (archiveBytes > limit) throw new SnapcompactTransferLimitError("Snapcompact archive exceeds collab transfer limit");
		};
		const countString = (text: string): void => {
			for (let i = 0; i < text.length; i++) {
				const code = text.charCodeAt(i);
				if (code < 0x20) charge(code === 8 || code === 9 || code === 10 || code === 12 || code === 13 ? 2 : 6);
				else if (code === 34 || code === 92) charge(2);
				else if (code < 0x80) charge(1);
				else if (code < 0x800) charge(2);
				else if (
					code >= 0xd800 &&
					code <= 0xdbff &&
					i + 1 < text.length &&
					text.charCodeAt(i + 1) >= 0xdc00 &&
					text.charCodeAt(i + 1) <= 0xdfff
				) {
					charge(4);
					i++;
				} else if (code >= 0xd800 && code <= 0xdfff) charge(6);
				else charge(3);
			}
		};
		const countArchive = (value: unknown, frame = false): void => {
			if (typeof value === "string") {
				countString(value);
				return;
			}
			if (!value || typeof value !== "object") return;
			if (active.has(value)) throw new Error("Cyclic Snapcompact archive");
			active.add(value);
			if (Array.isArray(value)) {
				for (const item of value) countArchive(item, frame);
			} else {
				for (const key of Object.keys(value)) {
					countString(key);
					const child = (value as Record<string, unknown>)[key];
					if (frame && key === "data" && typeof child === "string" && isBlobRef(child)) {
						const lazy = this.#ctx.sessionManager.resolveFrameData(child);
						if (!lazy) throw new Error("Snapcompact frame blob unavailable");
						blobs.set(value, lazy);
						charge(lazy.bytes);
					} else {
						countArchive(child, key === "frames");
					}
				}
			}
			active.delete(value);
		};
		countArchive(archive);
		budget.remaining -= archiveBytes;
		const materialize = (value: Record<string, unknown>): Record<string, unknown> => {
			const frames = Array.isArray(value.frames)
				? value.frames.map(frame => {
						if (!isRecord(frame) || typeof frame.data !== "string") return frame;
						if (!isBlobRef(frame.data)) return frame;
						const lazy = blobs.get(frame);
						const data = lazy?.read();
						if (data === undefined || isBlobRef(data) || data.length > lazy!.bytes)
							throw new Error("Snapcompact frame blob unavailable");
						return { ...frame, data };
					})
				: value.frames;
			const view = value.withoutThinking;
			const withoutThinking =
				isRecord(view) && isRecord(view.archive) ? { ...view, archive: materialize(view.archive) } : view;
			return { ...value, frames, withoutThinking };
		};
		return {
			...entry,
			preserveData: { ...entry.preserveData, [SNAPCOMPACT_PRESERVE_KEY]: materialize(archive) },
		} as ReplicatedEntry;
	}

	#scheduleLeafSync(): void {
		if (this.#leafSyncScheduled) return;
		this.#leafSyncScheduled = true;
		queueMicrotask(() => {
			this.#leafSyncScheduled = false;
			if (this.ending) return;
			const leafId = this.#nearestReplicatedAncestor(this.#ctx.sessionManager.getLeafId());
			if (leafId === this.#guestLeafId) return;
			this.#guestLeafId = leafId;
			this.#send({ t: "leaf", leafId });
		});
	}

	#sendSuppressed(frame: CollabFrame): boolean {
		return (
			this.ending ||
			(!this.#sessionStillCurrent() &&
				frame.t !== "ui-request-end" &&
				frame.t !== "snapcompact-from-result" &&
				frame.t !== "side-request-result")
		);
	}

	/**
	 * @param advisory the frame carries no replica state, so the queue drops it under
	 * pressure instead of shedding a peer.
	 * @returns whether the queue admitted the frame.
	 */
	#broadcast(frame: CollabFrame, advisory = false): boolean {
		if (this.#stopped || !this.#socket || this.#sendSuppressed(frame)) return false;
		return advisory ? this.#socket.broadcastAdvisory(frame) : this.#socket.send(frame);
	}

	/**
	 * Whether a mirrored broadcast has anyone to reach. Checked before any
	 * bound/serialize/seal work: an auto-started room usually has no guest, and
	 * the relay would discard the frame anyway. Nothing is lost by skipping it —
	 * guests ignore traffic until their welcome, which carries fresh state,
	 * agents, and the full snapshot.
	 */
	#broadcastAllowed(): boolean {
		return this.#peers.size > 0 && this.#guestTrafficAllowed();
	}

	/**
	 * Broadcast one session event, bounded and serialized once. A
	 * `message_update` still queued behind a backed-up uplink is merged into
	 * the next one (see {@link mergeMessageUpdates}); that path serializes the
	 * merged event again.
	 */
	#broadcastEvent(event: AgentSessionEvent): void {
		if (event.type === "message_start") this.#messageSeq++;
		if (!this.#broadcastAllowed()) return;
		const frame = encodeEventFrame(serializeReplicatedEvent(event).json);
		if (event.type !== "message_update") {
			if (event.type === "notice") this.#socket?.broadcastAdvisory(frame);
			else this.#socket?.send(frame);
			return;
		}
		// Each update carries the whole message so far, so a newer one supersedes
		// any still queued for the same message (#16956). Keyed per message so the
		// last update of one message is never superseded by the next one's. The
		// queued update's text delta is folded into the newer one's so guests
		// that speak every delta on arrival miss none.
		let queued = { event, frame };
		this.#socket?.sendLatest(`message_update:${this.#messageSeq}`, frame, waiting => {
			const previous = this.#lastUpdate;
			if (previous?.frame !== waiting) return undefined;
			const merged = mergeMessageUpdates(previous.event, event);
			if (!merged) {
				const previousDelta = previous.event.assistantMessageEvent.type;
				return previousDelta === "text_delta" || previousDelta === "thinking_delta" ? undefined : frame;
			}
			queued = { event: merged, frame: encodeEventFrame(serializeReplicatedEvent(merged).json) };
			return queued.frame;
		});
		this.#lastUpdate = queued;
	}

	#handleFrame(frame: CollabFrame, fromPeer: number): void {
		// Controls are dispatched synchronously while frames finish decrypting, so
		// a hello can land after its sender's `peer-left`. The socket settled the
		// peer's lifetime at reception; re-read it here rather than acting on a
		// sender that is already gone and registering a ghost participant.
		if (!this.#socket?.isServing(fromPeer)) {
			logger.debug("collab host ignoring frame from a peer it no longer serves", { type: frame.t, fromPeer });
			return;
		}
		// Served by the relay but not registered here: shed, or its welcome was
		// refused. Its frames would otherwise be judged as a read-only peer's.
		if (frame.t !== "hello" && !this.#peers.has(fromPeer)) {
			const notice = this.#unnotified.get(fromPeer);
			if (notice) {
				if (!this.#queuedTerminalNotices.has(fromPeer)) this.#sendOrRetryNotice(fromPeer, notice);
			} else this.#sendResync(fromPeer);
			return;
		}
		// An old-room answer may wait for rollback, but cannot settle against
		// another session. The response handler owns that bounded deferral.
		if (frame.t === "ui-response") {
			this.#handleUiResponse(frame.reqId, frame.value, fromPeer);
			return;
		}
		if (frame.t === "snapcompact-from") {
			void this.#handleSnapcompactFrom(frame.reqId, frame.entryId, fromPeer);
			return;
		}
		// A provisional /resume may roll back, so answer rather than drop: the guest
		// has no request timeout and would wait on this reqId forever.
		if (frame.t === "side-request" && !this.ending && !this.#sessionStillCurrent()) {
			this.#rejectSideRequestWhileSuspended(frame.reqId, fromPeer);
			return;
		}
		// Inbound frames act on the mirrored session (join snapshots, prompts,
		// aborts, agent control); none may reach a session this room never
		// shared, or one whose room is already ending.
		if (!this.#guestTrafficAllowed()) return;
		switch (frame.t) {
			case "hello":
				if (this.#unnotified.get(fromPeer)?.t === "bye") {
					if (!this.#queuedTerminalNotices.has(fromPeer)) this.#sendOrRetryNotice(fromPeer, this.#unnotified.get(fromPeer)!);
					break;
				}
				this.#unnotified.delete(fromPeer);
				this.#handleHello(
					frame.name,
					frame.proto,
					frame.writeToken,
					frame.snapshot,
					frame.compactionFragments === true,
					frame.historyCompactionFragments === true,
					frame.capabilities,
					fromPeer,
				);
				break;
			case "prompt":
				if (this.#rejectWhileStarting("prompting", fromPeer)) break;
				this.#handlePrompt(frame.text, frame.images, frame.followUp === true, fromPeer);
				break;
			case "abort":
				if (this.#rejectWhileStarting("interrupting", fromPeer)) break;
				this.#handleAbort(fromPeer);
				break;
			case "resume":
				if (this.#rejectWhileStarting("resuming", fromPeer)) break;
				this.#handleResume(fromPeer);
				break;
			case "deliver-queue":
				if (this.#rejectWhileStarting("interrupting", fromPeer)) break;
				this.#handleDeliverQueue(fromPeer);
				break;
			case "agent-cmd":
				if (this.#rejectWhileStarting("agent control", fromPeer)) break;
				this.#handleAgentCmd(frame.cmd, frame.agentId, frame.text, fromPeer);
				break;
			case "side-request":
				this.#handleSideRequest(frame.reqId, frame.text, frame.images, fromPeer);
				break;
			case "fetch-transcript":
				void this.#handleFetchTranscript(frame.reqId, frame.agentId, frame.fromByte, fromPeer);
				break;
			case "fetch-history":
				this.#handleFetchHistory(frame.reqId, frame.before, frame.maxBytes, fromPeer);
				break;
			case "fetch-value":
				this.#handleFetchValue(frame.reqId, frame.entryId, frame.path, frame.hash, frame.offset, fromPeer);
				break;
			case "command":
				this.#handleCommand(frame.reqId, frame.text, fromPeer);
				break;
			case "rewind":
				void this.#handleRewind(frame.reqId, frame.entryId, fromPeer);
				break;
			case "fork":
				void this.#handleFork(frame.reqId, frame.entryId, frame.name, fromPeer);
				break;
			default:
				logger.debug("collab host ignoring unexpected frame", { type: frame.t, fromPeer });
		}
	}

	/** Timing-safe write-token check; peers without a valid token are read-only. */
	#verifyWriteToken(token: string | undefined): boolean {
		const expected = this.#writeToken;
		if (!expected || !token) return false;
		const bytes = Buffer.from(token, "base64url");
		return bytes.byteLength === expected.byteLength && timingSafeEqual(bytes, expected);
	}

	/** Reject a mutating frame from a read-only peer with a targeted error. */
	#rejectReadOnly(action: string, fromPeer: number): void {
		this.#send({ t: "error", message: `${action} is disabled on a read-only link` }, fromPeer);
	}

	/**
	 * Guests must not drive the session while it is still starting up (an
	 * auto-started room is live before the session's startup hooks finish).
	 * Returns the refusal for `action`, or `undefined` once guest actions are allowed.
	 */
	#unavailableWhileStarting(action: string): string | undefined {
		if (this.#guestActionsReady()) return undefined;
		const ready = this.#ctx.session.isSessionTransitioning
			? "the session transition completes"
			: "the host finishes starting up";
		return `${action} is unavailable until ${ready}`;
	}

	/** Refuse `action` with a targeted error instead of running an agent turn beside startup. */
	#rejectWhileStarting(action: string, fromPeer: number): boolean {
		const message = this.#unavailableWhileStarting(action);
		if (message === undefined) return false;
		this.#send({ t: "error", message }, fromPeer);
		return true;
	}

	#handleHello(
		name: string,
		proto: number,
		writeToken: string | undefined,
		snapshotRequest: unknown,
		compactionFragments: boolean,
		historyCompactionFragments: boolean,
		capabilities: string[] | undefined,
		fromPeer: number,
	): void {
		if (this.#ctx.session.isSessionTransitioning) {
			this.#send({ t: "error", message: "Session transition in progress; join again when it completes" }, fromPeer);
			return;
		}
		if (proto !== COLLAB_PROTO) {
			this.#send(
				{ t: "error", message: `protocol mismatch: host speaks v${COLLAB_PROTO}, guest sent v${proto}` },
				fromPeer,
			);
			return;
		}
		const resync = this.#peers.has(fromPeer);
		const cleanName = name.trim().slice(0, 64) || `guest-${fromPeer}`;
		const canWrite = this.#verifyWriteToken(writeToken);
		const firstPeer = this.#peers.size === 0;
		const reject = (message: string) => {
			socket?.dropPeer(fromPeer);
			this.#peers.delete(fromPeer);
			this.#dropAskRecipient(fromPeer);
			this.#commandRuns.delete(fromPeer);
			this.#sendOrRetryNotice(fromPeer, resync ? { t: "bye", reason: message } : { t: "error", message });
			this.#updateStatusSegment();
			this.#scheduleStateBroadcast();
		};
		const tailRequest = parseTailRequest(snapshotRequest);
		let tail: TailSnapshot | null;
		const peerCapabilities = Array.isArray(capabilities)
			? capabilities.filter(value => typeof value === "string")
			: [];
		const socket = this.#socket;
		if (!socket) return;
		if (resync) socket.dropPeer(fromPeer);
		// Serialize before queuing so later host changes cannot alter the snapshot.
		// Live traffic may interleave with chunks after the welcome and its asks.
		let snapshot: { header: SessionHeader; entries: readonly StoredSessionEntry[] };
		let shared: SharedSnapshot;
		const key = tailRequest ? `tail:${tailRequest.maxBytes ?? "all"}` : "full";
		const budget = {
			remaining: Math.max(
				0,
				Math.min(
					(MAX_RETAINED_BATCH_BYTES - this.#retainedBatchBytes) / 2,
					MAX_RETAINED_BATCH_WIRE_BYTES - this.#retainedBatchWireBytes,
				),
			),
		};
		try {
			tail = tailRequest ? this.#selectTail(tailRequest.maxBytes) : null;
			snapshot = tail ?? (this.#resyncQueued
				? (this.#resyncSnapshot ??= this.#ctx.sessionManager.snapshotForReplication())
				: this.#ctx.sessionManager.snapshotForReplication());
			const cached = this.#resyncQueued ? this.#resyncSerialized.get(key) : undefined;
			if (cached) {
				shared = cached;
			} else {
				const entries = snapshot.entries.filter(isWireSessionEntry).map(entry => this.#replicateEntry(entry, budget));
				const serialized = this.#serializeSnapshotEntries(entries);
				shared = {
					entries: serialized,
					retainedBytes: serialized.json.reduce((total, json) => total + json.length * 2, 0),
					wireBytes: serialized.bytes.reduce((total, bytes) => total + bytes, 0),
					refs: 0,
				};
			}
		} catch (error) {
			reject(error instanceof SnapcompactTransferLimitError
				? (budget.remaining < MAX_COMPACTION_FRAGMENT_BYTES ? BATCH_LIMIT_ERROR : COMPACTION_LIMIT_ERROR)
				: "Could not resolve or serialize Snapcompact archive; join failed");
			return;
		}
		const snapshotEntries = shared.entries;
		if (
			snapshotEntries.fragments.some(
				(id, i) => id !== undefined && (snapshotEntries.bytes[i] ?? 0) > MAX_COMPACTION_FRAGMENT_BYTES,
			)
		) {
			reject(COMPACTION_LIMIT_ERROR);
			return;
		}
		if (!compactionFragments && snapshotEntries.fragments.some(id => id !== undefined)) {
			reject(COMPACTION_FRAGMENT_ERROR);
			return;
		}
		this.#commandRuns.delete(fromPeer);
		this.#peers.set(fromPeer, {
			name: cleanName,
			canWrite,
			sideRequestInFlight: null,
			capabilities: peerCapabilities,
			compactionFragments,
			historyCompactionFragments,
			fetches: 0,
			paging: false,
			tailRequest,
			tail: tail !== null,
			values: new Map(),
		});
		const leafId = this.#nearestReplicatedAncestor(this.#ctx.sessionManager.getLeafId());
		const state = this.#buildState();
		const welcome = encodeFrame({
			t: "welcome",
			proto: COLLAB_PROTO,
			header: snapshot.header,
			state,
			agents: this.#snapshotAgents(),
			entryCount: snapshotEntries.json.length,
			readOnly: canWrite ? undefined : true,
			history: tail?.history,
			leafId,
			rewind: canWrite ? true : undefined,
			snapcompactFrom: canWrite ? true : undefined,
			sideRequests: canWrite ? true : undefined,
		});
		// Welcome, replayed asks and chunks are one queue entry: up to
		// MAX_PENDING_UI_REQUESTS asks would exceed the peer's share on their own.
		const replayed: PendingCollabUiRequest[] = [];
		if (canWrite) {
			for (const pending of this.#pendingUi.values()) {
				if (pending.responsePending) continue;
				if (pending.audience && peerCapabilities.includes("form-v2") !== (pending.audience === "form")) continue;
				if (pending.request.kind === "form") {
					if (!peerCapabilities.includes("form-v2")) continue;
					if (!pending.formDeliveryChecked) {
						if (pending.canDeliverForm && !pending.canDeliverForm()) {
							pending.settle({ kind: "unavailable" });
							continue;
						}
					}
				}
				replayed.push(pending);
			}
		}
		const asks = replayed.map(pending => encodeFrame({ t: "ui-request", request: pending.request }));
		let batchRetainedBytes = welcome.length * 2;
		let batchWireBytes = Buffer.byteLength(welcome);
		for (const ask of asks) {
			batchRetainedBytes += ask.length * 2;
			batchWireBytes += Buffer.byteLength(ask);
		}
		if (
			!this.#queueBatch(
				this.#welcomeBatch(welcome, snapshotEntries, asks),
				fromPeer,
				batchRetainedBytes,
				batchWireBytes,
				true,
				1 + asks.length,
				shared,
			)
		) {
			reject(BATCH_LIMIT_ERROR);
			return;
		}
		if (this.#resyncQueued && shared.refs > 0) this.#resyncSerialized.set(key, shared);
		// State broadcasts pause while no guest is joined, so the dedupe baseline
		// may predate this welcome; with no other peer to keep current, the welcome
		// becomes the baseline.
		if (firstPeer) {
			this.#lastStateJson = JSON.stringify(state);
			this.#guestLeafId = leafId;
		}

		if (canWrite) {
			void this.#advertiseCommands(fromPeer);
			for (const pending of replayed) {
				pending.recipients.add(fromPeer);
				pending.holders.add(fromPeer);
				if (pending.request.kind === "form") pending.formDeliveryChecked = true;
			}
			for (const pending of this.#pendingUi.values()) {
				if (!pending.audience || peerCapabilities.includes("form-v2") === (pending.audience === "form")) continue;
				pending.holders.delete(fromPeer);
				if (
					!pending.recipients.delete(fromPeer) ||
					pending.recipients.size ||
					pending.responsePending ||
					pending.retriesPending
				)
					continue;
				if (this.#hasEligiblePeers(pending.audience)) pending.settle({ kind: "unavailable" });
			}
			if (!peerCapabilities.includes("form-v2")) {
				this.#dropAskRecipient(fromPeer, true);
				if (!this.#hasFormPeers()) {
					for (const pending of this.#pendingUi.values()) {
						if (
							pending.request.kind === "form" &&
							!pending.audience &&
							!pending.retriesPending &&
							pending.recipients.size === 0 &&
							!pending.responsePending
						)
							pending.settle({ kind: "legacy" });
					}
				}
			}
		} else {
			// A hello without the write token demotes the peer; it can no longer answer.
			this.#dropAskRecipient(fromPeer);
		}
		if (!resync) {
			this.#ctx.session.emitNotice(
				"info",
				`${cleanName} joined the collab session${canWrite ? "" : " (read-only)"}`,
				"collab",
			);
		}
		this.#updateStatusSegment();
		this.#scheduleStateBroadcast();
	}

	async #resyncPeers(): Promise<void> {
		if (this.#resyncQueued) return;
		this.#resyncQueued = true;
		try {
			await Promise.resolve();
			while (!this.ending && this.#ctx.session.isSessionTransitioning) {
				await this.#ctx.session.waitForSessionTransition();
			}
			if (!this.#socket?.isOpen || !this.#guestTrafficAllowed()) return;
			const peers = Array.from(this.#peers);
			for (const [id, peer] of peers) {
				this.#handleHello(
					peer.name,
					COLLAB_PROTO,
					peer.canWrite && this.#writeToken ? Buffer.from(this.#writeToken).toString("base64url") : undefined,
					peer.tailRequest ? { mode: "tail", ...peer.tailRequest } : undefined,
					peer.compactionFragments,
					peer.historyCompactionFragments,
					peer.capabilities,
					id,
				);
				if (this.#peers.get(id) === peer) this.#handlePeerOverload(id);
			}
			if (this.#peers.size > 0) {
				this.#guestLeafId = this.#nearestReplicatedAncestor(this.#ctx.sessionManager.getLeafId());
			}
		} finally {
			this.#resyncSnapshot = undefined;
			this.#resyncSerialized.clear();
			this.#resyncQueued = false;
		}
	}



	/**
	 * Serialize the snapshot once. Oversized Snapcompact entries stay intact for
	 * fragmentation; other oversized entries use the replication shrinker.
	 * Large snapshots strip images from message entries before shrinking.
	 */
	#serializeSnapshotEntries(entries: ReplicatedEntry[]): {
		json: string[];
		bytes: number[];
		fragments: (string | undefined)[];
	} {
		const raw: (string | null)[] = [];
		const bytes: number[] = [];
		let total = 0;
		let unserializable = false;
		for (const entry of entries) {
			let json: string | null = null;
			let entryBytes = 0;
			try {
				// `byteLength` throws on the `undefined` a top-level `toJSON` may yield.
				const text = JSON.stringify(entry);
				entryBytes = Buffer.byteLength(text, "utf8");
				json = text;
			} catch {
				unserializable = true;
			}
			raw.push(json);
			bytes.push(entryBytes);
			total += entryBytes;
		}
		const stripImages = unserializable || total > WELCOME_IMAGE_STRIP_THRESHOLD;
		let stripped = 0;
		const json: string[] = [];
		const fragments: (string | undefined)[] = [];
		for (const [i, entry] of entries.entries()) {
			let text = raw[i] ?? null;
			let source = entry;
			// `"image` covers every image carrier the stripper handles: `image`
			// content blocks, `images` arrays, and file-mention `image` fields.
			if (stripImages && entry.type === "message" && (text === null || text.includes('"image'))) {
				// The JSON round-trip is exactly what a guest would receive; an entry
				// that does not serialize goes through the depth-bounded walk instead.
				const copy: ReplicatedEntry = text === null ? copyForReplication(entry) : JSON.parse(text);
				const removed = placeholdImagesForReplication(copy);
				if (removed > 0) {
					stripped += removed;
					source = copy;
					text = null;
				}
			}
			const snapcompact = entry.type === "compaction" && entry.preserveData?.[SNAPCOMPACT_PRESERVE_KEY] != null;
			if (snapcompact && text === null) throw new Error("Could not serialize Snapcompact archive");
			const fragment = snapcompact && text !== null && (bytes[i] ?? 0) > MAX_REPLICATED_PAYLOAD_BYTES;
			if (!fragment && (text === null || (bytes[i] ?? 0) > MAX_REPLICATED_PAYLOAD_BYTES)) {
				// Never throws, and always returns a bounded payload: a throw here
				// would end the train without its `final: true` terminator, and the
				// guest would time out its join while the host lists it as joined.
				text = serializeReplicatedEntry(source).json;
				bytes[i] = Buffer.byteLength(text, "utf8");
			}
			if (text === null) throw new Error("Could not serialize snapshot entry");
			json.push(text);
			fragments.push(fragment ? entry.id : undefined);
		}
		if (stripImages) logger.info("collab welcome exceeded size threshold; stripped images", { stripped });
		return { json, bytes, fragments };
	}

	/** The welcome and replayed asks precede the lazily drained snapshot chunks. */
	*#welcomeBatch(
		welcome: EncodedFrame,
		entries: { json: string[]; bytes: number[]; fragments: (string | undefined)[] },
		asks: readonly EncodedFrame[],
	): Generator<EncodedFrame | CollabFrame> {
		yield welcome;
		yield* asks;
		yield* this.#snapshotChunks(entries.json, entries.bytes, entries.fragments);
	}

	/**
	 * Slice pre-serialized entries into byte-bounded `snapshot-chunk` frames.
	 * Every batch carries at least one entry, and the last batch is tagged
	 * `final: true` so the guest can finalize the replica. An empty snapshot
	 * still emits one `final` chunk so the guest never blocks on a missing
	 * terminator. Shared serialized entries remain available to every peer.
	 */
	*#snapshotChunks(
		entries: string[],
		bytes: number[],
		fragments: (string | undefined)[],
	): Generator<EncodedFrame | CollabFrame> {
		if (entries.length === 0) {
			yield encodeSnapshotChunk([], true);
			return;
		}
		let i = 0;
		while (i < entries.length) {
			const fragmentId = fragments[i];
			if (fragmentId !== undefined) {
				yield* compactionFragments(entries[i]!, fragmentId, "snapshot", bytes[i]!);
				i++;
				if (i === entries.length) yield encodeSnapshotChunk([], true);
				continue;
			}
			const start = i;
			let batchBytes = 0;
			while (i < entries.length) {
				if (fragments[i] !== undefined) break;
				const entryBytes = bytes[i] ?? 0;
				if (i > start && batchBytes + entryBytes > SNAPSHOT_CHUNK_BYTES) break;
				batchBytes += entryBytes;
				i++;
			}
			const batch = entries.slice(start, i);
			yield encodeSnapshotChunk(batch, i >= entries.length);
		}
	}
	/**
	 * The recent end of the active branch within the guest's budget. A `null`
	 * result falls back to the full snapshot.
	 */
	#selectTail(
		maxBytes: number | undefined,
	): TailSnapshot | null {
		const header = this.#ctx.sessionManager.getHeader();
		if (!header) return null;
		const path = this.#ctx.sessionManager.getBranch().filter(isWireSessionEntry);
		const start = selectTurnWindow(path, path.length, maxBytes, entry => this.#historyEntrySize(entry));
		return {
			header: copyForReplication(header),
			entries: path.slice(start),
			history: { v: 1, startId: path[start]?.id ?? null, hasEarlier: start > 0 },
		};
	}

	#historyEntrySize(entry: ReplicatedEntry): number {
		if (entry.type === "compaction" && entry.preserveData?.[SNAPCOMPACT_PRESERVE_KEY] != null) {
			const active = new Set<object>();
			const stringBytes = (text: string): number => {
				let bytes = 2;
				for (let i = 0; i < text.length; i++) {
					const c = text.charCodeAt(i);
					if (c < 32) bytes += c === 8 || c === 9 || c === 10 || c === 12 || c === 13 ? 2 : 6;
					else if (c === 34 || c === 92) bytes += 2;
					else if (c < 128) bytes++;
					else if (c < 2048) bytes += 2;
					else if (c >= 0xd800 && c <= 0xdbff && i + 1 < text.length &&
						text.charCodeAt(i + 1) >= 0xdc00 && text.charCodeAt(i + 1) <= 0xdfff) {
						bytes += 4;
						i++;
					} else if (c >= 0xd800 && c <= 0xdfff) bytes += 6;
					else bytes += 3;
				}
				return bytes;
			};
			const size = (value: unknown, frame = false): number => {
				if (typeof value === "string") return stringBytes(value);
				if (value === null) return 4;
				if (typeof value !== "object") {
					const json = JSON.stringify(value);
					return json === undefined ? 4 : Buffer.byteLength(json);
				}
				if (active.has(value)) return Infinity;
				active.add(value);
				let bytes = 2;
				if (Array.isArray(value)) {
					for (let i = 0; i < value.length; i++) bytes += (i ? 1 : 0) + size(value[i], frame);
				} else {
					let first = true;
					for (const [key, child] of Object.entries(value)) {
						if (child === undefined || typeof child === "function" || typeof child === "symbol") continue;
						bytes += (first ? 0 : 1) + stringBytes(key) + 1;
						first = false;
						if (frame && key === "data" && typeof child === "string" && isBlobRef(child)) {
							const lazy = this.#ctx.sessionManager.resolveFrameData(child);
							bytes += lazy ? lazy.bytes + 2 : Infinity;
						} else bytes += size(child, key === "frames");
					}
				}
				active.delete(value);
				return bytes;
			};
			try {
				return size(entry);
			} catch {
				return Infinity;
			}
		}
		return Buffer.byteLength(serializeReplicatedEntry(entry).json, "utf8");
	}


	#handleFetchHistory(reqId: number, before: string, maxBytes: number | undefined, fromPeer: number): void {
		if (typeof reqId !== "number") {
			logger.debug("collab host ignoring fetch-history without a reqId", { fromPeer });
			return;
		}
		const fail = (error: string) => this.#send({ t: "history", reqId, entries: [], final: true, error }, fromPeer);
		const peer = this.#peers.get(fromPeer);
		const budget = parseBudget(maxBytes);
		const socket = this.#socket;
		if (!peer || !socket) return fail("join before fetching history");
		if (!peer.tail) return fail("history is only available after a tail join");
		if (typeof before !== "string" || budget === null) return fail("malformed fetch-history");
		if (peer.paging) return fail("busy");
		const path = this.#ctx.sessionManager.getBranch().filter(isWireSessionEntry);
		const end = path.findIndex(entry => entry.id === before);
		if (end < 0) return fail("stale");
		let start: number;
		let entries: { json: string[]; bytes: number[]; fragments: (string | undefined)[] };
		try {
			start = selectTurnWindow(path, end, budget, entry => this.#historyEntrySize(entry));
			const transferBudget = {
				remaining: Math.max(0, Math.min(
					(MAX_RETAINED_BATCH_BYTES - this.#retainedBatchBytes) / 2,
					MAX_RETAINED_BATCH_WIRE_BYTES - this.#retainedBatchWireBytes,
				)),
			};
			entries = this.#serializeSnapshotEntries(path.slice(start, end).map(entry => this.#replicateEntry(entry, transferBudget)));
		} catch {
			return fail("Could not resolve or serialize Snapcompact archive");
		}
		if (entries.fragments.some((id, i) => id !== undefined && (entries.bytes[i] ?? 0) > MAX_COMPACTION_FRAGMENT_BYTES)) {
			return fail(COMPACTION_LIMIT_ERROR);
		}
		if (!peer.historyCompactionFragments && entries.fragments.some(id => id !== undefined)) {
			return fail(COMPACTION_FRAGMENT_ERROR);
		}
		const startId = start < end ? (path[start]?.id ?? null) : null;
		const hasEarlier = start > 0;
		peer.paging = true;
		const retainedBytes = entries.json.reduce((total, json) => total + json.length * 2, 0);
		const wireBytes = entries.bytes.reduce((total, bytes) => total + bytes, 0);
		if (!this.#queueBatch(this.#historyFrames(reqId, entries, startId, hasEarlier, peer), fromPeer, retainedBytes, wireBytes)) {
			peer.paging = false;
			fail("busy");
		}
	}

	*#historyFrames(
		reqId: number,
		entries: { json: string[]; bytes: number[]; fragments: (string | undefined)[] },
		startId: string | null,
		hasEarlier: boolean,
		peer: { paging: boolean },
	): Generator<EncodedFrame | CollabFrame> {
		try {
			let i = 0;
			while (i < entries.json.length) {
				const fragmentId = entries.fragments[i];
				if (fragmentId !== undefined) {
					yield* compactionFragments(entries.json[i]!, fragmentId, "history", entries.bytes[i]!, reqId);
					entries.json[i++] = "";
					continue;
				}
				const start = i;
				let bytes = 0;
				while (i < entries.json.length && entries.fragments[i] === undefined) {
					const size = entries.bytes[i] ?? 0;
					if (i > start && bytes + size > SNAPSHOT_CHUNK_BYTES) break;
					bytes += size;
					i++;
				}
				const batch = entries.json.slice(start, i);
				entries.json.fill("", start, i);
				yield encodeHistoryChunk(reqId, batch, false, startId, hasEarlier);
			}
			yield encodeHistoryChunk(reqId, [], true, startId, hasEarlier);
		} finally {
			// Also runs when the socket discards the batch mid-train. A batch
			// discarded before it started never gets here, but that only happens
			// when the peer's record is replaced (re-hello) or dropped (left).
			peer.paging = false;
		}
	}

	/**
	 * A slice of the original value behind a `collabElided` placeholder. The
	 * guest echoes the hash it was given; a value that has changed since
	 * (pruning, compaction rewrites, a discarded entry) answers `stale`.
	 * Only entry types the snapshot itself sends are served, so a view-link
	 * guest can't read anything a full join wouldn't have shown it.
	 *
	 * A transfer's first slice checks the live value; later slices are cut
	 * from the JSON that check hashed, so a value changing mid-transfer still
	 * reassembles to exactly what the guest's hash names.
	 */
	#handleFetchValue(
		reqId: number,
		entryId: string,
		path: (string | number)[],
		hash: string,
		offset: number,
		fromPeer: number,
	): void {
		if (typeof reqId !== "number") {
			logger.debug("collab host ignoring fetch-value without a reqId", { fromPeer });
			return;
		}
		const fail = (error: string) =>
			this.#send({ t: "value", reqId, offset: 0, data: "", total: 0, final: true, error }, fromPeer);
		const peer = this.#peers.get(fromPeer);
		const socket = this.#socket;
		if (!peer || !socket) return fail("join before fetching values");
		if (
			typeof entryId !== "string" ||
			!Array.isArray(path) ||
			!path.every(key => typeof key === "string" || (Number.isInteger(key) && key >= 0)) ||
			typeof hash !== "string" ||
			!Number.isInteger(offset) ||
			offset < 0
		) {
			return fail("malformed fetch-value");
		}
		if (peer.fetches >= MAX_PENDING_FETCHES_PER_PEER) return fail("busy");
		const key = `${entryId}\0${JSON.stringify(path)}`;
		let transfer = offset > 0 ? peer.values.get(key) : undefined;
		if (transfer?.hash !== hash) {
			const json = this.#servableValueJson(entryId, path);
			if (json === undefined || collabValueHash(json) !== hash) {
				peer.values.delete(key);
				return fail("stale");
			}
			transfer = { hash, json };
		}
		const { json } = transfer;
		if (offset > json.length) return fail("malformed fetch-value");
		const end = valueSliceEnd(json, offset, MAX_REPLICATED_PAYLOAD_BYTES - VALUE_FRAME_ENVELOPE_BYTES);
		const final = end >= json.length;
		// Re-inserted last so the map stays oldest-first; a finished transfer is released.
		peer.values.delete(key);
		if (!final) {
			peer.values.set(key, transfer);
			for (const oldest of peer.values.keys()) {
				if (peer.values.size <= MAX_VALUE_TRANSFERS_PER_PEER) break;
				peer.values.delete(oldest);
			}
		}
		const frame: CollabFrame = {
			t: "value",
			reqId,
			offset,
			data: json.slice(offset, end),
			total: json.length,
			final,
		};
		peer.fetches++;
		const retainedBytes = replicationByteLength(frame) ?? Number.POSITIVE_INFINITY;
		if (!socket.sendBatch(this.#oneFrame(frame, peer), fromPeer, retainedBytes, false)) {
			peer.fetches--;
			fail("busy");
		}
	}

	/**
	 * JSON of the value at `path` in entry `entryId`, or `undefined` when the
	 * entry is gone, is a type guests never receive, or has nothing at `path`.
	 */
	#servableValueJson(entryId: string, path: (string | number)[]): string | undefined {
		const entry = this.#ctx.sessionManager.getEntry(entryId);
		if (!entry || !isWireSessionEntry(entry)) return undefined;
		let value: unknown = entry;
		for (const key of path) {
			if (typeof value !== "object" || value === null || !Object.hasOwn(value, key)) return undefined;
			value = (value as Record<string | number, unknown>)[key];
		}
		try {
			return JSON.stringify(value);
		} catch {
			return undefined;
		}
	}

	/** A lazily serialized single frame that holds one of the peer's fetch slots until it is sent. */
	*#oneFrame(frame: CollabFrame, peer: { fetches: number }): Generator<CollabFrame> {
		try {
			yield frame;
		} finally {
			peer.fetches--;
		}
	}

	#handleUiResponse(reqId: number, value: CollabUiResponseValue, fromPeer: number): void {
		const suspended = !this.#guestTrafficAllowed();
		if (suspended && (this.ending || !this.#ctx.session.isSessionTransitioning)) return;
		const peer = this.#peers.get(fromPeer);
		if (!peer?.canWrite) {
			this.#rejectReadOnly("responding to ask", fromPeer);
			return;
		}
		const pending = this.#pendingUi.get(reqId);
		if (pending) {
			if (!pending.recipients.has(fromPeer)) return;
			const invalid =
				pending.request.kind === "form" && value !== undefined && pending.validate && !pending.validate(value);
			if (pending.responsePending) {
				// This response did not win; re-pose the request if the winning peer leaves.
				pending.recipients.delete(fromPeer);
				return;
			}
			if (invalid) {
				pending.recipients.delete(fromPeer);
				if (suspended) {
					void this.#settleUiAfterTransition(pending, value, fromPeer, true);
				} else if (this.#socket?.send({ t: "ui-request", request: pending.request }, fromPeer)) {
					pending.recipients.add(fromPeer);
				} else {
					this.#dismissUiHolder(pending, fromPeer);
					if (pending.recipients.size === 0) pending.settle({ kind: "unavailable" });
				}
				return;
			}
			if (suspended) {
				void this.#settleUiAfterTransition(pending, value, fromPeer);
				return;
			}
			pending.settle({ kind: "answered", value });
			return;
		}
		// The request already settled (or never existed for this peer). A writer that
		// reconnected after the broadcast `ui-request-end` resends its answer and would
		// otherwise wait forever, so acknowledge it directly.
		this.#send({ t: "ui-request-end", reqId }, fromPeer);
	}

	#dismissUiHolder(pending: PendingCollabUiRequest, peer: number): void {
		if (!pending.holders.has(peer)) return;
		const frame: CollabFrame = { t: "ui-request-end", reqId: pending.request.reqId };
		if (this.#socket?.send(frame, peer)) pending.holders.delete(peer);
		else if (this.#socket?.isAdmitting(peer)) {
			this.#broadcast(frame);
			pending.recipients.clear();
			pending.holders.clear();
		} else pending.holders.delete(peer);
	}

	async #settleUiAfterTransition(
		pending: PendingCollabUiRequest,
		value: CollabUiResponseValue,
		fromPeer: number,
		retry = false,
	): Promise<void> {
		// Only a valid answer reserves the outcome while the transition completes.
		if (retry) pending.retriesPending = (pending.retriesPending ?? 0) + 1;
		else pending.responsePending = true;
		const { reqId } = pending.request;
		const peer = this.#peers.get(fromPeer);
		try {
			do {
				await Promise.race([this.#ctx.session.waitForSessionTransition(), pending.promise]);
			} while (
				this.#pendingUi.get(reqId) === pending &&
				!this.ending &&
				!this.#sessionStillCurrent() &&
				this.#ctx.session.isSessionTransitioning
			);
			if (this.#pendingUi.get(reqId) !== pending || !this.#guestTrafficAllowed()) return;
			if (retry && pending.responsePending) return;
			if (!retry && peer?.canWrite && this.#peers.get(fromPeer) === peer) {
				pending.settle({ kind: "answered", value });
				return;
			}
			// Re-pose only to writers not already holding it, and record who took it.
			const hadWritable = this.#hasEligiblePeers(
				pending.audience ?? (pending.request.kind === "form" ? "form" : undefined),
			);
			const holders = new Set(pending.recipients);
			const admitted = this.#sendWritablePeers(
				{ t: "ui-request", request: pending.request },
				holders,
				pending.audience,
			);
			for (const peerId of admitted) {
				pending.recipients.add(peerId);
				pending.holders.add(peerId);
			}
			if (retry && !pending.recipients.has(fromPeer)) this.#dismissUiHolder(pending, fromPeer);
			if (hadWritable && pending.recipients.size === 0) pending.settle({ kind: "unavailable" });
		} catch (error) {
			logger.warn("Collab UI response could not await session transition", { error: String(error) });
			pending.settle({ kind: "unavailable" });
		} finally {
			if (retry) pending.retriesPending = (pending.retriesPending ?? 1) - 1;
			else pending.responsePending = false;
			if (
				this.#pendingUi.get(reqId) === pending &&
				pending.request.kind === "form" &&
				!pending.audience &&
				pending.recipients.size === 0 &&
				!pending.responsePending &&
				!pending.retriesPending &&
				this.#guestTrafficAllowed() &&
				!this.#hasFormPeers() &&
				this.#hasWritablePeers()
			)
				pending.settle({ kind: "legacy" });
		}
	}

	#handlePrompt(text: string, images: ImageContent[] | undefined, followUp: boolean, fromPeer: number): void {
		const peer = this.#peers.get(fromPeer);
		if (!peer?.canWrite) {
			this.#rejectReadOnly("prompting", fromPeer);
			return;
		}
		const name = peer.name;
		const content: string | (TextContent | ImageContent)[] =
			images && images.length > 0 ? [{ type: "text", text }, ...images] : text;
		const details: CollabPromptDetails = { from: name };
		if (this.#ctx.session.isStreaming) {
			this.#ctx.updatePendingMessagesDisplay();
			this.#scheduleStateBroadcast();
		}
		this.#ctx.session
			.promptCustomMessage(
				{
					customType: COLLAB_PROMPT_MESSAGE_TYPE,
					content,
					display: true,
					details,
					attribution: "user",
				},
				{ streamingBehavior: followUp ? "followUp" : "steer", queueChipText: text },
			)
			.then(dispatched => {
				if (dispatched === false) return this.#notifyPromptDropped(fromPeer);
			})
			.catch(err => {
				logger.warn("collab guest prompt failed", { error: String(err) });
				this.#send({ t: "error", message: `prompt failed: ${String(err)}` }, fromPeer);
			});
	}

	async #notifyPromptDropped(fromPeer: number): Promise<void> {
		while (!this.ending && this.#ctx.session.isSessionTransitioning) {
			await this.#ctx.session.waitForSessionTransition();
		}
		if (this.ending) return;
		if (!this.#sessionStillCurrent()) {
			await this.stop(
				"session changed before a guest prompt was submitted. Rejoin and resend any prompt not shown in the conversation",
			);
			return;
		}
		this.#send(
			{ t: "error", message: "Prompt was not submitted. Please resend it when the host is ready." },
			fromPeer,
		);
	}

	/** Answers a side request that arrives while another session is provisionally active. */
	#rejectSideRequestWhileSuspended(reqId: unknown, fromPeer: number): void {
		if (typeof reqId !== "number" || !Number.isSafeInteger(reqId) || reqId <= 0) return;
		const peer = this.#peers.get(fromPeer);
		// A request still starting settles itself; a second answer would break one result per reqId.
		if (!peer || peer.sideRequestInFlight === reqId) return;
		this.#send(
			{
				t: "side-request-result",
				reqId,
				ok: false,
				message: "side requests are unavailable until the session transition completes",
			},
			fromPeer,
		);
	}

	/**
	 * Starts an independent subagent for a full-control peer. Every valid `reqId` is answered with exactly one
	 * targeted `side-request-result`; the parent prompt queue and transcript are never touched.
	 */
	#handleSideRequest(reqId: number, text: unknown, images: unknown, fromPeer: number): void {
		if (!Number.isSafeInteger(reqId) || reqId <= 0) {
			this.#send({ t: "error", message: "side request needs a positive integer reqId" }, fromPeer);
			return;
		}
		const peer = this.#peers.get(fromPeer);
		if (!peer) return;
		if (peer.sideRequestInFlight === reqId) {
			this.#send({ t: "error", message: `side request ${reqId} is already in progress` }, fromPeer);
			return;
		}
		const reject = (message: string): void => {
			this.#send({ t: "side-request-result", reqId, ok: false, message }, fromPeer);
		};
		if (!peer.canWrite) {
			reject("side requests are disabled on a read-only link");
			return;
		}
		if (!this.#guestActionsReady()) {
			const ready = this.#ctx.session.isSessionTransitioning
				? "the session transition completes"
				: "the host finishes starting up";
			reject(`side requests are unavailable until ${ready}`);
			return;
		}
		if (peer.sideRequestInFlight !== null) {
			reject("a side request is already starting");
			return;
		}
		if (typeof text !== "string" || text.trim().length === 0) {
			reject("side request text is empty");
			return;
		}
		if (text.length > MAX_SIDE_REQUEST_TEXT_CHARS) {
			reject(`side request text is longer than ${MAX_SIDE_REQUEST_TEXT_CHARS} characters`);
			return;
		}
		const validated = validateSideRequestImages(images);
		if ("problem" in validated) {
			reject(validated.problem);
			return;
		}
		peer.sideRequestInFlight = reqId;
		const settle = (result: CollabFrame): void => {
			peer.sideRequestInFlight = null;
			// A peer that left, re-joined or was replaced while the child started must not get a stale answer.
			if (this.#peers.get(fromPeer) !== peer || this.ending) return;
			this.#send(result, fromPeer);
		};
		startSideRequest(this.#ctx, {
			text: text.trim(),
			...(validated.images.length > 0 ? { images: validated.images } : {}),
		}).then(
			({ agentId }) => settle({ t: "side-request-result", reqId, ok: true, agentId }),
			err => {
				logger.warn("collab side request failed", { error: err instanceof Error ? err.message : String(err) });
				// Only the engine's own errors are written for guests; anything else may name host paths or internals.
				const message =
					err instanceof SideRequestError && err.message
						? err.message
						: "side request failed to start; see the host log";
				settle({ t: "side-request-result", reqId, ok: false, message });
			},
		);
	}

	#handleAbort(fromPeer: number): void {
		const peer = this.#peers.get(fromPeer);
		if (!peer?.canWrite) {
			this.#rejectReadOnly("interrupting", fromPeer);
			return;
		}
		const name = peer.name;
		void this.#ctx.session
			.abort({ reason: USER_INTERRUPT_LABEL })
			.then(() => {
				if (!this.#guestTrafficAllowed()) return;
				this.#ctx.session.emitNotice("info", `${name} interrupted`, "collab");
			})
			.catch(err => logger.warn("collab guest abort failed", { error: String(err) }));
	}


	/** A guest's `.`/`c`: continue the agent as the host's own continue shortcut would. */
	#handleResume(fromPeer: number): void {
		const peer = this.#peers.get(fromPeer);
		if (!peer?.canWrite) {
			this.#rejectReadOnly("resuming", fromPeer);
			return;
		}
		this.#ctx.session.resume().catch(err => {
			if (!this.#guestTrafficAllowed()) return;
			this.#send({ t: "error", message: err instanceof Error ? err.message : String(err) }, fromPeer);
		});
	}

	/** A guest's empty Enter: interrupt a run that has queued input and continue it with that input. */
	#handleDeliverQueue(fromPeer: number): void {
		const peer = this.#peers.get(fromPeer);
		if (!peer?.canWrite) {
			this.#rejectReadOnly("interrupting", fromPeer);
			return;
		}
		const session = this.#ctx.session;
		if (!session.isStreaming || !session.hasInterruptibleInput) return;
		const name = peer.name;
		void session
			.abort({ reason: USER_INTERRUPT_LABEL, deliverQueuedMessages: true, detachTools: true })
			.then(() => {
				if (!this.#guestTrafficAllowed()) return;
				this.#ctx.updatePendingMessagesDisplay();
				session.emitNotice("info", `${name} interrupted`, "collab");
			})
			.catch(err => logger.warn("collab guest interrupt failed", { error: String(err) }));
	}

	async #handleSnapcompactFrom(reqId: number, entryId: string, fromPeer: number): Promise<void> {
		const peer = this.#peers.get(fromPeer);
		const reply = (error?: string): void => {
			if (peer && this.#peers.get(fromPeer) === peer) {
				this.#send({ t: "snapcompact-from-result", reqId, error }, fromPeer);
			}
		};
		if (!peer?.canWrite) {
			reply("Snapcompact is disabled on a read-only link");
			return;
		}
		const session = this.#ctx.session;
		if (!this.#guestTrafficAllowed() || !this.#guestActionsReady()) {
			reply("Host is not ready");
			return;
		}
		if (
			this.#snapcompactInProgress ||
			this.#rewindRunning ||
			session.isStreaming ||
			session.isCompacting ||
			session.isAborting ||
			session.isSessionTransitioning ||
			session.isRetrying ||
			session.hasAdmittedSubmission ||
			session.wakeSources !== undefined
		) {
			reply("Session is busy");
			return;
		}
		const entry = typeof entryId === "string" ? this.#ctx.sessionManager.getEntry(entryId) : undefined;
		if (
			!entry ||
			!isTranscriptEntry(entry) ||
			!this.#ctx.sessionManager.getBranch().some(candidate => candidate.id === entryId)
		) {
			reply("Entry is not on the active branch");
			return;
		}
		this.#snapcompactInProgress = true;
		try {
			await session.snapcompactFrom(entryId);
			if (this.#guestTrafficAllowed()) {
				this.#ctx.lastAssistantUsage = undefined;
				this.#ctx.rebuildChatFromMessages();
				this.#ctx.statusLine.refresh();
				this.#ctx.shell.host?.replayHistory({ preserveDock: true });
				this.#scheduleStateBroadcast();
			}
			reply();
		} catch (error) {
			reply(error instanceof Error ? error.message : String(error));
		} finally {
			this.#snapcompactInProgress = false;
		}
	}

	#handleRewind(reqId: number, entryId: string, fromPeer: number): void {
		const peer = this.#peers.get(fromPeer);
		const reject = (error: string): void => {
			if (this.#peers.get(fromPeer) === peer) this.#send({ t: "rewind-result", reqId, error }, fromPeer);
		};
		if (!peer?.canWrite) return reject("rewind is disabled on a read-only link");
		const unavailable = this.#unavailableWhileStarting("rewinding");
		if (unavailable !== undefined) return reject(unavailable);
		if (this.#ctx.session.isStreaming) return reject("rewind is unavailable while a turn is running");
		if (this.#ctx.session.isSessionTransitioning) return reject("rewind is unavailable during a session transition");
		if (this.#ctx.focusedAgentId) return reject("rewind is unavailable while viewing a subagent");
		if (this.#rewindRunning) return reject("another rewind is still running");
		if (this.#snapcompactInProgress) return reject("Snapcompact is still running");
		const entry = this.#ctx.sessionManager.getEntry(entryId);
		if (
			!entry ||
			!isTranscriptEntry(entry) ||
			!this.#ctx.sessionManager.getBranch().some(candidate => candidate.id === entryId)
		)
			return reject("the selected entry is unknown or no longer on the active branch");
		const userTarget = isUserRequestEntry(entry);
		if (entryId === this.#ctx.sessionManager.getLeafId() && !userTarget) return reject("already at this point");

		this.#rewindRunning = true;
		void rewindToTranscriptEntry(this.#ctx, entryId)
			.then(result => {
				if (!this.#guestTrafficAllowed()) return;
				this.#ctx.session.emitNotice("info", `${peer.name} rewound the conversation`, "collab");
				if (this.#peers.get(fromPeer) !== peer) return;
				this.#send(
					{
						t: "rewind-result",
						reqId,
						draft: result.draft,
						images: result.images,
						// Only a rewind to a user prompt restores its text; any other target leaves the guest's composer alone.
						replaceDraft: userTarget && result.draft !== undefined,
					},
					fromPeer,
				);
			})
			.catch((error: unknown) => {
				reject(error instanceof Error ? error.message : String(error));
			})
			.finally(() => {
				this.#rewindRunning = false;
			});
	}

	#handleFork(reqId: number, entryId: string, name: string, fromPeer: number): void {
		const reject = (error: string): void => this.#send({ t: "fork-result", reqId, error }, fromPeer);
		const peer = this.#peers.get(fromPeer);
		if (!peer?.canWrite) return reject("forking is disabled on a read-only link");
		const unavailable = this.#unavailableWhileStarting("forking");
		if (unavailable !== undefined) return reject(unavailable);
		if (this.#ctx.session.isStreaming) return reject("forking is unavailable while a turn is running");
		if (this.#ctx.session.isSessionTransitioning) return reject("forking is unavailable during a session transition");
		if (this.#ctx.focusedAgentId) return reject("forking is unavailable while viewing a subagent");
		if (!/^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/.test(name))
			return reject("session name must be 1-64 letters, numbers, dots, underscores or hyphens");
		if (this.#forkingPeers.has(peer)) return reject("another fork is still running");
		const entry = this.#ctx.sessionManager.getEntry(entryId);
		if (
			!entry ||
			!isTranscriptEntry(entry) ||
			(entry.type !== "message" && !isUserRequestEntry(entry)) ||
			!this.#ctx.sessionManager.getBranch().some(candidate => candidate.id === entryId)
		)
			return reject("the selected message is unknown or no longer on the active branch");

		this.#forkingPeers.add(peer);
		void this.#ctx.sessionManager
			.createForkedBranchSessionFile(entryId, { copyArtifacts: true })
			.then(async sessionFile => {
				const child = Bun.spawn(["ompc", "--detach", "--new", name, "--resume", sessionFile], {
					cwd: this.#ctx.sessionManager.getCwd(),
					stdin: "ignore",
					stdout: "ignore",
					stderr: "pipe",
					detached: true,
				});
				child.unref();
				const [exitCode, stderr] = await Promise.all([child.exited, new Response(child.stderr).text()]);
				if (exitCode !== 0) throw new Error(stderr.trim() || `ompc exited with code ${exitCode}`);
				if (!this.#guestTrafficAllowed() || this.#peers.get(fromPeer) !== peer) return;
				this.#ctx.session.emitNotice("info", `${peer.name} forked a new session named ${name}`, "collab");
				this.#send({ t: "fork-result", reqId }, fromPeer);
			})
			.catch((error: unknown) => {
				if (this.#guestTrafficAllowed() && this.#peers.get(fromPeer) === peer)
					reject(error instanceof Error ? error.message : String(error));
			})
			.finally(() => {
				this.#forkingPeers.delete(peer);
			});
	}
	/** Send a command result or force a resync if the queue cannot accept it. */
	#sendCommandResult(frame: Extract<CollabFrame, { t: "command-result" }>, peerId: number): void {
		const socket = this.#socket;
		if (!socket || this.#sendSuppressed(frame) || socket.send(frame, peerId)) return;
		if (!socket.isAdmitting(peerId)) return;
		socket.dropPeer(peerId);
		this.#handlePeerOverload(peerId);
	}

	/**
	 * Run a guest slash command. Every request gets exactly one `command-result`:
	 * refusals (starting up, read-only, a command from this peer still running,
	 * unknown command) and failures carry `error`, success carries the output.
	 */
	#handleCommand(reqId: number, text: string, fromPeer: number): void {
		const reject = (error: string): void => this.#sendCommandResult({ t: "command-result", reqId, error }, fromPeer);
		const starting = this.#unavailableWhileStarting("running commands");
		if (starting !== undefined) return reject(starting);
		const peer = this.#peers.get(fromPeer);
		if (!peer?.canWrite) return reject("running commands is disabled on a read-only link");
		if (this.#commandRuns.has(fromPeer)) return reject("another command is still running");
		const run = {};
		this.#commandRuns.set(fromPeer, run);
		void this.#runGuestCommand(text, peer.name, () => this.#commandRuns.get(fromPeer) === run && this.#peers.get(fromPeer) === peer)
			.catch((err: unknown): CollabCommandOutcome => ({ error: err instanceof Error ? err.message : String(err) }))
			.then(outcome => {
				if (this.#commandRuns.get(fromPeer) !== run || this.#peers.get(fromPeer) !== peer) return;
				this.#commandRuns.delete(fromPeer);
				this.#sendCommandResult({ t: "command-result", reqId, ...outcome }, fromPeer);
			});
	}

	async #runGuestCommand(text: string, peerName: string, stillOwed: () => boolean): Promise<CollabCommandOutcome> {
		const commands = await this.#loadCommands();
		if (!commands) return { error: "commands are unavailable on the host" };
		const { resolveCollabCommand, runCollabCommand } = await loadHostCommands();
		// The peer may have left, or the room ended, while the list was built.
		if (!stillOwed() || !this.#guestTrafficAllowed()) return { error: "collab room unavailable" };
		const resolved = resolveCollabCommand(text, commands);
		if ("error" in resolved) return resolved;
		const { command } = resolved;
		this.#ctx.session.emitNotice("info", `${peerName} ran /${command.name}`, "collab");
		return runCollabCommand(this.#ctx, text, command, { onCommandsChanged: () => this.#commandsChanged() });
	}

	/** Guest-runnable commands, built on first use and cached until the set changes; `undefined` if the build failed. */
	#loadCommands(): Promise<CollabCommand[] | undefined> {
		if (this.#commands) return Promise.resolve(this.#commands);
		if (this.#commandsBuild) return this.#commandsBuild;
		const version = this.#commandsVersion;
		const build: Promise<CollabCommand[] | undefined> = loadHostCommands()
			.then(({ buildCollabCommands }) => buildCollabCommands(this.#ctx.session))
			.then(
				commands => {
					if (version === this.#commandsVersion) this.#commands = commands;
					return commands;
				},
				err => {
					logger.warn("collab host could not build the guest command list", { error: String(err) });
					return undefined;
				},
			)
			.finally(() => {
				if (this.#commandsBuild === build) this.#commandsBuild = undefined;
			});
		this.#commandsBuild = build;
		return build;
	}

	/** Send the current command list to a writable peer that just joined. */
	async #advertiseCommands(peerId: number): Promise<void> {
		let version: number;
		let commands: CollabCommand[] | undefined;
		// A list that went stale while it was built is rebuilt, never sent.
		do {
			version = this.#commandsVersion;
			commands = await this.#loadCommands();
		} while (version !== this.#commandsVersion && !this.ending);
		if (!commands || !this.#peers.get(peerId)?.canWrite) return;
		this.#send({ t: "commands", commands }, peerId);
	}

	/** The command set changed: drop the cache and re-advertise to every writable peer. */
	#commandsChanged(): void {
		this.#commandsVersion++;
		this.#commands = undefined;
		this.#commandsBuild = undefined;
		let anyWriter = false;
		for (const peer of this.#peers.values()) {
			if (peer.canWrite) {
				anyWriter = true;
				break;
			}
		}
		if (!anyWriter || !this.#guestTrafficAllowed()) return;
		const version = this.#commandsVersion;
		void this.#loadCommands().then(commands => {
			// A later change owns the broadcast of its own list.
			if (!commands || version !== this.#commandsVersion) return;
			this.#sendWritablePeers({ t: "commands", commands });
		});
	}

	/**
	 * The relay recreated the room and will reissue peer ids from 1, so every id in
	 * {@link #peers} is meaningless — and `#peers` is the permission registry, not
	 * just the roster. Leaving it populated lets whoever takes a reissued id inherit
	 * the `canWrite` of the guest that held it, which a read-only link is enough to
	 * exploit: `#handleFrame` admits a frame before its sender has said hello, so a
	 * `prompt`, `abort`, `agent-cmd` or `ui-response` would be authorized against
	 * the stale entry. Runs before the socket reports the open, so no frame from the
	 * new room can be dispatched against the old identities.
	 */
	#handleRoomRecreated(): void {
		if (this.#stopped) return;
		this.#unnotified.clear();
		this.#queuedTerminalNotices.clear();
		if (this.#peers.size === 0 && this.#pendingUi.size === 0) return;
		// Identities first: settle() fans `ui-request-end` out over #peers, and those
		// ids belong to the room that just went away.
		this.#peers.clear();
		this.#commandRuns.clear();
		// A mirrored local dialog remains open through a transport reconnect. Keep
		// its request for replay after a new hello verifies the writer again. Bare
		// guest-only callers still settle rather than wait without a recipient.
		// Explicit stop and session replacement continue to settle every request.
		for (const pending of this.#pendingUi.values()) {
			// Old-room ids may be reissued; only a writer that says hello again holds it.
			pending.recipients.clear();
			pending.holders.clear();
			if (!pending.retainOnReconnect) pending.settle({ kind: "unavailable" });
		}
		this.#updateStatusSegment();
		this.#scheduleStateBroadcast();
	}

	/** Identity and UI only: the socket already retired the peer and dropped its backlog. */
	#handlePeerLeft(peer: number): void {
		this.#unnotified.delete(peer);
		this.#queuedTerminalNotices.delete(peer);
		const name = this.#peers.get(peer)?.name;
		this.#peers.delete(peer);
		this.#dropAskRecipient(peer);
		this.#commandRuns.delete(peer);
		// Relay controls arrive outside the normal frame handler.
		if (!this.#guestTrafficAllowed()) return;
		if (name) this.#ctx.session.emitNotice("info", `${name} left the collab session`, "collab");
		this.#updateStatusSegment();
		this.#scheduleStateBroadcast();
	}

	/** The socket discarded this peer's backlog to keep the room alive; drop it and tell it to rejoin. */
	#handlePeerOverload(peer: number): void {
		if (this.#stopped) return;
		const notice = this.#unnotified.get(peer);
		if (notice && (notice.t === "bye" || !notice.resync)) {
			if (notice.t === "bye") {
				this.#queuedTerminalNotices.delete(peer);
				this.#sendOrRetryNotice(peer, notice);
			}
			return;
		}
		const name = this.#peers.get(peer)?.name;
		this.#peers.delete(peer);
		this.#dropAskRecipient(peer);
		this.#commandRuns.delete(peer);
		this.#sendOrRetryNotice(peer, { t: "error", message: RESYNC_MESSAGE, resync: true });
		if (name) {
			this.#ctx.session.emitNotice(
				"warning",
				`${name} fell too far behind and was dropped; they can rejoin`,
				"collab",
			);
		}
		this.#updateStatusSegment();
		this.#scheduleStateBroadcast();
	}

	#sendOrRetryNotice(peer: number, frame: Extract<CollabFrame, { t: "error" | "bye" }>): void {
		if (frame.t === "bye") this.#unnotified.set(peer, frame);
		if (!this.#sendSuppressed(frame) && this.#socket?.send(frame, peer)) {
			if (frame.t === "bye") this.#queuedTerminalNotices.add(peer);
			else this.#unnotified.delete(peer);
		} else {
			this.#unnotified.set(peer, frame);
			this.#scheduleResyncRetry();
		}
	}

	#sendResync(peer: number): boolean {
		const frame: CollabFrame = { t: "error", message: RESYNC_MESSAGE, resync: true };
		if (this.#sendSuppressed(frame)) return false;
		return this.#socket?.send(frame, peer) ?? false;
	}

	/**
	 * A guest that was live when shed has no welcome or snapshot timer running, so a
	 * refused notice would leave it frozen. Retry until one is admitted, the peer
	 * leaves, or it says hello again.
	 */
	#scheduleResyncRetry(): void {
		if (this.#resyncRetry || ![...this.#unnotified.keys()].some(peer => !this.#queuedTerminalNotices.has(peer))) return;
		this.#resyncRetry = setTimeout(() => {
			this.#resyncRetry = null;
			if (this.#stopped) return;
			for (const [peer, frame] of this.#unnotified) {
				if (!this.#socket?.isServing(peer) || this.#peers.has(peer)) {
					this.#unnotified.delete(peer);
					this.#queuedTerminalNotices.delete(peer);
				} else if (!this.#queuedTerminalNotices.has(peer)) {
					this.#sendOrRetryNotice(peer, frame);
				}
			}
			this.#scheduleResyncRetry();
		}, RESYNC_RETRY_MS);
	}

	#buildState(): CollabSessionState {
		const session = this.#ctx.session;
		// Context numbers come from the status line's facts so guests render exactly
		// the same anchored, provider-real count the host's own status line shows.
		const context = this.#ctx.statusLine.facts().context;
		return {
			isStreaming: session.isStreaming,
			isAborting: session.isAborting,
			queuedMessageCount: session.queuedMessageCount,
			sessionName: session.sessionName,
			cwd: this.#ctx.sessionManager.getCwd(),
			model: session.model,
			thinkingLevel: session.thinkingLevel,
			contextUsage: {
				tokens: context.tokens,
				contextWindow: context.window,
				percent: context.window > 0 ? (context.tokens / context.window) * 100 : 0,
			},
			participants: this.participants,
		};
	}

	#onEventForState(event: AgentSessionEvent): void {
		if (!STATE_TRIGGER_EVENTS[event.type]) return;
		this.#scheduleStateBroadcast();
		if (event.type === "agent_start" && !this.#streamingInterval) {
			this.#streamingInterval = setInterval(() => this.#scheduleStateBroadcast(), STREAMING_STATE_INTERVAL_MS);
		} else if (event.type === "agent_end" && this.#streamingInterval) {
			clearInterval(this.#streamingInterval);
			this.#streamingInterval = null;
		}
	}

	#snapshotAgents(): AgentSnapshot[] {
		return (
			AgentRegistry.global()
				.list()
				// Advisor transcripts are local observability only; never mirror them to
				// guests (the wire AgentSnapshot kind has no `advisor`, and guests must not
				// be able to chat/kill/revive them).
				.filter((ref): ref is AgentRef & { kind: "main" | "sub" } => ref.kind !== "advisor")
				.map(ref => ({
					id: ref.id,
					displayName: ref.displayName,
					kind: ref.kind,
					parentId: ref.parentId,
					status: ref.status,
					hasSessionFile: !!ref.sessionFile,
					createdAt: ref.createdAt,
					lastActivity: ref.lastActivity,
				}))
		);
	}

	#scheduleAgentsBroadcast(): void {
		// No guest, nothing to refresh: a joining guest's welcome carries agents.
		if (this.ending || this.#agentsDebounce || this.#peers.size === 0) return;
		this.#agentsDebounce = setTimeout(() => {
			this.#agentsDebounce = null;
			// A dropped snapshot is retried; nothing else would send it again.
			if (!this.#broadcast({ t: "agents", agents: this.#snapshotAgents() }, true)) this.#scheduleAgentsBroadcast();
		}, AGENTS_DEBOUNCE_MS);
	}

	#handleAgentCmd(cmd: "chat" | "kill" | "revive", agentId: string, text: string | undefined, fromPeer: number): void {
		if (!this.#peers.get(fromPeer)?.canWrite) {
			this.#rejectReadOnly("agent control", fromPeer);
			return;
		}
		// Advisor refs are excluded from snapshots, but reject control by id defensively:
		// a stale/malicious client must never chat/kill/revive a read-only advisor transcript.
		if (AgentRegistry.global().get(agentId)?.kind === "advisor") {
			this.#send({ t: "error", message: `agent ${agentId}: advisor transcripts are read-only` }, fromPeer);
			return;
		}
		const fail = (err: unknown) => {
			logger.warn("collab agent-cmd failed", { cmd, agentId, error: String(err) });
			this.#send({ t: "error", message: `agent ${agentId}: ${String(err)}` }, fromPeer);
		};
		switch (cmd) {
			case "chat": {
				const trimmed = text?.trim();
				if (!trimmed) {
					this.#send({ t: "error", message: `agent ${agentId}: empty chat message` }, fromPeer);
					return;
				}
				// Mirrors the hub's #submitChatMessage: revive if parked, steer if mid-turn.
				AgentLifecycleManager.global()
					.ensureLive(agentId)
					.then(session => {
						if (!this.#guestTrafficAllowed() || !this.#guestActionsReady()) return;
						return session.prompt(trimmed, { streamingBehavior: "steer" });
					})
					.catch(fail);
				break;
			}
			case "kill": {
				const kill = async () => {
					const ref = AgentRegistry.global().get(agentId);
					if (!ref || !this.#guestTrafficAllowed()) return;
					if (ref.status === "running" && ref.session) {
						await ref.session.abort({ reason: USER_INTERRUPT_LABEL });
					}
					if (!this.#guestTrafficAllowed() || !this.#guestActionsReady()) return;
					await AgentLifecycleManager.global().release(agentId, ref, { tombstone: true });
				};
				kill().catch(fail);
				break;
			}
			case "revive":
				AgentLifecycleManager.global().ensureLive(agentId).catch(fail);
				break;
		}
	}

	/** Incremental transcript read mirroring the hub's readFileIncremental contract. */
	async #handleFetchTranscript(reqId: number, agentId: string, fromByte: number, fromPeer: number): Promise<void> {
		const reply = (text: string, newSize: number, error?: string) =>
			this.#send({ t: "transcript", reqId, text, newSize, error }, fromPeer);
		const ref = AgentRegistry.global().get(agentId);
		if (!ref?.sessionFile || ref.kind === "advisor") {
			reply("", fromByte, "no transcript available");
			return;
		}
		const file = ref.sessionFile;
		try {
			const stat = await fs.stat(file);
			if (stat.size <= fromByte) {
				reply("", stat.size);
				return;
			}
			const want = Math.min(stat.size - fromByte, TRANSCRIPT_READ_CAP);
			const handle = await fs.open(file, "r");
			let bytesRead: number;
			const buf = Buffer.allocUnsafe(want);
			try {
				({ bytesRead } = await handle.read(buf, 0, want, fromByte));
			} finally {
				await handle.close();
			}
			let slice = buf.subarray(0, bytesRead);
			let reachedEof = fromByte + bytesRead >= stat.size;
			// Trim to the last complete JSONL line (at or before `limit`) so no line or UTF-8 char is split.
			const trimToLine = (limit: number): boolean => {
				const lastNewline = limit > 0 ? slice.lastIndexOf(0x0a, limit - 1) : -1;
				if (lastNewline < 0) return false;
				slice = slice.subarray(0, lastNewline + 1);
				reachedEof = false;
				return true;
			};
			if (!reachedEof && !trimToLine(slice.byteLength)) {
				reply("", fromByte, TRANSCRIPT_ENTRY_TOO_LARGE_ERROR);
				return;
			}
			for (;;) {
				const text = slice.toString("utf-8");
				const newSize = reachedEof ? stat.size : fromByte + slice.byteLength;
				const frameBytes = Buffer.byteLength(JSON.stringify({ t: "transcript", reqId, text, newSize }));
				if (frameBytes <= TRANSCRIPT_REPLY_MAX_BYTES) {
					reply(text, newSize);
					return;
				}
				// Escaping inflated the text past the frame budget: retry with a proportionally smaller slice.
				const limit = Math.floor((slice.byteLength * TRANSCRIPT_REPLY_MAX_BYTES) / frameBytes);
				if (!trimToLine(limit)) {
					reply("", fromByte, TRANSCRIPT_ENTRY_TOO_LARGE_ERROR);
					return;
				}
			}
		} catch (err) {
			logger.debug("collab transcript read failed", { agentId, error: String(err) });
			reply("", fromByte, String(err));
		}
	}

	#scheduleStateBroadcast(): void {
		// No guest, nothing to refresh: a joining guest's welcome carries state.
		if (this.ending || this.#stateDebounce || this.#peers.size === 0) return;
		this.#stateDebounce = setTimeout(() => {
			this.#stateDebounce = null;
			const state = this.#buildState();
			const json = JSON.stringify(state);
			if (json === this.#lastStateJson) return;
			// A dropped `state` is retried and never becomes the dedupe baseline.
			if (this.#broadcast({ t: "state", state }, true)) this.#lastStateJson = json;
			else this.#scheduleStateBroadcast();
		}, STATE_DEBOUNCE_MS);
	}

	#updateStatusSegment(): void {
		this.#ctx.statusLine.setCollabStatus({ role: "host", participantCount: this.#peers.size + 1 });
	}
}
