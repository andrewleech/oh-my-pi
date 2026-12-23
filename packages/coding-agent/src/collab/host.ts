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
import { PRESERVE_KEY as SNAPCOMPACT_PRESERVE_KEY } from "@oh-my-pi/snapcompact";
import {
	type BusChannel,
	COLLAB_ENTRY_OMITTED_CUSTOM_TYPE,
	COMPACTION_FRAGMENT_CHARS,
	type CollabUiRequest,
	type CollabUiRequestDraft,
	type CollabUiResponseValue,
	MAX_COMPACTION_FRAGMENT_BYTES,
	type TranscriptFileIdentity,
	type AgentEvent as WireAgentEvent,
	type SessionEntry as WireSessionEntry,
} from "@oh-my-pi/pi-wire";
import { rewindToTranscriptEntry } from "../modes/rewind";
import { cfgContinueShortcuts } from "../modes/settings";
import { isBlobRef } from "../session/blob-store";
import { isTranscriptEntry } from "../session/session-context";
import { isUserRequestEntry } from "../session/transcript/transcript-entry";
import type { InteractiveModeContext } from "../modes/types";
import { AgentLifecycleManager } from "../registry/agent-lifecycle";
import { sendOperatorMessage } from "../registry/agent-chat";
import { type AgentRef, AgentRegistry } from "../registry/agent-registry";
import type { AgentSessionEvent } from "../session/agent-session";
import { toWireEvent } from "../session/loop-end-wire";
import { USER_INTERRUPT_LABEL } from "../session/messages";
import { describeFallbackApplied } from "../session/retry-fallback-reason";
import type { SessionHeader, SessionEntry as StoredSessionEntry } from "../session/session-entries";
import { SideRequestError, startSideRequest } from "../task/side-request";
import { TASK_SUBAGENT_LIFECYCLE_CHANNEL, TASK_SUBAGENT_PROGRESS_CHANNEL } from "../task/types";
import { MAX_IMAGE_INPUT_BYTES } from "../utils/image-input";
import { generateRoomKey, generateWriteToken, importRoomKey } from "./crypto";
import { collabDisplayName } from "./display-name";
import { ForkBoundaryIndex } from "./fork-boundary";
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
	type CollabInputKind,
	publishCollabHost,
} from "./registry";
import { CollabSocket } from "./relay-client";
import { collabValueHash, placeholdImagesForReplication } from "./replication-images";
import {
	copyForReplication,
	MAX_REPLICATED_PAYLOAD_BYTES,
	oversizedEntryNotice,
	type ReplicatedEntry,
	serializeReplicatedEntry,
	serializeReplicatedEvent,
} from "./replication-shrink";
import { parseBudget, parseTailRequest, selectTurnWindow, type TailRequest } from "./tail";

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
	auto_compaction_start: true,
	manual_compaction_end: true,
	manual_compaction_start: true,
	auto_retry_start: true,
	auto_retry_end: true,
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

const WIRE_SESSION_ENTRY_TYPES: Record<Exclude<WireSessionEntry["type"], "custom">, true> = {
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

/** A compaction entry that carries a Snapcompact archive. */
function isArchiveEntry(entry: ReplicatedEntry): boolean {
	return entry.type === "compaction" && entry.preserveData?.[SNAPCOMPACT_PRESERVE_KEY] != null;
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
/** Room the reply envelope (frame type, request id, cursor) takes next to the text; far above its real size. */
const TRANSCRIPT_REPLY_ENVELOPE_BYTES = 4096;
/**
 * Max raw transcript bytes read per fetch-transcript reply (guest re-requests from `newSize`), and so the largest
 * record served. Escaping never shrinks text, so no larger slice can fit {@link TRANSCRIPT_REPLY_MAX_BYTES}; the
 * envelope room lets a record of exactly this size still fit the frame.
 */
export const TRANSCRIPT_READ_CAP = TRANSCRIPT_REPLY_MAX_BYTES - TRANSCRIPT_REPLY_ENVELOPE_BYTES;
const TRANSCRIPT_ENTRY_TOO_LARGE_ERROR = `transcript entry exceeds transcript fetch cap (${TRANSCRIPT_READ_CAP} bytes)`;
/** One string for a transcript file's identity: equal for the same file, whatever values the file system reports. */
function identityKey(identity: TranscriptFileIdentity): string {
	return `${identity.dev ?? ""}:${identity.ino ?? ""}:${identity.birthtimeNs ?? ""}`;
}
/**
 * Soft byte cap per `snapshot-chunk` frame. The first MB of a snapshot takes
 * ~3s through the default relay, so a 512 KB chunk lands well under the
 * guest's 30 s per-chunk progress timeout; oversized single entries still
 * ship in a chunk of their own. Measured in UTF-8 bytes — the unit the relay
 * and the seal step care about — not UTF-16 code units (#11433).
 */
const SNAPSHOT_CHUNK_BYTES = 512 * 1024;
/** Refusals a deployed fleet host already sends; guests match on these texts. */
const COMPACTION_FRAGMENT_ERROR =
	"This session contains a large Snapcompact archive. Reconnect with a guest that supports compaction fragments.";
const COMPACTION_LIMIT_ERROR = "The Snapcompact archive exceeds the collab transfer size limit.";

/**
 * One compaction entry's JSON as ordered `compaction-fragment` frames. `byteLength` is the JSON's
 * UTF-8 size; fragments cut the string by UTF-16 units, so a guest joins them before decoding.
 */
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
		yield {
			t: "compaction-fragment",
			transferId,
			scope,
			reqId,
			entryId,
			part,
			parts,
			byteLength,
			data: json.slice(part * COMPACTION_FRAGMENT_CHARS, (part + 1) * COMPACTION_FRAGMENT_CHARS),
		};
	}
}
const MAX_PENDING_UI_REQUESTS = 64;
const RESYNC_MESSAGE =
	"the host discarded your backlog; rejoin to resync. Pending commands may have run; check before retrying";
/** What a guest whose welcome the send queue refused is told; it can reconnect for another. */
const BATCH_LIMIT_ERROR = "Collab transfer backlog is full; reconnect to resync.";
/** A frame that ends a guest's join: an `error` (the host will not welcome it, or asks it to rejoin) or the terminal `bye`. */
type HostNotice = Extract<CollabFrame, { t: "error" | "bye" }>;
/**
 * Value slices one peer may have queued at once. Every reply is a lazy batch
 * holding one slot of the socket's shared 256-entry send queue, whose overflow
 * ends the room; a guest loading several values interleaves their slices, so
 * this only bounds a runaway. History pages get one slot, see {@link CollabPeer.paging}.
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
	reqId: number;
	kind: CollabUiRequest["kind"];
	frame: EncodedFrame;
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
	inputKind: CollabInputKind;
	validate?: (value: CollabUiResponseValue) => boolean;
	canDeliverForm?: () => boolean;
	formDeliveryChecked?: boolean;
}

/** The JSON a fetch-value transfer serves, fixed when its first slice passed the hash check. */
interface ValueTransfer {
	hash: string;
	json: string;
}

/** A joined guest: `canWrite` is decided once at hello by the write token. */
interface CollabPeer {
	name: string;
	canWrite: boolean;
	/** `reqId` of this peer's side request that has no result yet; one at a time. */
	sideRequestInFlight: number | null;
	/** Optional features the guest announced at hello, such as `form-v2` for complete Ask forms. */
	capabilities: string[];
	/** The guest reassembles `compaction-fragment` frames in snapshots and live entries. */
	compactionFragments: boolean;
	/** The guest also reassembles them in history pages. */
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

/** The entries a welcome carries, with the window it covers when it is a tail. */
interface SnapshotSelection {
	header: SessionHeader;
	entries: ReplicatedEntry[];
	history: HistoryWindow | undefined;
}

/** One snapshot serialized for guest welcomes, shared by every guest it suits. */
interface WelcomeSnapshot {
	header: SessionHeader;
	json: string[];
	bytes: number[];
	/** Entry id of each entry sent as `compaction-fragment` frames instead of inside a chunk. */
	fragments: (string | undefined)[];
	history: HistoryWindow | undefined;
	/** Bytes the serialized entries keep reachable; the send queue charges them once for all trains. */
	retainedBytes: number;
	/** Chunk trains that send it. */
	trains: number;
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
	/**
	 * Never reset, including across a room recreation: ids must not be reissued, or
	 * a late `ui-response` carrying an old id would settle an unrelated new request.
	 * An old id that maps to nothing is harmless.
	 */
	#uiReqSeq = 0;
	#pendingUi = new Map<number, PendingCollabUiRequest>();
	#oversizeForms = new Map<AbortSignal, () => boolean>();
	#snapcompactInProgress = false;
	#lastStateJson = "";
	/** Where each forked agent's own transcript starts in its session file. */
	readonly #forkBoundaries = new ForkBoundaryIndex();
	#stateDebounce: Timer | null = null;
	/** An end edge was seen whose settled snapshot has not gone out yet; see `#scheduleStateBroadcast`. */
	#compactionEndSeen = false;
	#retryEndSeen = false;
	/**
	 * Notices owed to peers the host no longer lists: a shed guest's resync error, a refused welcome's
	 * error or bye. Retried until the queue admits them; such a guest has no timer of its own.
	 */
	#unnotified = new Map<number, HostNotice>();
	/** Peers whose terminal `bye` the queue admitted. It is repeated only when the peer sends another frame. */
	#queuedTerminalNotices = new Set<number>();
	#resyncRetry: Timer | null = null;
	#streamingInterval: Timer | null = null;
	#agentsDebounce: Timer | null = null;
	#busUnsubscribers: (() => void)[] = [];
	#registryUnsubscribe?: () => void;
	#guestLeafId: string | null = null;
	#leafSyncScheduled = false;
	#rewindRunning = false;
	#forkingPeers = new Set<{ name: string; canWrite: boolean }>();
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
	/** Set the moment `stop()` begins; `#stopped` follows once teardown has run. */
	#stopping = false;
	/** The in-flight or finished `stop()`; concurrent callers share it. */
	#stopDone: Promise<void> | undefined;
	#stopped = false;
	/** Bumped on every `message_start`; keys a streaming message's superseding updates. */
	#messageSeq = 0;
	/** A resync is waiting to take its snapshot; further overflows join it. */
	#resyncQueued = false;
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

	#inputKind(): CollabHostSnapshot["inputKind"] {
		let kind: CollabInputKind | null = null;
		for (const { inputKind } of this.#pendingUi.values()) {
			if (inputKind === "approval") return inputKind;
			if (inputKind === "ask") kind = inputKind;
			else kind ??= inputKind;
		}
		return kind;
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
			ask?: boolean;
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
		// Never send or retain a truncated approval. Measure the actual JSON (including
		// escaping and options); an already oversized title needn't be serialized at all.
		const frame =
			request.title.length <= MAX_REPLICATED_PAYLOAD_BYTES
				? encodeFrame({ t: "ui-request", request: fullRequest })
				: undefined;
		if (!frame || Buffer.byteLength(frame) > MAX_REPLICATED_PAYLOAD_BYTES) {
			if (request.kind === "form" && options?.canDeliverForm && !formDeliveryChecked && signal) {
				this.#oversizeForms.set(signal, options.canDeliverForm);
				signal.addEventListener("abort", () => this.#oversizeForms.delete(signal), { once: true });
			}
			this.#ctx.session.emitNotice("warning", "Prompt too large to share; answer on the host terminal.", "collab");
			return null;
		}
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
		for (const peerId of this.#sendWritablePeers(frame, undefined, options?.audience, request.kind === "form")) {
			recipients.add(peerId);
			holders.add(peerId);
		}
		this.#pendingUi.set(reqId, {
			reqId,
			kind: request.kind,
			frame,
			promise,
			recipients,
			holders,
			audience: options?.audience,
			signal,
			retainOnReconnect: options?.retainOnReconnect,
			inputKind: request.kind === "select" && request.approval ? "approval" : options?.ask ? "ask" : "dialog",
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
			for (const peer of this.#sendWritablePeers(pending.frame, pending.recipients)) {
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
	#sendWritablePeers(
		frame: CollabFrame | EncodedFrame,
		skip?: ReadonlySet<number>,
		audience?: "legacy" | "form",
		form = false,
	): number[] {
		const socket = this.#socket;
		if (!socket || this.#sendSuppressed(frame)) return [];
		const admitted: number[] = [];
		for (const [peerId, peer] of this.#peers) {
			if (!peer.canWrite || skip?.has(peerId)) continue;
			if (audience && peer.capabilities.includes("form-v2") !== (audience === "form")) continue;
			if (form && !peer.capabilities.includes("form-v2")) continue;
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
			if (formOnly && pending.kind !== "form") continue;
			pending.holders.delete(peer);
			if (!pending.recipients.delete(peer) || pending.recipients.size > 0) continue;
			if (pending.responsePending || pending.retriesPending) continue;
			if (pending.kind === "form" && !pending.audience && !formWritersRemain && writersRemain)
				pending.settle({ kind: "legacy" });
			else if (this.#hasEligiblePeers(pending.audience ?? (pending.kind === "form" ? "form" : undefined)))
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
			// `retry_fallback_applied` is not a wire event, so a guest never sees the warning the host terminal draws for
			// it. Guests get the same text as a source-less notice, which they draw as the host does. It goes to guests
			// only: `session.emitNotice` would make the host terminal draw the warning a second time.
			if (event.type === "retry_fallback_applied" && this.#broadcastAllowed()) {
				this.#broadcastEvent({ type: "notice", level: "warning", message: describeFallbackApplied(event) });
			}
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
					replicated = this.#materializeArchive(
						linkToWireAncestors(entry, id => this.#ctx.sessionManager.getEntry(id)),
					);
				} catch {
					this.#refuseAllPeers("Could not resolve Snapcompact archive; rejoin to resync");
					return;
				}
				if (!this.#broadcastFragmentedCompaction(replicated)) {
					const bounded = serializeReplicatedEntry(replicated);
					const shrunk = bounded.value;
					if (shrunk.type === "custom_message" && shrunk.customType === COLLAB_ENTRY_OMITTED_CUSTOM_TYPE) {
						// The live path also emits a guest-visible notice: guests only
						// apply `message` entries to their agent context, so without
						// this the substitution would be silently invisible there
						// (PR #11999 review). Notices never enter agent state.
						this.#send({ t: "event", event: oversizedEntryNotice(entry.type) });
					}
					this.#socket?.send(encodeEntryFrame(bounded.json));
				}
				// The entry itself moves a guest's leaf, fragmented or not: a `leaf` frame for it
				// would reach a guest that is still reassembling the entry's fragments.
				this.#guestLeafId = entry.id;
			}
			// Model/thinking/title changes land as entries while idle; refresh
			// guest state promptly (debounce + JSON diff dedupe).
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
		this.#compactionEndSeen = false;
		this.#retryEndSeen = false;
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
			inputKind: this.#inputKind(),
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
		// Ending an existing dialog contains only its old-room request ID, never
		// current-session data. Do not strand guests if it settles during a
		// provisional /resume that later rolls back. A side-request-result likewise
		// answers one guest's own reqId. All other traffic stays gated.
		if (this.#sendSuppressed(frame)) return;
		this.#socket?.send(frame, toPeer);
	}

	#scheduleLeafSync(): void {
		if (this.#leafSyncScheduled) return;
		this.#leafSyncScheduled = true;
		queueMicrotask(() => {
			this.#leafSyncScheduled = false;
			if (this.ending) return;
			const leafId = wireAncestorId(this.#ctx.sessionManager.getLeafId(), id =>
				this.#ctx.sessionManager.getEntry(id),
			);
			if (leafId === this.#guestLeafId) return;
			this.#guestLeafId = leafId;
			this.#send({ t: "leaf", leafId });
		});
	}

	#sendSuppressed(frame: CollabFrame | EncodedFrame): boolean {
		return (
			this.ending ||
			(!this.#sessionStillCurrent() &&
				(typeof frame === "string" ||
					(frame.t !== "ui-request-end" &&
						frame.t !== "snapcompact-from-result" &&
						frame.t !== "side-request-result")))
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
				// The message is cumulative, so a newer update supersedes a waiting one whose delta carried no text
				// (a tool call's arguments, say); only text and thinking deltas must reach guests one by one.
				const waitingDelta = previous.event.assistantMessageEvent.type;
				return waitingDelta === "text_delta" || waitingDelta === "thinking_delta" ? undefined : frame;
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
			if (!notice) this.#sendResync(fromPeer);
			else if (!this.#queuedTerminalNotices.has(fromPeer)) this.#sendOrRetryNotice(fromPeer, notice);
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
				this.#handleHello(
					frame.name,
					frame.proto,
					frame.writeToken,
					frame.snapshot,
					frame.capabilities,
					{
						compactionFragments: frame.compactionFragments === true,
						historyCompactionFragments: frame.historyCompactionFragments === true,
					},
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
				void this.#handleFetchTranscript(
					frame.reqId,
					frame.agentId,
					frame.fromByte,
					frame.atRecordStart === true,
					frame.file,
					fromPeer,
				);
				break;
			case "fetch-history":
				this.#handleFetchHistory(frame.reqId, frame.before, frame.maxBytes, fromPeer);
				break;
			case "fetch-value":
				this.#handleFetchValue(frame.reqId, frame.entryId, frame.path, frame.hash, frame.offset, fromPeer);
				break;
			case "rewind":
				void this.#handleRewind(frame.reqId, frame.entryId, fromPeer);
				break;
			case "fork":
				void this.#handleFork(frame.reqId, frame.entryId, frame.name, fromPeer);
				break;
			case "command":
				this.#handleCommand(frame.reqId, frame.text, fromPeer);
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

	#rejectWhileStarting(action: string, fromPeer: number): boolean {
		const unavailable = this.#unavailableWhileStarting(action);
		if (unavailable === undefined) return false;
		this.#send({ t: "error", message: unavailable }, fromPeer);
		return true;
	}

	#handleHello(
		name: string,
		proto: number,
		writeToken: string | undefined,
		snapshotRequest: unknown,
		capabilities: string[] | undefined,
		fragmentSupport: { compactionFragments: boolean; historyCompactionFragments: boolean },
		fromPeer: number,
	): void {
		// A guest told to leave is not welcomed again; the goodbye is repeated if it was lost.
		const owed = this.#unnotified.get(fromPeer);
		if (owed?.t === "bye") {
			if (!this.#queuedTerminalNotices.has(fromPeer)) this.#sendOrRetryNotice(fromPeer, owed);
			return;
		}
		this.#unnotified.delete(fromPeer);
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
		// A repeated hello restarts the join: whatever is still queued from the
		// previous one (snapshot train, history pages) would otherwise drain
		// after the new welcome and corrupt the guest's fresh replica.
		const rejoin = this.#peers.has(fromPeer);
		if (rejoin) this.#socket?.dropPeer(fromPeer);
		const cleanName = name.trim().slice(0, 64) || `guest-${fromPeer}`;
		const canWrite = this.#verifyWriteToken(writeToken);
		const firstPeer = this.#peers.size === 0;
		const peerCapabilities = Array.isArray(capabilities)
			? capabilities.filter((value): value is string => typeof value === "string")
			: [];
		const peer: CollabPeer = {
			name: cleanName,
			canWrite,
			capabilities: peerCapabilities,
			sideRequestInFlight: null,
			...fragmentSupport,
			fetches: 0,
			paging: false,
			tailRequest: parseTailRequest(snapshotRequest),
			tail: false,
			values: new Map(),
		};
		this.#peers.set(fromPeer, peer);
		if (canWrite && peerCapabilities.includes("form-v2")) {
			for (const [signal, notify] of this.#oversizeForms) {
				this.#oversizeForms.delete(signal);
				notify();
			}
		}
		const socket = this.#socket;
		if (!socket) return;
		// A joining guest is welcomed by the path a resync uses, so both carry the same fields, asks and bookkeeping.
		const { state, admitted } = this.#welcome(
			socket,
			[[fromPeer, peer]],
			peerId => {
				// The guest applies nothing before a welcome, so record nothing for it either, and tell it: a first
				// hello is refused with an error, a repeated one, which ends a joined guest's replica, with a goodbye.
				logger.debug("collab: welcome batch was not admitted; refusing the peer", { fromPeer: peerId });
				this.#peers.delete(peerId);
				this.#dropAskRecipient(peerId);
				this.#sendOrRetryNotice(
					peerId,
					rejoin ? { t: "bye", reason: BATCH_LIMIT_ERROR } : { t: "error", message: BATCH_LIMIT_ERROR },
				);
				this.#updateStatusSegment();
				this.#scheduleStateBroadcast();
			},
			// A first hello is refused with an error, a repeated one with a goodbye, as for an unserved batch.
			(peerId, message) => this.#refusePeer(peerId, message, !rejoin),
		);
		if (!admitted.has(fromPeer)) return;
		// A repeated hello replaces the peer identity, so a command the old identity started has no one to answer.
		this.#commandRuns.delete(fromPeer);
		// State broadcasts pause while no guest is joined, so the dedupe baseline
		// may predate this welcome; with no other peer to keep current, the welcome
		// becomes the baseline.
		if (firstPeer) this.#lastStateJson = JSON.stringify(state);
		if (canWrite) {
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
							pending.kind === "form" &&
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
		// A guest re-joining (after a stale history cursor, say) never left.
		if (!rejoin) {
			this.#ctx.session.emitNotice(
				"info",
				`${cleanName} joined the collab session${canWrite ? "" : " (read-only)"}`,
				"collab",
			);
		}
		this.#updateStatusSegment();
		this.#scheduleStateBroadcast();
	}

	/**
	 * The open questions a writable guest may answer, for a welcome to replay: those for its audience and, for a
	 * complete form, only to a guest that can show one. A form the host can no longer deliver is settled instead.
	 */
	#replayableAsks(peer: CollabPeer): PendingCollabUiRequest[] {
		const formCapable = peer.capabilities.includes("form-v2");
		const replayed: PendingCollabUiRequest[] = [];
		for (const pending of [...this.#pendingUi.values()]) {
			if (pending.responsePending) continue;
			if (pending.audience && formCapable !== (pending.audience === "form")) continue;
			if (pending.kind === "form") {
				if (!formCapable) continue;
				if (!pending.formDeliveryChecked && pending.canDeliverForm && !pending.canDeliverForm()) {
					pending.settle({ kind: "unavailable" });
					continue;
				}
			}
			replayed.push(pending);
		}
		return replayed;
	}

	/**
	 * Send guests a welcome, any questions they can answer, and the snapshot. Every welcome, a joining
	 * guest's and a resync's alike, is built here, so a field or step a feature adds to one reaches both.
	 * A guest that asked for a tail at hello gets the recent end of the active branch within its budget,
	 * any other the full snapshot. Each snapshot is serialized once and shared
	 * by every chunk train that sends it, and each train replaces any snapshot
	 * still queued for its guest.
	 *
	 * The snapshot is serialized synchronously, at the welcome's place in the
	 * queue. Regular frames leave in queue order and a snapshot chunk never goes
	 * ahead of a regular frame queued before it, so the snapshot covers every frame queued
	 * before the welcome and every frame queued after it is live traffic the
	 * guest applies on top. Host rewrites of an entry in place cannot leak into it
	 * later either, so the live entries are read without a defensive deep copy.
	 * Chunk frames are assembled from these strings only as the transport drains.
	 *
	 * @param refused called for a guest whose batch the queue refused; by default it is shed and told to rejoin.
	 * @param unserved called for a guest whose snapshot cannot be built or that cannot read it, with the reason;
	 * by default it is told to leave.
	 * @returns the state the welcomes carried and the guests whose batch the queue admitted.
	 */
	#welcome(
		socket: CollabSocket,
		guests: readonly (readonly [number, CollabPeer])[],
		refused: (peerId: number) => void = peerId => this.#handlePeerOverload(peerId),
		unserved: (peerId: number, message: string) => void = (peerId, message) => this.#refusePeer(peerId, message),
	): { state: CollabSessionState; admitted: ReadonlySet<number> } {
		const state = this.#buildState();
		const agents = this.#snapshotAgents();
		const leafId = wireAncestorId(this.#ctx.sessionManager.getLeafId(), id =>
			this.#ctx.sessionManager.getEntry(id),
		);
		const snapshots = new Map<number | undefined | null, WelcomeSnapshot | null>();
		const prepared = { remaining: 2 * MAX_COMPACTION_FRAGMENT_BYTES };
		const trains: { peerId: number; peer: CollabPeer; snapshot: WelcomeSnapshot }[] = [];
		let refusedAny = false;
		const refuse = (peerId: number, message: string): void => {
			unserved(peerId, message);
			refusedAny = true;
		};
		for (const [peerId, peer] of guests) {
			const key = peer.tailRequest ? peer.tailRequest.maxBytes : null;
			let snapshot = snapshots.get(key);
			if (snapshot === undefined) {
				try {
					snapshot = this.#welcomeSnapshot(peer.tailRequest, prepared);
				} catch {
					snapshot = null;
				}
				snapshots.set(key, snapshot);
			}
			if (!snapshot) {
				refuse(peerId, "Could not resolve or serialize Snapcompact archive; join failed");
				continue;
			}
			const refusal = this.#fragmentRefusal(peer, snapshot);
			if (refusal) {
				refuse(peerId, refusal);
				continue;
			}
			snapshot.trains++;
			trains.push({ peerId, peer, snapshot });
		}
		if (refusedAny) {
			this.#updateStatusSegment();
			this.#scheduleStateBroadcast();
		}
		const admitted = new Set<number>();
		for (const { peerId, peer, snapshot } of trains) {
			peer.tail = snapshot.history !== undefined;
			const welcome = encodeFrame({
				t: "welcome",
				proto: COLLAB_PROTO,
				header: snapshot.header,
				state,
				agents,
				entryCount: snapshot.json.length,
				readOnly: peer.canWrite ? undefined : true,
				history: snapshot.history,
				leafId,
				rewind: peer.canWrite ? true : undefined,
				snapcompactFrom: peer.canWrite ? true : undefined,
				sideRequests: peer.canWrite ? true : undefined,
			});
			const replayed = peer.canWrite ? this.#replayableAsks(peer) : [];
			const asks = replayed.map(pending => pending.frame);
			// Trains sharing a snapshot are charged for it once, through `shared`.
			const shared = snapshot.trains > 1;
			let retainedBytes = Buffer.byteLength(welcome);
			if (!shared) retainedBytes += snapshot.retainedBytes;
			for (const ask of asks) retainedBytes += Buffer.byteLength(ask);
			if (
				socket.sendBatch(
					this.#welcomeBatch(welcome, snapshot, asks, snapshot.trains === 1),
					peerId,
					retainedBytes,
					true,
					1 + asks.length,
					shared ? snapshot : undefined,
				)
			) {
				admitted.add(peerId);
				this.#guestLeafId = leafId;
				for (const pending of replayed) {
					pending.recipients.add(peerId);
					pending.holders.add(peerId);
					if (pending.kind === "form") pending.formDeliveryChecked = true;
				}
				if (peer.canWrite) void this.#advertiseCommands(peerId);
			} else {
				refused(peerId);
			}
		}
		return { state, admitted };
	}

	/**
	 * Welcome every joined guest again after the socket dropped its over-limit
	 * backlog: each may have missed live frames, and a welcome replaces a guest's
	 * replica whole. Overflows before the resync takes its snapshot share it.
	 * Skipped while the relay is unreachable, since the reconnect recreates the
	 * room and every guest joins again with its own hello.
	 */
	async #resyncPeers(): Promise<void> {
		if (this.#resyncQueued) return;
		this.#resyncQueued = true;
		try {
			// Let the caller finish queuing this turn's frames: the snapshot taken
			// below already covers them, so they must reach guests ahead of the welcome.
			await Promise.resolve();
			while (!this.ending && this.#ctx.session.isSessionTransitioning) {
				await this.#ctx.session.waitForSessionTransition();
			}
		} finally {
			this.#resyncQueued = false;
		}
		const socket = this.#socket;
		if (!socket?.isOpen || !this.#guestTrafficAllowed() || this.#peers.size === 0) return;
		logger.warn("collab: resyncing guests after the send backlog was dropped", { peers: this.#peers.size });
		this.#welcome(socket, Array.from(this.#peers));
	}

	/** The tail a guest asked for, or the full snapshot when it asked for none or the tail is unavailable. */
	#welcomeSnapshot(tailRequest: TailRequest | null, prepared: { remaining: number }): WelcomeSnapshot {
		const snapshot = this.#selectSnapshot(tailRequest, prepared);
		const { json, bytes, fragments } = this.#serializeSnapshotEntries(snapshot.entries);
		let retainedBytes = 0;
		for (const size of bytes) retainedBytes += size;
		return { header: snapshot.header, json, bytes, fragments, history: snapshot.history, retainedBytes, trains: 0 };
	}

	/**
	 * The entries a welcome carries, Snapcompact archives inlined: the tail a guest asked for,
	 * or the full snapshot when it asked for none or the tail is unavailable. `prepared` bounds
	 * the archive bytes one batch of welcomes may materialize; it is charged what this takes.
	 *
	 * @throws when an archive cannot be resolved or exceeds the transfer limit.
	 */
	#selectSnapshot(
		tailRequest: TailRequest | null,
		prepared: { remaining: number } = { remaining: 2 * MAX_COMPACTION_FRAGMENT_BYTES },
	): SnapshotSelection {
		const budget = { remaining: Math.min(MAX_COMPACTION_FRAGMENT_BYTES, prepared.remaining) };
		const granted = budget.remaining;
		try {
			const tail = tailRequest ? this.#selectTail(tailRequest.maxBytes, budget) : null;
			if (tail) return tail;
			const snapshot = this.#ctx.sessionManager.snapshotForReplication();
			return {
				header: snapshot.header,
				entries: snapshot.entries.filter(isWireSessionEntry).map(entry =>
					this.#materializeArchive(
						linkToWireAncestors(entry, id => this.#ctx.sessionManager.getEntry(id)),
						budget,
					),
				),
				history: undefined,
			};
		} finally {
			prepared.remaining -= granted - budget.remaining;
		}
	}

	/** A refusal of the guest's join for an archive it cannot take, if any. */
	#fragmentRefusal(
		peer: CollabPeer,
		snapshot: { json: string[]; bytes: number[]; fragments: (string | undefined)[] },
	) {
		if (
			snapshot.fragments.some(
				(id, i) => id !== undefined && (snapshot.bytes[i] ?? 0) > MAX_COMPACTION_FRAGMENT_BYTES,
			)
		)
			return COMPACTION_LIMIT_ERROR;
		if (!peer.compactionFragments && snapshot.fragments.some(id => id !== undefined))
			return COMPACTION_FRAGMENT_ERROR;
		return undefined;
	}

	/** Say goodbye to every joined guest and forget them; each rejoins for a fresh snapshot. */
	#refuseAllPeers(reason: string): void {
		for (const peerId of this.#peers.keys()) this.#refusePeer(peerId, reason);
		this.#updateStatusSegment();
	}

	#refusePeer(peerId: number, reason: string, error = false): void {
		this.#peers.delete(peerId);
		this.#dropAskRecipient(peerId);
		this.#sendOrRetryNotice(peerId, error ? { t: "error", message: reason } : { t: "bye", reason });
	}

	/**
	 * Send a live compaction entry whose Snapcompact archive does not fit one frame as
	 * `compaction-fragment` frames. Guests that cannot reassemble them are refused with the
	 * same message the fleet host gives; one that cannot take the backlog is shed and
	 * rejoins, as for any other frame the queue refuses.
	 *
	 * @returns whether the entry was handled here; false leaves it to the ordinary frame path.
	 */
	#broadcastFragmentedCompaction(replicated: ReplicatedEntry): boolean {
		if (replicated.type !== "compaction" || replicated.preserveData?.[SNAPCOMPACT_PRESERVE_KEY] == null) return false;
		let json: string;
		try {
			json = JSON.stringify(replicated);
		} catch {
			this.#refuseAllPeers("Could not serialize Snapcompact archive; rejoin to resync");
			return true;
		}
		const bytes = Buffer.byteLength(json, "utf8");
		if (bytes <= MAX_REPLICATED_PAYLOAD_BYTES) return false;
		const socket = this.#socket;
		// Every peer's train reads the one string; the queue charges it once.
		const shared = { retainedBytes: bytes };
		for (const [peerId, peer] of this.#peers) {
			if (!peer.compactionFragments || bytes > MAX_COMPACTION_FRAGMENT_BYTES) {
				this.#refusePeer(
					peerId,
					bytes > MAX_COMPACTION_FRAGMENT_BYTES ? COMPACTION_LIMIT_ERROR : COMPACTION_FRAGMENT_ERROR,
				);
			} else if (
				!socket?.sendBatch(compactionFragments(json, replicated.id, "live", bytes), peerId, 0, false, 1, shared)
			) {
				this.#handlePeerOverload(peerId);
			}
		}
		this.#updateStatusSegment();
		return true;
	}

	/**
	 * `entry` with the frame blobs of its Snapcompact archive read back in: the session stores
	 * large frames by reference, which mean nothing to a guest. The archive's JSON size is
	 * counted against `budget` first, from the blobs' sizes, so an archive past the collab
	 * transfer limit is refused before any blob is read. Returns `entry` itself when it
	 * carries no archive; never changes it.
	 *
	 * @throws when the archive exceeds `budget`, is cyclic, or a frame blob is unavailable.
	 */
	#materializeArchive<E extends ReplicatedEntry>(
		entry: E,
		budget: { remaining: number } = { remaining: MAX_COMPACTION_FRAGMENT_BYTES },
	): E {
		if (entry.type !== "compaction" || !entry.preserveData) return entry;
		const archive = entry.preserveData[SNAPCOMPACT_PRESERVE_KEY];
		if (!isRecord(archive)) return entry;
		let archiveBytes = 0;
		const limit = Math.min(MAX_COMPACTION_FRAGMENT_BYTES, budget.remaining);
		const blobs = new WeakMap<object, { bytes: number; read(): string }>();
		const active = new Set<object>();
		const charge = (bytes: number): void => {
			archiveBytes += bytes;
			if (archiveBytes > limit) throw new Error("Snapcompact archive exceeds collab transfer limit");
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
		return { ...entry, preserveData: { ...entry.preserveData, [SNAPCOMPACT_PRESERVE_KEY]: materialize(archive) } };
	}

	/** `entry` as a full snapshot sends it: parent and active-leaf links name entries guests receive ({@link linkToWireAncestors}). */
	#replicateEntry(entry: StoredSessionEntry & WireSessionEntry): ReplicatedEntry {
		return linkToWireAncestors(entry, id => this.#ctx.sessionManager.getEntry(id));
	}

	/**
	 * Serialize every snapshot entry exactly once, bounded under
	 * {@link MAX_REPLICATED_PAYLOAD_BYTES}. Only an entry that throws or exceeds
	 * the ceiling pays for {@link serializeReplicatedEntry}'s shrink passes, so a
	 * single oversized tool-result entry cannot ship as an oversized chunk that
	 * trips the relay's per-frame `maxPayloadLength` (issue #3739), and an entry
	 * that cannot be shrunk at all ships as a bounded placeholder instead of
	 * stranding the guest without a terminator (issue #11433).
	 *
	 * When the snapshot exceeds {@link WELCOME_IMAGE_STRIP_THRESHOLD} — or holds
	 * an entry that does not serialize as-is (a non-JSON leaf such as `BigInt`,
	 * a throwing `toJSON`, nesting past the engine limit) — images are replaced
	 * with loadable placeholders in private copies first, so the chunker falls
	 * back to clipping or placeholders only for what is still too large.
	 *
	 * A Snapcompact archive that does not fit one frame is not shrunk: its entry
	 * stays whole, is marked in `fragments`, and ships as `compaction-fragment`
	 * frames. Its size does not count toward the image-strip threshold, as it
	 * never shares a chunk with the images that threshold protects.
	 *
	 * @throws when a Snapcompact entry cannot be serialized.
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
			if (!isArchiveEntry(entry) || entryBytes <= MAX_REPLICATED_PAYLOAD_BYTES) total += entryBytes;
		}
		const stripImages = unserializable || total > WELCOME_IMAGE_STRIP_THRESHOLD;
		let stripped = 0;
		const json: string[] = [];
		const fragments: (string | undefined)[] = [];
		for (const [i, entry] of entries.entries()) {
			let text = raw[i] ?? null;
			let source = entry;
			// `"image` covers image content blocks, `images` arrays, and
			// file-mention `image` fields.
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
			const archive = isArchiveEntry(entry);
			if (archive && text === null) throw new Error("Could not serialize Snapcompact archive");
			const fragment = archive && text !== null && (bytes[i] ?? 0) > MAX_REPLICATED_PAYLOAD_BYTES;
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
		if (stripImages)
			logger.info("collab welcome exceeded size threshold; replaced images with placeholders", { stripped });
		return { json, bytes, fragments };
	}

	/** The welcome and replayed asks precede the lazily drained snapshot chunks. */
	*#welcomeBatch(
		welcome: EncodedFrame,
		entries: { json: string[]; bytes: number[]; fragments: (string | undefined)[] },
		asks: readonly EncodedFrame[],
		release = false,
	): Generator<EncodedFrame | CollabFrame> {
		yield welcome;
		yield* asks;
		yield* this.#snapshotChunks(entries.json, entries.bytes, entries.fragments, release);
	}

	/**
	 * Slice pre-serialized entries into byte-bounded `snapshot-chunk` frames.
	 * Every batch carries at least one entry, and the last batch is tagged
	 * `final: true` so the guest can finalize the replica. An empty snapshot
	 * still emits one `final` chunk so the guest never blocks on a missing
	 * terminator. With `release`, each batch's strings are released once its
	 * frame is built. An entry in `fragments` goes out as ordered
	 * `compaction-fragment` frames in its place between chunks; a snapshot that
	 * ends on one closes with an empty `final` chunk.
	 */
	*#snapshotChunks(
		entries: string[],
		bytes: number[],
		fragments: (string | undefined)[],
		release: boolean,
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
				if (release) entries[i] = "";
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
			if (release) entries.fill("", start, i);
			yield encodeSnapshotChunk(batch, i >= entries.length);
		}
	}
	/**
	 * The size a window entry will have on the wire. A Snapcompact archive is measured as the
	 * JSON `materialize` will produce, frame blobs at their stored size, without reading them;
	 * the shrinker would answer with its placeholder, and a window would take every archive for free.
	 */
	#measureWindowEntry(entry: ReplicatedEntry): number {
		if (!isArchiveEntry(entry)) return Buffer.byteLength(serializeReplicatedEntry(entry).json, "utf8");
		const stringBytes = (text: string): number => {
			let bytes = 2;
			for (let i = 0; i < text.length; i++) {
				const code = text.charCodeAt(i);
				if (code < 0x20) bytes += code === 8 || code === 9 || code === 10 || code === 12 || code === 13 ? 2 : 6;
				else if (code === 34 || code === 92) bytes += 2;
				else if (code < 0x80) bytes++;
				else if (code < 0x800) bytes += 2;
				else if (
					code >= 0xd800 &&
					code <= 0xdbff &&
					i + 1 < text.length &&
					text.charCodeAt(i + 1) >= 0xdc00 &&
					text.charCodeAt(i + 1) <= 0xdfff
				) {
					bytes += 4;
					i++;
				} else if (code >= 0xd800 && code <= 0xdfff) bytes += 6;
				else bytes += 3;
			}
			return bytes;
		};
		const active = new Set<object>();
		const measure = (value: unknown, frames = false): number => {
			if (value === null) return 4;
			if (typeof value === "string") return stringBytes(value);
			if (typeof value === "boolean") return value ? 4 : 5;
			if (typeof value === "number") return Number.isFinite(value) ? String(value).length : 4;
			if (typeof value !== "object") return Infinity;
			if (active.has(value)) return Infinity;
			active.add(value);
			let bytes = 2;
			if (Array.isArray(value)) {
				for (let i = 0; i < value.length; i++) {
					if (i) bytes++;
					const item = value[i];
					bytes +=
						item === undefined || typeof item === "function" || typeof item === "symbol"
							? 4
							: measure(item, frames);
				}
			} else {
				let first = true;
				for (const [key, child] of Object.entries(value)) {
					if (child === undefined || typeof child === "function" || typeof child === "symbol") continue;
					if (!first) bytes++;
					first = false;
					bytes += stringBytes(key) + 1;
					if (frames && key === "data" && typeof child === "string" && isBlobRef(child)) {
						const lazy = this.#ctx.sessionManager.resolveFrameData(child);
						bytes += lazy ? lazy.bytes + 2 : Infinity;
					} else bytes += measure(child, key === "frames");
				}
			}
			active.delete(value);
			return bytes;
		};
		return measure(entry);
	}
	/**
	 * The recent end of the active branch within the guest's budget. A `null`
	 * result falls back to the full snapshot.
	 *
	 * @throws when a Snapcompact archive in the window cannot be resolved or exceeds `budget`.
	 */
	#selectTail(
		maxBytes: number | undefined,
		budget: { remaining: number },
	): { header: SessionHeader; entries: ReplicatedEntry[]; history: HistoryWindow } | null {
		const header = this.#ctx.sessionManager.getHeader();
		if (!header) return null;
		const path = this.#ctx.sessionManager.getBranch().filter(isWireSessionEntry);
		const start = selectTurnWindow(path, path.length, maxBytes, entry => this.#measureWindowEntry(entry));
		return {
			header: copyForReplication(header),
			entries: path
				.slice(start)
				.map(entry => this.#materializeArchive(this.#replicateEntry(copyForReplication(entry)), budget)),
			history: { v: 1, startId: path[start]?.id ?? null, hasEarlier: start > 0 },
		};
	}

	*#entryChunks(
		entries: { json: string[]; bytes: number[]; fragments: (string | undefined)[] },
		frame: (batch: string[], final: boolean) => EncodedFrame,
		fragment: (json: string, entryId: string, bytes: number) => Generator<CollabFrame>,
	): Generator<EncodedFrame | CollabFrame> {
		if (entries.json.length === 0) {
			yield frame([], true);
			return;
		}
		let i = 0;
		while (i < entries.json.length) {
			const fragmentId = entries.fragments[i];
			if (fragmentId !== undefined) {
				yield* fragment(entries.json[i]!, fragmentId, entries.bytes[i]!);
				entries.json[i] = "";
				i++;
				if (i === entries.json.length) yield frame([], true);
				continue;
			}
			const start = i;
			let batchBytes = 0;
			while (i < entries.json.length) {
				if (entries.fragments[i] !== undefined) break;
				const entryBytes = entries.bytes[i] ?? 0;
				if (i > start && batchBytes + entryBytes > SNAPSHOT_CHUNK_BYTES) break;
				batchBytes += entryBytes;
				i++;
			}
			const batch = entries.json.slice(start, i);
			entries.json.fill("", start, i);
			yield frame(batch, i >= entries.json.length);
		}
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
		let serialized: { json: string[]; bytes: number[]; fragments: (string | undefined)[] };
		try {
			start = selectTurnWindow(path, end, budget, entry => this.#measureWindowEntry(entry));
			const archives = { remaining: MAX_COMPACTION_FRAGMENT_BYTES };
			serialized = this.#serializeSnapshotEntries(
				path
					.slice(start, end)
					.map(entry => this.#materializeArchive(this.#replicateEntry(copyForReplication(entry)), archives)),
			);
		} catch {
			return fail("Could not resolve or serialize Snapcompact archive");
		}
		const refusal = this.#fragmentRefusal(
			{ ...peer, compactionFragments: peer.historyCompactionFragments },
			serialized,
		);
		if (refusal) return fail(refusal);
		const retainedBytes = serialized.bytes.reduce((sum, size) => sum + size, 0);
		const startId = start < end ? (path[start]?.id ?? null) : null;
		const hasEarlier = start > 0;
		peer.paging = true;
		if (
			!socket.sendBatch(
				this.#historyFrames(reqId, serialized, startId, hasEarlier, peer),
				fromPeer,
				retainedBytes,
				false,
			)
		) {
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
			yield* this.#entryChunks(
				entries,
				(batch, final) => encodeHistoryChunk(reqId, batch, final, startId, hasEarlier),
				(json, id, bytes) => compactionFragments(json, id, "history", bytes, reqId),
			);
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
		const frame = encodeFrame({
			t: "value",
			reqId,
			offset,
			data: json.slice(offset, end),
			total: json.length,
			final,
		});
		peer.fetches++;
		if (!socket.sendBatch(this.#oneFrame(frame, peer), fromPeer, Buffer.byteLength(frame), false)) {
			peer.fetches--;
			peer.values.delete(key);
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

	/** Hold one of the peer's fetch slots until its frame is sent. */
	*#oneFrame(frame: EncodedFrame, peer: { fetches: number }): Generator<EncodedFrame> {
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
			const invalid = pending.kind === "form" && value !== undefined && pending.validate && !pending.validate(value);
			if (pending.responsePending) {
				// This response did not win; re-pose the request if the winning peer leaves.
				pending.recipients.delete(fromPeer);
				return;
			}
			if (invalid) {
				pending.recipients.delete(fromPeer);
				if (suspended) {
					void this.#settleUiAfterTransition(pending, value, fromPeer, true);
				} else if (this.#socket?.send(pending.frame, fromPeer)) {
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
		const frame: CollabFrame = { t: "ui-request-end", reqId: pending.reqId };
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
		const { reqId } = pending;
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
			const hadWritable = this.#hasEligiblePeers(pending.audience ?? (pending.kind === "form" ? "form" : undefined));
			const holders = new Set(pending.recipients);
			const admitted = this.#sendWritablePeers(pending.frame, holders, pending.audience, pending.kind === "form");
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
				pending.kind === "form" &&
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

	async #handleSnapcompactFrom(reqId: number, entryId: string, fromPeer: number): Promise<void> {
		const peer = this.#peers.get(fromPeer);
		const reply = (error?: string): void => {
			if (this.#peers.get(fromPeer) === peer) {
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
		if (
			typeof entryId !== "string" ||
			!this.#ctx.sessionManager.getBranchView().some(entry => entry.id === entryId)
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
				// Rebuilding resets the transcript's emission ledger.
				this.#ctx.shell.host?.replayHistory({ preserveDock: true });
				this.#ctx.statusLine.refresh();
				this.#scheduleStateBroadcast();
			}
			reply();
		} catch (error) {
			reply(error instanceof Error ? error.message : String(error));
		} finally {
			this.#snapcompactInProgress = false;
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

	#handleRewind(reqId: number, entryId: string, fromPeer: number): void {
		const peer = this.#peers.get(fromPeer);
		// A guest that re-joins under the same peer id is a new peer: a late result or failure
		// of the old request must not reach it.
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

	/** Send a command result, or force a resync when the peer's queue cannot take it: the guest would wait forever. */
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
		void this.#runGuestCommand(
			text,
			peer.name,
			() =>
				this.#commandRuns.get(fromPeer) === run &&
				this.#peers.get(fromPeer) === peer &&
				peer.canWrite &&
				this.#guestActionsReady(),
		)
			.catch((err: unknown): CollabCommandOutcome => ({ error: err instanceof Error ? err.message : String(err) }))
			.then(outcome => {
				if (this.#commandRuns.get(fromPeer) !== run) return;
				this.#commandRuns.delete(fromPeer);
				if (this.#peers.get(fromPeer) !== peer) return;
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
		const owed = this.#unnotified.get(peer);
		// A refused welcome's notice already answers the peer, and a terminal one must not become a resync request.
		if (owed && (owed.t === "bye" || !owed.resync)) {
			if (owed.t === "bye") {
				// The queue just discarded the goodbye along with the rest of the peer's backlog.
				this.#queuedTerminalNotices.delete(peer);
				this.#sendOrRetryNotice(peer, owed);
			}
			return;
		}
		const name = this.#peers.get(peer)?.name;
		this.#peers.delete(peer);
		this.#dropAskRecipient(peer);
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

	/** @returns whether the queue admitted the resync request. */
	#sendResync(peer: number): boolean {
		return this.#sendNotice(peer, { t: "error", message: RESYNC_MESSAGE, resync: true });
	}

	/** @returns whether the queue admitted the notice. */
	#sendNotice(peer: number, frame: HostNotice): boolean {
		if (this.#sendSuppressed(frame)) return false;
		return this.#socket?.send(frame, peer) ?? false;
	}

	/**
	 * Tell a peer the host no longer lists it, and keep telling it until the queue admits the notice. A
	 * `bye` stays recorded after it is queued, so the peer's later frames repeat it instead of earning a resync.
	 */
	#sendOrRetryNotice(peer: number, frame: HostNotice): void {
		if (frame.t === "bye") this.#unnotified.set(peer, frame);
		if (this.#sendNotice(peer, frame)) {
			if (frame.t === "bye") this.#queuedTerminalNotices.add(peer);
			else this.#unnotified.delete(peer);
		} else {
			this.#unnotified.set(peer, frame);
			this.#scheduleResyncRetry();
		}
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
			isCompacting: session.isCompacting,
			isRetrying: session.isRetrying,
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
			continueShortcuts: [...cfgContinueShortcuts.get(this.#ctx.settings)],
		};
	}

	#onEventForState(event: AgentSessionEvent): void {
		if (!STATE_TRIGGER_EVENTS[event.type]) return;
		// A new start supersedes an unsettled end: its own end settles the guest, and the
		// snapshot stays unchanged meanwhile, so polling for the flag to fall would only spin.
		if (event.type === "auto_compaction_start" || event.type === "manual_compaction_start") {
			this.#compactionEndSeen = false;
		} else if (event.type === "auto_compaction_end" || event.type === "manual_compaction_end") {
			this.#compactionEndSeen = true;
		} else if (event.type === "auto_retry_start") {
			this.#retryEndSeen = false;
		} else if (event.type === "auto_retry_end") {
			this.#retryEndSeen = true;
		}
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
				// Mirrors the hub's chat: revive if parked, steer if mid-turn, or hand to an extension agent's receiver.
				if (!this.#guestTrafficAllowed() || !this.#guestActionsReady()) return;
				sendOperatorMessage(agentId, trimmed, {
					lifecycle: AgentLifecycleManager.global(),
					prompt: async (session, body) => {
						if (!this.#guestTrafficAllowed() || !this.#guestActionsReady()) return;
						await session.prompt(body, { streamingBehavior: "steer" });
					},
				}).catch(fail);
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
	async #handleFetchTranscript(
		reqId: number,
		agentId: string,
		fromByte: number,
		atRecordStart: boolean,
		lastFile: TranscriptFileIdentity | undefined,
		fromPeer: number,
	): Promise<void> {
		const reply = (text: string, newSize: number, error?: string, file?: TranscriptFileIdentity) =>
			this.#send({ t: "transcript", reqId, text, newSize, error, file }, fromPeer);
		const ref = AgentRegistry.global().get(agentId);
		if (!ref?.sessionFile || ref.kind === "advisor") {
			reply("", fromByte, "no transcript available");
			return;
		}
		const file = ref.sessionFile;
		try {
			// The size, the identity and the bytes all come from this one open file, whatever lands on the path.
			const handle = await fs.open(file, "r");
			try {
				const stat = await handle.stat({ bigint: true });
				const size = Number(stat.size);
				// Each value is left out where the file system reports none (0).
				const identity: TranscriptFileIdentity = {
					dev: stat.dev > 0n ? String(stat.dev) : undefined,
					ino: stat.ino > 0n ? String(stat.ino) : undefined,
					birthtimeNs: stat.birthtimeNs > 0n ? String(stat.birthtimeNs) : undefined,
				};
				// A full rewrite renames another file over the transcript: a guest that names the file its cursor came
				// from starts over, also where the new file has a record ending at `fromByte`. A value the guest lacks
				// matches only a value the host lacks.
				if (
					lastFile &&
					(lastFile.dev !== identity.dev ||
						lastFile.ino !== identity.ino ||
						lastFile.birthtimeNs !== identity.birthtimeNs)
				) {
					reply("", 0);
					return;
				}
				// A forked agent's file starts with a copy of its parent's history: a read from inside the copy goes on
				// from the record after the fork boundary, which ends in a newline like every record start.
				const boundaryEnd =
					fromByte < size
						? await this.#forkBoundaries.startOf(file, handle, identityKey(identity), size, fromByte)
						: 0;
				const skipsCopy = fromByte < boundaryEnd;
				const from = skipsCopy ? boundaryEnd : fromByte;
				// A guest at a record start gets the byte before `from` read too, to check a record still ends there.
				const lead = (atRecordStart || skipsCopy) && from > 0 && from <= size ? 1 : 0;
				if (lead === 0 && size <= from) {
					reply("", size, undefined, identity);
					return;
				}
				const want = lead + Math.min(size - from, TRANSCRIPT_READ_CAP);
				const buf = Buffer.allocUnsafe(want);
				const { bytesRead } = await handle.read(buf, 0, want, from - lead);
				let slice = buf.subarray(0, bytesRead);
				if (lead > 0) {
					// No record ends there now: the transcript was rewritten, so the guest starts over.
					if (slice[0] !== 0x0a) {
						reply("", 0);
						return;
					}
					slice = slice.subarray(1);
				}
				let reachedEof = from + slice.byteLength >= size;
				// Trim to the last complete JSONL line (at or before `limit`) so no line or UTF-8 char is split.
				const trimToLine = (limit: number): boolean => {
					const lastNewline = limit > 0 ? slice.lastIndexOf(0x0a, limit - 1) : -1;
					if (lastNewline < 0) return false;
					slice = slice.subarray(0, lastNewline + 1);
					reachedEof = false;
					return true;
				};
				if (!reachedEof && !trimToLine(slice.byteLength)) {
					reply("", from, TRANSCRIPT_ENTRY_TOO_LARGE_ERROR);
					return;
				}
				for (;;) {
					const text = slice.toString("utf-8");
					const newSize = reachedEof ? size : from + slice.byteLength;
					const frameBytes = Buffer.byteLength(JSON.stringify({ t: "transcript", reqId, text, newSize }));
					if (frameBytes <= TRANSCRIPT_REPLY_MAX_BYTES) {
						reply(text, newSize, undefined, identity);
						return;
					}
					// Escaping inflated the text past the frame budget: retry with a proportionally smaller slice.
					const limit = Math.floor((slice.byteLength * TRANSCRIPT_REPLY_MAX_BYTES) / frameBytes);
					if (!trimToLine(limit)) {
						reply("", from, TRANSCRIPT_ENTRY_TOO_LARGE_ERROR);
						return;
					}
				}
			} finally {
				await handle.close();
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
			// An observed end whose flag has fallen is sent even when it matches the last broadcast:
			// a start and end inside one window never changed the snapshot, and a guest that saw the
			// start but lost the end has only this settled frame to clear its row.
			const compactionSettled = this.#compactionEndSeen && !state.isCompacting;
			const retrySettled = this.#retryEndSeen && !state.isRetrying;
			const json = JSON.stringify(state);
			if (json !== this.#lastStateJson || compactionSettled || retrySettled) {
				// A dropped `state` is retried and never becomes the dedupe baseline.
				if (!this.#broadcast({ t: "state", state }, true)) {
					this.#scheduleStateBroadcast();
					return;
				}
				this.#lastStateJson = json;
				if (compactionSettled) this.#compactionEndSeen = false;
				if (retrySettled) this.#retryEndSeen = false;
			}
			// The end event can precede its flag falling: poll until the settled snapshot goes out.
			if (this.#compactionEndSeen || this.#retryEndSeen) this.#scheduleStateBroadcast();
		}, STATE_DEBOUNCE_MS);
	}

	#updateStatusSegment(): void {
		this.#ctx.statusLine.setCollabStatus({ role: "host", participantCount: this.#peers.size + 1 });
	}
}
