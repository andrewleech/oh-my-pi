/**
 * Shared wire types for the omp collab live-session protocol.
 *
 * Dependency-free JSON shapes produced by `@oh-my-pi/pi-coding-agent`
 * (`src/collab/protocol.ts` and friends). Browser and test clients import this
 * package instead of depending on the coding-agent runtime; conformance is
 * asserted type-only in `packages/coding-agent/test/collab/web-wire.types.ts`.
 *
 * Unknown entry/event variants arrive over the wire as plain JSON. The unions
 * below cover only the variants this client renders; consumers cast at the
 * JSON boundary and every `switch` keeps a tolerant `default:` branch.
 */

import type { RichTextPart } from "./rich-text";
import type { TspTapeCommand } from "./tsp";

// ═══════════════════════════════════════════════════════════════════════════
// Content blocks
// ═══════════════════════════════════════════════════════════════════════════

export interface TextContent {
	type: "text";
	text: string;
}

export interface ImageContent {
	type: "image";
	/** Base64-encoded image data. */
	data: string;
	/** e.g. "image/png". */
	mimeType: string;
}

export interface ThinkingContent {
	type: "thinking";
	thinking: string;
}

export interface RedactedThinkingContent {
	type: "redactedThinking";
	data: string;
}

export interface ToolCallContent {
	type: "toolCall";
	id: string;
	name: string;
	arguments: Record<string, unknown>;
	intent?: string;
}

export type AssistantContent = TextContent | ThinkingContent | RedactedThinkingContent | ToolCallContent;

export type StopReason = "stop" | "length" | "toolUse" | "error" | "aborted";

export interface WireUsage {
	input: number;
	output: number;
	cacheRead: number;
	cacheWrite: number;
	totalTokens: number;
	cost: { total: number };
}

// ═══════════════════════════════════════════════════════════════════════════
// Messages
// ═══════════════════════════════════════════════════════════════════════════

export interface UserMessage {
	role: "user";
	content: string | (TextContent | ImageContent)[];
	/** Structured prompt parts for display and replay. */
	richText?: readonly RichTextPart[];
	/** True if the message was injected by the system (e.g. auto-continue). */
	synthetic?: boolean;
	/** Unix timestamp in milliseconds. */
	timestamp: number;
}

export interface DeveloperMessage {
	role: "developer";
	content: string | (TextContent | ImageContent)[];
	timestamp: number;
}

export interface AssistantMessage {
	role: "assistant";
	content: AssistantContent[];
	model: string;
	usage: WireUsage;
	stopReason: StopReason;
	errorMessage?: string;
	timestamp: number;
}

export interface ToolResultMessage {
	role: "toolResult";
	toolCallId: string;
	toolName: string;
	content: (TextContent | ImageContent)[];
	details?: unknown;
	isError: boolean;
	timestamp: number;
}

export type WireMessage = UserMessage | DeveloperMessage | AssistantMessage | ToolResultMessage;

// ═══════════════════════════════════════════════════════════════════════════
// Session entries (rendered subset; cast `as SessionEntry` at the JSON
// boundary and skip unknown `type`s in a tolerant `default:`)
// ═══════════════════════════════════════════════════════════════════════════

export interface SessionHeader {
	type: "session";
	id: string;
	title?: string;
	timestamp: string;
	cwd: string;
}

/**
 * A value the host trimmed from an entry before sending it (clipped string or
 * array, stripped image, or the whole entry). The visible placeholder keeps
 * its ordinary type; this record lets a guest fetch the original with
 * `fetch-value`.
 */
export interface CollabElided {
	/** Path into the original entry; `[]` is the whole entry. */
	path: (string | number)[];
	kind: "string" | "array" | "image" | "entry";
	/** UTF-8 bytes of `JSON.stringify` of the original value. */
	bytes: number;
	/** Hex hash of that JSON; the host re-checks it on fetch. */
	hash: string;
	/** Images only. */
	mimeType?: string;
	/**
	 * The value was removed rather than replaced in place: image-only arrays
	 * (`bashExecution.images`, tool `details.images`) can't hold a text
	 * placeholder, because renderers draw every element as an image. Restore
	 * it by inserting at `path`'s index, in ascending index order.
	 */
	removed?: true;
}

export interface EntryBase {
	id: string;
	parentId: string | null;
	timestamp: string;
	/** Present when the host trimmed part of this entry for the wire. */
	collabElided?: CollabElided[];
}

export interface MessageEntry extends EntryBase {
	type: "message";
	message: WireMessage;
}

export interface CustomMessageEntry extends EntryBase {
	type: "custom_message";
	customType: string;
	content: string | (TextContent | ImageContent)[];
	details?: unknown;
	display: boolean;
	/** Identifies user-authored skill prompts without exposing runtime message types. */
	attribution?: "user" | "agent";
}

/** Bookkeeping in raw subagent transcripts; not broadcast as live collab entries. */
export interface CustomEntry extends EntryBase {
	type: "custom";
	customType: string;
	data?: unknown;
}

export interface CompactionEntry extends EntryBase {
	type: "compaction";
	summary: string;
	shortSummary?: string;
	firstKeptEntryId: string;
	tokensBefore: number;
	tokensAfter?: number;
	method?: string;
	warning?: string;
}

export interface BranchSummaryEntry extends EntryBase {
	type: "branch_summary";
	fromId: string;
	summary: string;
}

export interface ModelChangeEntry extends EntryBase {
	type: "model_change";
	/** Model in "provider/modelId" format. */
	model: string;
	role?: string;
}

export interface ThinkingLevelChangeEntry extends EntryBase {
	type: "thinking_level_change";
	thinkingLevel?: string | null;
}

export type SessionEntry =
	| MessageEntry
	| CustomMessageEntry
	| CustomEntry
	| CompactionEntry
	| BranchSummaryEntry
	| ModelChangeEntry
	| ThinkingLevelChangeEntry;

/** customType of collab guest prompts injected on the host. */
export const COLLAB_PROMPT_MESSAGE_TYPE = "collab-prompt";

/** `customType` of the entry a guest receives in place of one too large to replicate. */
export const COLLAB_ENTRY_OMITTED_CUSTOM_TYPE = "collab-entry-too-large";

/** `details` shape of `custom_message` entries with `customType === "collab-prompt"`. */
export interface CollabPromptDetails {
	from?: string;
}

// ═══════════════════════════════════════════════════════════════════════════
// Events (handled subset)
// ═══════════════════════════════════════════════════════════════════════════

export type AgentEvent =
	| { type: "agent_start" }
	| { type: "agent_end" }
	| { type: "turn_start" }
	| { type: "turn_end" }
	| { type: "message_start"; message: WireMessage }
	/** Carries the FULL accumulating partial message — no delta tracking needed. */
	| { type: "message_update"; message: WireMessage }
	| { type: "message_end"; message: WireMessage }
	| { type: "tool_execution_start"; toolCallId: string; toolName: string; args: unknown; intent?: string }
	| { type: "tool_execution_update"; toolCallId: string; toolName: string; args: unknown; partialResult: unknown }
	| { type: "tool_execution_end"; toolCallId: string; toolName: string; result: unknown; isError?: boolean }
	| { type: "notice"; level: "info" | "warning" | "error"; message: string; source?: string }
	| { type: "auto_compaction_start"; reason: string; action: string }
	| {
			type: "auto_compaction_end";
			action?: string;
			result?: Pick<CompactionEntry, "summary" | "firstKeptEntryId" | "tokensBefore"> & { details?: unknown };
			aborted: boolean;
			willRetry: boolean;
			errorMessage?: string;
			skipped?: boolean;
	  }
	| { type: "auto_retry_start"; attempt: number; maxAttempts: number; delayMs: number; errorMessage: string }
	| { type: "auto_retry_end"; success: boolean; attempt: number; finalError?: string }
	| { type: "thinking_level_changed"; thinkingLevel?: string };

// ═══════════════════════════════════════════════════════════════════════════
// State & agents
// ═══════════════════════════════════════════════════════════════════════════

export interface WireModel {
	id: string;
	name: string;
	provider: string;
	contextWindow: number | null;
}

export interface ContextUsage {
	tokens: number | null;
	contextWindow: number | null;
	percent: number | null;
}

export interface Participant {
	name: string;
	role: "host" | "guest";
	/** True when the guest joined through a read-only (view) link. */
	readOnly?: boolean;
}

/** Debounced footer snapshot broadcast by the host. */
export interface SessionState {
	isStreaming: boolean;
	queuedMessageCount: number;
	sessionName?: string;
	/** Host cwd — display only; the guest never chdirs. */
	cwd: string;
	model?: WireModel;
	thinkingLevel?: string;
	contextUsage?: ContextUsage;
	participants: Participant[];
	isAborting?: boolean;
	/** Texts that, submitted alone, resume the agent instead of prompting; absent from hosts that predate it (`.` and `c`). */
	continueShortcuts?: string[];
	/** Whether the host is currently running compaction; absent from hosts that predate it. */
	isCompacting?: boolean;
	/** Whether the host currently has an auto-retry in progress (backoff or retried request); absent from hosts that predate it. */
	isRetrying?: boolean;
}

export interface AgentSnapshot {
	id: string;
	displayName: string;
	kind: "main" | "sub";
	parentId?: string;
	status: "running" | "idle" | "parked" | "aborted";
	/** Whether the host has a transcript file for this agent (gates remote transcript fetch). */
	hasSessionFile: boolean;
	createdAt: number;
	lastActivity: number;
}

// ═══════════════════════════════════════════════════════════════════════════
// Bus payloads (task subagent lifecycle/progress channels)
// ═══════════════════════════════════════════════════════════════════════════

export interface AgentProgress {
	index: number;
	id: string;
	agent: string;
	status: "pending" | "running" | "completed" | "failed" | "aborted";
	task: string;
	description?: string;
	lastIntent?: string;
	currentTool?: string;
	currentToolArgs?: string;
	/** Argument key selected for the display preview, when known. */
	currentToolArgsKey?: string;
	/** Intent the model attached to the current call; undefined when that call carried none. */
	currentToolIntent?: string;
	currentToolStartMs?: number;
	/** Slowest finished and oldest running bash invocations, for the Work Tape's highlight. */
	currentToolCommands?: TspTapeCommand[];
	recentTools: {
		tool: string;
		args: string;
		argsKey?: string;
		intent?: string;
		isError?: boolean;
		/** Lines an edit call added and removed, by its diff; absent for other calls and failed ones. */
		added?: number;
		removed?: number;
		/** Long-running bash invocation selected from the finished call's trace. */
		commands?: TspTapeCommand[];
		endMs: number;
	}[];
	recentOutput: string[];
	toolCount: number;
	/** Count of assistant requests (assistant message_end events) across the run. Drives the soft request budget guard. */
	requests: number;
	/** Cumulative input + output + cacheWrite tokens across all turns. Excludes cacheRead (re-reads cached context every turn, making cumulative sum misleading). */
	tokens: number;
	/**
	 * Current per-turn occupied context: the latest assistant message's
	 * provider-reported `usage.contextTokens` when present, else its billable
	 * `totalTokens` minus orchestration tokens (the same accounting session
	 * compaction uses). This is the number to compare against `contextWindow` —
	 * what compaction decides on, what the user typically reads as "how full
	 * is the context". Distinct from `tokens`, which is a lifetime
	 * billing-volume counter.
	 */
	contextTokens?: number;
	/** Model's context window in tokens, when known. Lets the UI render `<curr>/<window>` gauges. */
	contextWindow?: number;
	/** Cumulative billing cost in USD, accumulated incrementally from message_end events. */
	cost: number;
	durationMs: number;
	/** Resolved model display string in the form `<provider>/<id>`, optionally suffixed with `:<thinkingLevel>` when the level was set explicitly. Undefined when the model could not be resolved. */
	resolvedModel?: string;
}

export interface SubagentProgressPayload {
	index: number;
	agent: string;
	task: string;
	parentToolCallId?: string;
	assignment?: string;
	progress: AgentProgress;
	sessionFile?: string;
}

export interface SubagentLifecyclePayload {
	id: string;
	agent: string;
	description?: string;
	status: "started" | "completed" | "failed" | "aborted";
	sessionFile?: string;
	parentToolCallId?: string;
	index: number;
}

// ═══════════════════════════════════════════════════════════════════════════
// Frames (JSON inside the AES-GCM seal)
// ═══════════════════════════════════════════════════════════════════════════

export type CollabUiSelectItem = string | { label: string; description?: string };

export type CollabFormField = string | { checked: number[]; other?: string };
export type CollabFormResponse = { fields: CollabFormField[] };
export type CollabUiResponseValue = string | CollabFormResponse | undefined;

export type CollabUiRequestDraft =
	| {
			kind: "select";
			title: string;
			options: CollabUiSelectItem[];
			initialIndex?: number;
			selectionMarker?: "radio" | "checkbox";
			checkedIndices?: number[];
			markableCount?: number;
			helpText?: string;
			/** The select asks for a permission (a tool approval, a settings change), not an answer. */
			approval?: boolean;
	  }
	| {
			kind: "editor";
			title: string;
			prefill?: string;
	  }
	| {
			kind: "form";
			title: string;
			html: string;
	  };

export type CollabUiRequest = CollabUiRequestDraft & { reqId: number };

/**
 * The file a host read a transcript from, as decimal strings of its exact `stat` values. A full
 * rewrite renames a new file over the transcript's path, so the identity changes; an append keeps it.
 * A value the host's file system does not report is left out.
 */
export interface TranscriptFileIdentity {
	dev?: string;
	ino?: string;
	/** Birth time in nanoseconds since the epoch. */
	birthtimeNs?: string;
}

export const COMPACTION_FRAGMENT_CHARS = 64 * 1024;
export const MAX_COMPACTION_FRAGMENT_BYTES = 256 * 1024 * 1024;

export interface CompactionFragment {
	t: "compaction-fragment";
	transferId: string;
	scope: "snapshot" | "live" | "history";
	/** Required for history fragments, absent for other scopes. */
	reqId?: number;
	entryId: string;
	part: number;
	parts: number;
	byteLength: number;
	data: string;
}

/** Reassembles interleaved ordered compaction transfers. */
export class CompactionFragmentAssembler {
	#transfers = new Map<string, { frame: CompactionFragment; chunks: string[]; length: number; reserved: number }>();
	#reservedBytes = 0;

	get pending(): boolean {
		return this.#transfers.size > 0;
	}

	reset(): void {
		this.#transfers.clear();
		this.#reservedBytes = 0;
	}

	discard(transferId: string): void {
		const transfer = this.#transfers.get(transferId);
		if (!transfer) return;
		this.#reservedBytes -= transfer.reserved;
		this.#transfers.delete(transferId);
	}

	accept(frame: CompactionFragment): SessionEntry | undefined {
		try {
			if (
				frame.t !== "compaction-fragment" ||
				typeof frame.transferId !== "string" ||
				!frame.transferId ||
				frame.transferId.length > 256 ||
				typeof frame.entryId !== "string" ||
				!frame.entryId ||
				frame.entryId.length > 256 ||
				(frame.scope !== "snapshot" && frame.scope !== "live" && frame.scope !== "history") ||
				(frame.scope === "history"
					? !Number.isSafeInteger(frame.reqId) || frame.reqId! < 0
					: frame.reqId !== undefined) ||
				!Number.isSafeInteger(frame.part) ||
				!Number.isSafeInteger(frame.parts) ||
				!Number.isSafeInteger(frame.byteLength) ||
				frame.byteLength <= 0 ||
				frame.byteLength > MAX_COMPACTION_FRAGMENT_BYTES ||
				frame.parts < 1 ||
				frame.parts > Math.ceil(MAX_COMPACTION_FRAGMENT_BYTES / COMPACTION_FRAGMENT_CHARS) ||
				frame.part < 0 ||
				frame.part >= frame.parts ||
				typeof frame.data !== "string" ||
				frame.data.length === 0 ||
				frame.data.length > COMPACTION_FRAGMENT_CHARS ||
				(frame.part < frame.parts - 1 && frame.data.length !== COMPACTION_FRAGMENT_CHARS)
			)
				throw new Error("Invalid compaction fragment");
			let transfer = this.#transfers.get(frame.transferId);
			if (!transfer) {
				if (frame.part !== 0) throw new Error("Missing compaction fragment");
				const reserved = Math.min(frame.byteLength, frame.parts * COMPACTION_FRAGMENT_CHARS) * 2;
				if (
					this.#transfers.size >= 128 ||
					this.#reservedBytes + reserved > 2 * MAX_COMPACTION_FRAGMENT_BYTES + 128 * 2 * COMPACTION_FRAGMENT_CHARS
				)
					throw new Error("Compaction transfers exceed memory limit");
				transfer = { frame, chunks: [], length: 0, reserved };
				this.#transfers.set(frame.transferId, transfer);
				this.#reservedBytes += reserved;
			} else if (
				frame.scope !== transfer.frame.scope ||
				frame.reqId !== transfer.frame.reqId ||
				frame.entryId !== transfer.frame.entryId ||
				frame.parts !== transfer.frame.parts ||
				frame.byteLength !== transfer.frame.byteLength ||
				frame.part !== transfer.chunks.length
			)
				throw new Error("Unexpected compaction fragment");
			transfer.length += frame.data.length;
			if (transfer.length > frame.byteLength) throw new Error("Compaction fragment exceeds declared length");
			transfer.chunks.push(frame.data);
			if (frame.part !== frame.parts - 1) return undefined;
			const json = transfer.chunks.join("");
			if (new TextEncoder().encode(json).byteLength !== frame.byteLength)
				throw new Error("Invalid compaction length");
			const entry: unknown = JSON.parse(json);
			if (
				!entry ||
				typeof entry !== "object" ||
				!("type" in entry) ||
				entry.type !== "compaction" ||
				!("id" in entry) ||
				entry.id !== frame.entryId
			)
				throw new Error("Invalid compaction entry");
			this.#transfers.delete(frame.transferId);
			this.#reservedBytes -= transfer.reserved;
			return entry as SessionEntry;
		} catch (error) {
			this.reset();
			throw error;
		}
	}
}

/** Where a guest-runnable slash command is defined on the host. */
export type CollabCommandSource = "builtin" | "skill" | "extension" | "custom" | "mcp_prompt" | "file";

/** A slash command the host runs for writable guests, advertised by the `commands` frame. */
export interface CollabCommand {
	/** Name without the leading slash, e.g. `compact` or `skill:review`. */
	name: string;
	aliases?: string[];
	description?: string;
	/** Argument hint, e.g. `[model]`. */
	hint?: string;
	subcommands?: { name: string; description?: string; usage?: string }[];
	source: CollabCommandSource;
}

export type GuestFrame =
	| {
			t: "hello";
			proto: number;
			name: string;
			compactionFragments?: true;
			/** Supports compaction fragments in history pages. */
			historyCompactionFragments?: true;
			/**
			 * base64url write token proving full-link possession; absent for
			 * read-only (view) links. The host marks peers without a valid token
			 * read-only and rejects their mutating frames.
			 */
			writeToken?: string;
			/**
			 * Ask for only the recent end of the active branch. Hosts that don't
			 * support it ignore the field and send the full snapshot; hosts that do
			 * answer with `welcome.history`.
			 */
			snapshot?: TailSnapshotRequest;
			capabilities?: string[];
	  }
	/** `followUp`: wait for the running turn to finish instead of steering it (the TUI's Ctrl+Enter). */
	| { t: "prompt"; text: string; images?: ImageContent[]; followUp?: true }
	/**
	 * Starts an independent subagent from a snapshot of the session. `reqId` is a positive integer the
	 * guest picks, unique per connection; the host answers it with exactly one `side-request-result`.
	 * Full-control peers only, and only when `welcome.sideRequests` was advertised.
	 */
	| { t: "side-request"; reqId: number; text: string; images?: ImageContent[] }
	| { t: "ui-response"; reqId: number; value?: CollabUiResponseValue }
	/**
	 * Run a slash command on the host; `text` starts with `/`. Sent only after
	 * the host advertised `commands`, answered by `command-result` with the same `reqId`.
	 */
	| { t: "command"; reqId: number; text: string }
	| { t: "abort" }
	/** The `.`/`c` continue shortcut: resume the agent, interrupting a running turn first. */
	| { t: "resume" }
	/** Empty Enter: interrupt a run that has queued input and continue it with that input. */
	| { t: "deliver-queue" }
	| { t: "agent-cmd"; cmd: "chat" | "kill" | "revive"; agentId: string; text?: string }
	/**
	 * `file`: the identity an earlier `transcript` reply named, sent with each read that continues from
	 * it. When the transcript is now another file, the host answers `text: ""`, `newSize: 0`.
	 * `atRecordStart`: a whole record the guest read ends right before `fromByte`. The host answers the
	 * same way when none ends there any more (the transcript was rewritten).
	 */
	| {
			t: "fetch-transcript";
			reqId: number;
			agentId: string;
			fromByte: number;
			atRecordStart?: true;
			file?: TranscriptFileIdentity;
	  }
	| { t: "rewind"; reqId: number; entryId: string }
	| { t: "fork"; reqId: number; entryId: string; name: string }
	| { t: "fetch-history"; reqId: number; before: string; maxBytes?: number }
	| { t: "fetch-value"; reqId: number; entryId: string; path: (string | number)[]; hash: string; offset: number }
	| { t: "snapcompact-from"; reqId: number; entryId: string };

export interface TailSnapshotRequest {
	mode: "tail";
	maxBytes?: number;
}

export interface HistoryWindow {
	v: 1;
	startId: string | null;
	hasEarlier: boolean;
}

/** EventBus channels mirrored to guests (task subagent traffic only). */
export type BusChannel = "task:subagent:progress" | "task:subagent:lifecycle";

export type HostFrame =
	| {
			t: "welcome";
			proto: number;
			header: SessionHeader;
			state: SessionState;
			agents: AgentSnapshot[];
			/**
			 * Total logical entries in the snapshot, including compaction entries
			 * delivered across multiple `compaction-fragment` frames. Guests stay
			 * in the loading phase until they have accumulated all of them (or a
			 * chunk arrives with `final: true`).
			 */
			entryCount: number;
			/** True when this peer joined through a read-only (view) link. */
			readOnly?: boolean;
			/** Host leaf within the entries sent to this guest. */
			leafId?: string | null;
			/** Guest tree navigation is available on writable links. */
			rewind?: true;
			/**
			 * Present only when the host honoured `hello.snapshot`: the chunks
			 * that follow are the tail of the active branch, and `fetch-history`
			 * and `fetch-value` are available.
			 */
			history?: HistoryWindow;
			/** The host accepts snapcompact requests from this peer. */
			snapcompactFrom?: true;
			/** True when the host accepts `side-request` frames from this (full-control) peer. Absent on read-only peers and older hosts. */
			sideRequests?: true;
	  }
	/**
	 * Targeted snapshot fragment delivered after `welcome`. Hosts split the
	 * transcript into chunks bounded by byte size so a multi-MB session is not
	 * forced through one giant frame the relay may stall on. The last chunk
	 * carries `final: true`; guests finalize the replica on that frame. Live
	 * frames may arrive between the chunks: they follow the snapshot, and
	 * guests apply them on top of it once it is complete.
	 */
	| CompactionFragment
	| { t: "snapshot-chunk"; entries: SessionEntry[]; final: boolean }
	| { t: "entry"; entry: SessionEntry }
	| { t: "event"; event: AgentEvent }
	| { t: "state"; state: SessionState }
	/** Mirrored EventBus traffic (task subagent lifecycle/progress channels only). */
	| { t: "bus"; channel: BusChannel; data: unknown }
	| { t: "agents"; agents: AgentSnapshot[] }
	/**
	 * Slash commands a writable guest may send as `command` frames, re-sent when
	 * the set changes. Extends protocol 3 without a bump: old guests ignore it,
	 * and guests send `command` only to a host that advertised this.
	 */
	| { t: "commands"; commands: CollabCommand[] }
	/**
	 * Final reply to `command`: the command's text `output` (possibly truncated)
	 * or an `error`. A command that hands a prompt to the agent answers once the
	 * prompt is dispatched, not when the turn ends.
	 */
	| { t: "command-result"; reqId: number; output?: string; error?: string }
	| { t: "ui-request"; request: CollabUiRequest }
	| { t: "ui-request-end"; reqId: number }
	/** A host-side move to a different active branch. */
	| { t: "leaf"; leafId: string | null }
	| {
			t: "rewind-result";
			reqId: number;
			draft?: string;
			images?: ImageContent[];
			replaceDraft?: boolean;
			error?: string;
	  }
	| { t: "fork-result"; reqId: number; error?: string }
	/**
	 * Targeted reply to fetch-transcript; `text` is decoded JSONL from `fromByte`, `newSize` the next offset base.
	 * `file`: the identity of the file read, absent on an error or a start-over.
	 */
	| { t: "transcript"; reqId: number; text: string; newSize: number; error?: string; file?: TranscriptFileIdentity }
	| {
			t: "history";
			reqId: number;
			entries: SessionEntry[];
			final: boolean;
			startId?: string | null;
			hasEarlier?: boolean;
			error?: string;
	  }
	| { t: "value"; reqId: number; offset: number; data: string; total: number; final: boolean; error?: string }
	| { t: "snapcompact-from-result"; reqId: number; error?: string }
	/** Targeted reply to the `side-request` with the same `reqId`: the registered child's id, or why none started. Never broadcast. */
	| { t: "side-request-result"; reqId: number; ok: true; agentId: string }
	| { t: "side-request-result"; reqId: number; ok: false; message: string }
	| { t: "bye"; reason: string }
	/** `resync`: the host no longer counts this guest as joined; the guest should send `hello` again. */
	| { t: "error"; message: string; resync?: true };

export type WireFrame = GuestFrame | HostFrame;

/**
 * Wire protocol version carried in `hello`; the host rejects mismatches.
 *
 * - `1` (legacy): `welcome` carried the full `entries` array inline.
 * - `2`: `welcome` carries only metadata (header/state/agents/entryCount);
 *   transcript entries follow in `snapshot-chunk` frames, so multi-MB
 *   sessions are not gated on a single welcome frame fitting under the
 *   guest's first-welcome timeout.
 * - `3`: host asks guests through `ui-request`/`ui-request-end` host frames
 *   answered by the `ui-response` guest frame. Guests that predate the
 *   grammar would silently drop `ui-request` (asks hang forever on the
 *   host), so they must be rejected at hello.
 * - `4`: hosts send live frames between a joining guest's `snapshot-chunk`
 *   frames instead of holding them until the snapshot ends. Guests that
 *   predate this drop them and would miss entries, so they must be rejected
 *   at hello.
 *
 * Tail-first snapshots (`hello.snapshot`, `welcome.history`, `fetch-history`,
 * `fetch-value`, `collabElided`) need no version of their own: every field
 * is optional, old hosts ignore the request and old guests the extra fields,
 * and a guest uses the new frames only after `welcome.history` says it may.
 */
export const COLLAB_PROTO = 4;

/**
 * Older versions a guest falls back to when a host refuses its hello. Version
 * 4 only changes what hosts send: a v3 host never sends live frames between
 * snapshot chunks, and v4 adds no guest frame, so a v4 guest is correct
 * against a v3 host when it says v3. Hosts still accept only
 * {@link COLLAB_PROTO}.
 */
export const COLLAB_PROTO_GUEST_COMPAT: readonly number[] = [3];

/**
 * The version to send a second hello with after a host refused a hello of
 * version `sent` with `message`, or undefined to surface the refusal. Only a
 * hello of {@link COLLAB_PROTO} falls back, so a guest retries at most once.
 */
export function collabProtoFallback(message: string, sent: number): number | undefined {
	if (sent !== COLLAB_PROTO) return undefined;
	const match = /^protocol mismatch: host speaks v(\d+), guest sent v\d+/.exec(message);
	const host = match ? Number(match[1]) : undefined;
	return host !== undefined && COLLAB_PROTO_GUEST_COMPAT.includes(host) ? host : undefined;
}

/** Parameter key used for intent tracing (e.g. prompt explanation/reasoning) */
export const INTENT_FIELD = "i";

/** Activity label before the first colon-space in a tool intent; preserves bare labels and embedded URL or file:line references. */
export function toolIntentLabel(intent: string): string {
	const separator = intent.search(/:(?=\s|$)/);
	return separator > 0 ? intent.slice(0, separator).trim() || intent : intent;
}

// ═══════════════════════════════════════════════════════════════════════════
// Envelope & link constants
// ═══════════════════════════════════════════════════════════════════════════

/** Plaintext envelope prefix: `[4B uint32 BE peerId][sealed payload]`. */
export const ENVELOPE_HEADER_LENGTH = 4;

/**
 * Prefix `sealed` with its envelope header. Host→relay: peerId 0 broadcasts to
 * all guests, peerId N targets guest N. Guest→relay: always 0; the relay
 * rewrites it to the sender's id.
 */
export function packEnvelope(peerId: number, sealed: Uint8Array): Uint8Array<ArrayBuffer> {
	const out = new Uint8Array(ENVELOPE_HEADER_LENGTH + sealed.byteLength);
	new DataView(out.buffer).setUint32(0, peerId, false);
	out.set(sealed, ENVELOPE_HEADER_LENGTH);
	return out;
}

/** Split an envelope into its peerId and sealed payload; `null` when shorter than the header. */
export function unpackEnvelope(data: Uint8Array): { peerId: number; payload: Uint8Array } | null {
	if (data.byteLength < ENVELOPE_HEADER_LENGTH) return null;
	const peerId = new DataView(data.buffer, data.byteOffset, ENVELOPE_HEADER_LENGTH).getUint32(0, false);
	return { peerId, payload: data.subarray(ENVELOPE_HEADER_LENGTH) };
}

/** Rewrite the peerId in place without copying the payload. */
export function rewriteEnvelopePeer(data: Uint8Array, peerId: number): void {
	new DataView(data.buffer, data.byteOffset, ENVELOPE_HEADER_LENGTH).setUint32(0, peerId, false);
}

export const ROOM_ID_BYTES = 16;

/** AES-256-GCM room key; the seal key for every collab frame. */
export const ROOM_KEY_BYTES = 32;

/**
 * Random write token appended to the room key in full links
 * (`base64url(key ∥ token)`); view links carry the bare key. Possession
 * proves prompt/abort/agent-cmd capability to the host.
 */
export const WRITE_TOKEN_BYTES = 16;

/**
 * Each automatic rejoin costs the host a full snapshot, and a guest on a link
 * too slow for the session is shed again after every one. Past the cap the
 * guest stops rejoining on its own and leaves the decision to the user.
 */
export const MAX_AUTO_REJOINS = 3;
export const AUTO_REJOIN_WINDOW_MS = 5 * 60_000;

/** Records an automatic rejoin in {@link history} if the window has room for one. */
export function takeAutoRejoin(history: number[], now = Date.now()): boolean {
	while (history.length > 0 && now - history[0]! >= AUTO_REJOIN_WINDOW_MS) history.shift();
	if (history.length >= MAX_AUTO_REJOINS) return false;
	history.push(now);
	return true;
}

/** Default public relay; bare `<roomId>.<key>` links resolve against it. */
export const DEFAULT_RELAY_URL = "wss://my.omp.sh";

/** Default share viewer/upload base; `/share` links resolve against `<base>/<id>#<key>`. */
export const DEFAULT_SHARE_URL = "https://my.omp.sh/s";

export interface ParsedCollabLink {
	/** wss://host[:port]/r/<roomId> — no query, no fragment. */
	wsUrl: string;
	roomId: string;
	key: Uint8Array;
	/** Write token from a full link; absent for read-only (view) links. */
	writeToken?: Uint8Array;
}

const ROOM_PATH_RE = /^\/r\/([A-Za-z0-9_-]{10,64})(?:\.([A-Za-z0-9_-]+))?$/;
const BARE_LINK_RE = /^([A-Za-z0-9_-]{10,64})[#.]([A-Za-z0-9_-]+)$/;
const B64URL_RE = /^[A-Za-z0-9_-]+$/;
const LOCAL_HOSTNAMES: Record<string, true> = { localhost: true, "127.0.0.1": true, "::1": true, "[::1]": true };

/** Hosts a relay or web URL may target over plain ws:// / http://. */
export function isLocalRelayHostname(hostname: string): boolean {
	return LOCAL_HOSTNAMES[hostname] === true;
}

/** Unpadded base64url through btoa, so browsers and Bun share one codec. */
export function encodeBase64Url(bytes: Uint8Array): string {
	let binary = "";
	for (const byte of bytes) binary += String.fromCharCode(byte);
	return btoa(binary).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
}

/** Bytes of unpadded base64url text, or `null` when it is not base64url. */
export function decodeBase64Url(text: string): Uint8Array | null {
	if (!B64URL_RE.test(text)) return null;
	const base64 = text.replaceAll("-", "+").replaceAll("_", "/");
	const padded = base64.length % 4 === 0 ? base64 : base64 + "=".repeat(4 - (base64.length % 4));
	let binary: string;
	try {
		binary = atob(padded);
	} catch {
		return null;
	}
	const out = new Uint8Array(binary.length);
	for (let i = 0; i < binary.length; i++) out[i] = binary.charCodeAt(i);
	return out;
}

/** A fresh room id: `ROOM_ID_BYTES` random bytes as unpadded base64url. */
export function generateRoomId(): string {
	const bytes = new Uint8Array(ROOM_ID_BYTES);
	crypto.getRandomValues(bytes);
	return encodeBase64Url(bytes);
}

/** Normalize a relay base URL (ws/wss/http/https) into a ws/wss origin, or an error. */
export function normalizeRelayOrigin(relayUrl: string): { origin: string } | { error: string } {
	let url: URL;
	try {
		url = new URL(relayUrl);
	} catch {
		return { error: `Invalid relay URL: ${relayUrl}` };
	}
	let scheme: string;
	switch (url.protocol) {
		case "wss:":
		case "https:":
			scheme = "wss:";
			break;
		case "ws:":
		case "http:":
			scheme = "ws:";
			break;
		default:
			return { error: `Unsupported relay URL scheme: ${url.protocol}` };
	}
	if (scheme === "ws:" && !isLocalRelayHostname(url.hostname)) {
		return { error: "relay link must be wss:// (plain ws:// is only allowed for localhost)" };
	}
	const port = url.port ? `:${url.port}` : "";
	return { origin: `${scheme}//${url.hostname}${port}` };
}

/**
 * Render the shareable link. Compact forms: the default relay collapses to
 * `<roomId>.<key>`, other wss relays drop the scheme (`host[:port]/r/…`);
 * only localhost ws:// links keep their full URL so parsing cannot
 * mis-infer wss.
 *
 * The room secret is dot-joined (`<roomId>.<key>`) rather than `#`-joined:
 * RFC 3986 forbids a raw `#` inside a fragment, so strict URL stacks (macOS
 * Foundation behind terminal click-to-open) percent-encode a second `#` to
 * `%23` and break the link. Parsers still accept the legacy `#` form and the
 * mangled `%23` form.
 *
 * Full links append the write token to the key
 * (`base64url(key ∥ writeToken)`); read-only (view) links carry the bare
 * 32-byte key, which is also the pre-token link format.
 */
export function formatCollabLink(relayUrl: string, roomId: string, key: Uint8Array, writeToken?: Uint8Array): string {
	const normalized = normalizeRelayOrigin(relayUrl);
	if ("error" in normalized) throw new Error(normalized.error);
	let secret = key;
	if (writeToken) {
		secret = new Uint8Array(key.byteLength + writeToken.byteLength);
		secret.set(key, 0);
		secret.set(writeToken, key.byteLength);
	}
	const keyText = encodeBase64Url(secret);
	if (normalized.origin === DEFAULT_RELAY_URL) return `${roomId}.${keyText}`;
	const compact = normalized.origin.startsWith("wss://")
		? normalized.origin.slice("wss://".length)
		: normalized.origin;
	return `${compact}/r/${roomId}.${keyText}`;
}

/**
 * Parse any link form {@link formatCollabLink} produces, plus the legacy `#`-joined
 * and `%23`-mangled forms and http(s) deep links carrying a collab link in the
 * fragment. Returns the relay URL, room id, key and optional write token, or
 * `{ error }` describing why the link is not usable.
 */
export function parseCollabLink(link: string): ParsedCollabLink | { error: string } {
	// Lenient input: terminals that open OSC 8 links through strict URL stacks
	// (macOS Foundation) percent-encode the legacy second `#` to `%23`.
	let text = link.trim().replace(/%23/gi, "#");
	// Bare `<roomId>.<key>` (legacy `<roomId>#<key>`) → default relay.
	const bare = BARE_LINK_RE.exec(text);
	if (bare) text = `${DEFAULT_RELAY_URL}/r/${bare[1]}.${bare[2]}`;
	// Scheme-less `host[:port]/r/…` → wss.
	else if (!text.includes("://")) text = `wss://${text}`;
	let url: URL;
	try {
		url = new URL(text);
	} catch {
		return { error: `Invalid collab link: ${link}` };
	}
	if ((url.protocol === "http:" || url.protocol === "https:") && url.hash) {
		const inner = url.hash.startsWith("#") ? url.hash.slice(1) : url.hash;
		const parsed = parseCollabLink(inner);
		if (!("error" in parsed)) return parsed;
	}
	const normalized = normalizeRelayOrigin(url.origin);
	if ("error" in normalized) return normalized;
	const match = ROOM_PATH_RE.exec(url.pathname);
	if (!match) {
		// Non-http(s) deep links may also carry a complete collab link in the
		// fragment. http(s) links are handled once above so invalid fragments
		// fall through to direct relay validation instead of double-recursing.
		const inner = url.hash.startsWith("#") ? url.hash.slice(1) : url.hash;
		if (inner && url.protocol !== "http:" && url.protocol !== "https:") return parseCollabLink(inner);
		return { error: "Collab link must contain a /r/<roomId> path" };
	}
	const roomId = match[1]!;
	// Key rides dot-joined in the path (`/r/<roomId>.<key>`); legacy links
	// carry it in the fragment (`/r/<roomId>#<key>`).
	const fragment = match[2] ?? (url.hash.startsWith("#") ? url.hash.slice(1) : url.hash);
	if (!fragment) {
		return { error: "Collab link is missing the <key> part" };
	}
	const secret = decodeBase64Url(fragment);
	if (!secret || (secret.byteLength !== ROOM_KEY_BYTES && secret.byteLength !== ROOM_KEY_BYTES + WRITE_TOKEN_BYTES)) {
		return { error: "Collab link key must be 32 (view) or 48 (full) base64url bytes" };
	}
	const key = secret.subarray(0, ROOM_KEY_BYTES);
	const writeToken = secret.byteLength > ROOM_KEY_BYTES ? secret.subarray(ROOM_KEY_BYTES) : undefined;
	return { wsUrl: `${normalized.origin}/r/${roomId}`, roomId, key, writeToken };
}

// ═══════════════════════════════════════════════════════════════════════════
// Relay control messages (TEXT JSON, unencrypted, no session data)
// ═══════════════════════════════════════════════════════════════════════════

/** Relay → host control message. */
export type RelayControlToHost = { t: "peer-joined" | "peer-left"; peer: number };
/** Relay → guest control message. */
export type RelayControlToGuest = { t: "room-closed" };
export type RelayControlMessage = RelayControlToHost | RelayControlToGuest;

export * from "./rich-text";
export * from "./shell-trace";
export * from "./shell-viz";
export * from "./spotlight";
export * from "./stream";
export * from "./tsp";
