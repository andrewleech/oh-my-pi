import {
	COLLAB_ENTRY_OMITTED_CUSTOM_TYPE,
	type AssistantMessage,
	type CollabElided,
	type ImageContent,
	type SessionEntry,
	type TextContent,
	type ToolResultMessage,
} from "@oh-my-pi/pi-wire";
import { COLLAB_PROMPT_MESSAGE_TYPE } from "@oh-my-pi/pi-wire";
import type {
	KeyboardEvent as ReactKeyboardEvent,
	MouseEvent as ReactMouseEvent,
	PointerEvent as ReactPointerEvent,
	ReactNode,
	RefObject,
} from "react";
import { Component, Fragment, memo, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { portableCompactionSymbols } from "../../../../coding-agent/src/session/compaction/portable-symbols";
import { compactionEntryLabel } from "../../../../coding-agent/src/session/compaction/transcript-label";
import type { ActiveTool, ConnectionPhase, HistoryState } from "../../lib/client";
import { pathEquals } from "../../lib/elided";
import { fmtTokens } from "../../lib/format";
import { ElidedImage, LoadFull, type ToolRenderHost } from "../../tool-render";
import { Markdown, StreamingMarkdown } from "./Markdown";
import { ThinkingBlock } from "./ThinkingBlock";
import { ToolCard, type ToolResultEntry } from "./ToolCard";
import { isPromptMenuTarget, type PromptMenuTarget, promptMenuActions, promptMenuTarget } from "./rewind-target";
import "./transcript.css";

export interface TranscriptProps {
	entries: readonly SessionEntry[];
	stream: AssistantMessage | null;
	streamDone: boolean;
	activeTools: ReadonlyMap<string, ActiveTool>;
	working: boolean;
	compact?: boolean; // dense variant for the agent drawer
	/** Sub-session drill-down capabilities forwarded to tool renderers. */
	host?: ToolRenderHost;
	/** Main connection phase; absent for the agent drawer's compact transcript. */
	phase?: ConnectionPhase;
	/** Paging state of a tail join; absent or `null` when every entry is already held. */
	history?: HistoryState | null;
	/** Requests the page before the oldest entry ("Load earlier"). */
	onLoadEarlier?: () => void;
	canRewind?: boolean;
	actionsEnabled?: boolean;
	forkEnabled?: boolean;
	onRewind?: (entryId: string) => Promise<void>;
	onFork?: (entryId: string, name: string) => Promise<void>;
	/** Copies a reference to the entry; read-only, so it is offered regardless of `canRewind` and host activity. */
	onCopyReference?: (entryId: string) => void;
	/** Adds "Snapcompact from here" to the menu of user prompts; absent when the host or guest cannot run it now. */
	onSnapcompactFrom?: (entryId: string) => void;
	/** A snapcompact request is in flight; the menu item is disabled meanwhile. */
	snapcompactPending?: boolean;
}

export function transcriptActionAvailability(
	props: Pick<TranscriptProps, "canRewind" | "actionsEnabled" | "forkEnabled" | "onRewind" | "onFork">,
): { rewind: boolean; fork: boolean } {
	return {
		rewind: props.canRewind === true && props.actionsEnabled !== false && props.onRewind !== undefined,
		fork: props.forkEnabled === true && props.onFork !== undefined,
	};
}

interface ScrollGeometry {
	scrollTop: number;
	readonly scrollHeight: number;
	readonly clientHeight: number;
}

interface TailLock {
	current: boolean;
}

/** Scroll to the tail while locked; `force` re-arms the lock for a `live` transition. */
export function followTranscriptTail(element: ScrollGeometry, lock: TailLock, force = false): void {
	if (force) lock.current = true;
	if (lock.current) element.scrollTop = element.scrollHeight;
}

/** Re-derive the lock from current scroll geometry (locked within 40px of the bottom). */
export function updateTranscriptTailLock(element: ScrollGeometry, lock: TailLock): void {
	lock.current = element.scrollHeight - element.scrollTop - element.clientHeight <= 40;
}

/** Rows carrying `data-entry-id`, in entry order. */
const ENTRY_ROW_SELECTOR = "[data-entry-id]";

interface AnchorRow {
	getAttribute(name: string): string | null;
	getBoundingClientRect(): { readonly top: number; readonly bottom: number };
}

interface AnchorRoot {
	scrollTop: number;
	getBoundingClientRect(): { readonly top: number };
	querySelectorAll(selector: string): ArrayLike<AnchorRow>;
}

/** An entry row and its offset from the top of the viewport. */
export interface ScrollAnchor {
	id: string;
	offset: number;
}

/** The topmost entry row still visible in the viewport, or `null` when no row is. */
export function captureScrollAnchor(root: AnchorRoot): ScrollAnchor | null {
	const viewportTop = root.getBoundingClientRect().top;
	const rows = root.querySelectorAll(ENTRY_ROW_SELECTOR);
	// Rows are laid out in entry order: binary-search the first one whose
	// bottom edge is below the viewport top, reading O(log n) rects.
	let lo = 0;
	let hi = rows.length;
	while (lo < hi) {
		const mid = (lo + hi) >>> 1;
		if (rows[mid].getBoundingClientRect().bottom <= viewportTop) lo = mid + 1;
		else hi = mid;
	}
	if (lo >= rows.length) return null;
	const row = rows[lo];
	const id = row.getAttribute("data-entry-id");
	return id === null ? null : { id, offset: row.getBoundingClientRect().top - viewportTop };
}

/** Scroll so the anchor row sits at its captured offset again; `false` when the row is gone. */
export function restoreScrollAnchor(root: AnchorRoot, anchor: ScrollAnchor): boolean {
	const viewportTop = root.getBoundingClientRect().top;
	const rows = root.querySelectorAll(ENTRY_ROW_SELECTOR);
	for (let i = 0; i < rows.length; i++) {
		const row = rows[i];
		if (row.getAttribute("data-entry-id") !== anchor.id) continue;
		root.scrollTop += row.getBoundingClientRect().top - viewportTop - anchor.offset;
		return true;
	}
	return false;
}

interface ScrollAnchorKeeperProps {
	rootRef: RefObject<HTMLDivElement | null>;
	lockRef: TailLock;
	/** Set to the entries whose commit put the reader back on their row. */
	anchoredRef: { current: readonly SessionEntry[] | null };
	entries: readonly SessionEntry[];
	/** Index of the first mounted row. */
	start: number;
	/** A tail join: `entries[0]` changing means rows landed above the reader. */
	tailJoin: boolean;
}

/**
 * Keeps the reader's row in place across a commit that mounts rows above it:
 * earlier rows of the window ("show N earlier"), a history page, or a
 * reconnect's fresh tail. The row has to be read from the DOM before React
 * mutates it, which only a class component's `getSnapshotBeforeUpdate` can do;
 * it restores against the row, not the height delta, so it is exact even when
 * the same commit also appends live entries. Renders nothing.
 */
class ScrollAnchorKeeper extends Component<ScrollAnchorKeeperProps> {
	override getSnapshotBeforeUpdate(prev: ScrollAnchorKeeperProps): ScrollAnchor | null {
		const { rootRef, lockRef, entries, start, tailJoin } = this.props;
		const root = rootRef.current;
		if (root === null) return null;
		const windowGrew = start < prev.start && entries[0] === prev.entries[0];
		// A tail-locked view needs no anchor for a new oldest entry: it keeps following.
		const oldestChanged =
			tailJoin &&
			!lockRef.current &&
			prev.entries.length > 0 &&
			entries.length > 0 &&
			entries[0] !== prev.entries[0];
		return windowGrew || oldestChanged ? captureScrollAnchor(root) : null;
	}

	override componentDidUpdate(_prev: ScrollAnchorKeeperProps, _state: unknown, anchor: ScrollAnchor | null): void {
		const root = this.props.rootRef.current;
		if (anchor === null || root === null) return;
		if (restoreScrollAnchor(root, anchor)) this.props.anchoredRef.current = this.props.entries;
		// The reader's row is gone (a fresh tail no longer holds it): show the latest.
		else followTranscriptTail(root, this.props.lockRef, true);
	}

	override render(): null {
		return null;
	}
}

/** Entry timestamps are UTC ISO strings; show them in the reader's timezone. Unparseable input is returned as-is. */
export function formatEntryTime(iso: string): string {
	const date = new Date(iso);
	if (Number.isNaN(date.getTime())) return iso;
	return date.toLocaleString(undefined, { dateStyle: "medium", timeStyle: "medium" });
}

function Row({
	kind,
	gutter,
	title,
	entryId,
	children,
	onContextMenu,
	onPointerDown,
	onPointerMove,
	onPointerUp,
	onPointerCancel,
	onKeyDown,
}: {
	kind: "user" | "assistant" | "custom" | "marker";
	gutter: ReactNode;
	title?: string;
	/** Scroll-anchor key of a committed entry's row; absent for the stream ghost and live tools. */
	entryId?: string;
	children: ReactNode;
	onContextMenu?: (event: ReactMouseEvent<HTMLDivElement>) => void;
	onPointerDown?: (event: ReactPointerEvent<HTMLDivElement>) => void;
	onPointerMove?: (event: ReactPointerEvent<HTMLDivElement>) => void;
	onPointerUp?: (event: ReactPointerEvent<HTMLDivElement>) => void;
	onPointerCancel?: (event: ReactPointerEvent<HTMLDivElement>) => void;
	onKeyDown?: (event: ReactKeyboardEvent<HTMLDivElement>) => void;
}): ReactNode {
	// Touch screens have no hover, so a tap on the gutter reveals the time (small screens only, see .tr-stamp).
	const [stamped, setStamped] = useState(false);
	const time = title === undefined ? undefined : formatEntryTime(title);
	return (
		<div
			className={`tr-row tr-row--${kind}`}
			data-entry-id={entryId}
			tabIndex={onKeyDown === undefined ? undefined : 0}
			aria-haspopup={onContextMenu === undefined ? undefined : "menu"}
			onContextMenu={onContextMenu}
			onPointerDown={onPointerDown}
			onPointerMove={onPointerMove}
			onPointerUp={onPointerUp}
			onPointerCancel={onPointerCancel}
			onKeyDown={onKeyDown}
		>
			<div className="tr-gutter" title={time} onClick={time === undefined ? undefined : () => setStamped(v => !v)}>
				{gutter}
				{stamped && time !== undefined && <span className="tr-stamp"> · {time}</span>}
			</div>
			<div className="tr-body">{children}</div>
		</div>
	);
}

/** Values the collab host trimmed from one entry, when the host can load them. */
interface EntryTrims {
	host: ToolRenderHost;
	entryId: string;
	records: readonly CollabElided[];
	/** Path of the entry's content: `["message", "content"]`, or `["content"]` for a custom message. */
	prefix: readonly (string | number)[];
}

function entryTrims(
	entry: SessionEntry,
	host: ToolRenderHost | undefined,
	prefix: readonly (string | number)[],
): EntryTrims | undefined {
	if (host?.loadFull === undefined || entry.collabElided === undefined || entry.collabElided.length === 0) {
		return undefined;
	}
	return { host, entryId: entry.id, records: entry.collabElided, prefix };
}

/**
 * The record of content block `i` shown inline: the text placeholder of a
 * trimmed image (`"image"`), or a clipped text block (`"string"`).
 */
function blockTrim(trims: EntryTrims | undefined, i: number, kind: "image" | "string"): CollabElided | undefined {
	if (trims === undefined) return undefined;
	const path = kind === "image" ? [...trims.prefix, i] : [...trims.prefix, i, "text"];
	return trims.records.find(
		record => record.kind === kind && record.removed !== true && pathEquals(record.path, path),
	);
}

/**
 * Records with no inline control, offered by one control for the whole row:
 * everything but clipped text blocks (or string content) and image
 * placeholders among the text blocks of `content`.
 */
function rowTrims(trims: EntryTrims, content: string | readonly { type: string }[]): CollabElided[] {
	const { prefix } = trims;
	return trims.records.filter(record => {
		if (typeof content === "string") return !(record.kind === "string" && pathEquals(record.path, prefix));
		if (!pathEquals(record.path.slice(0, prefix.length), prefix)) return true;
		const index = record.path[prefix.length];
		if (typeof index !== "number" || content[index]?.type !== "text" || record.removed === true) return true;
		if (record.path.length === prefix.length + 1) return record.kind !== "image";
		return !(record.kind === "string" && record.path.length === prefix.length + 2 && record.path.at(-1) === "text");
	});
}

/** The row-level control for `trims`' records that have no inline control of their own. */
function RowTrims({
	trims,
	content,
}: {
	trims: EntryTrims | undefined;
	content: string | readonly { type: string }[];
}): ReactNode {
	if (trims === undefined) return null;
	const records = rowTrims(trims, content);
	const whole = records.some(record => record.path.length === 0);
	return (
		<LoadFull
			host={trims.host}
			entryId={trims.entryId}
			records={records}
			label={whole ? "load full entry" : "load full message"}
		/>
	);
}

/** Markdown + image thumbnails for user / custom message content; trimmed values load in place. */
function MsgContent({
	content,
	trims,
}: {
	content: string | readonly (TextContent | ImageContent)[];
	trims?: EntryTrims;
}): ReactNode {
	if (typeof content === "string") {
		const clipped = trims?.records.find(record => record.kind === "string" && pathEquals(record.path, trims.prefix));
		return (
			<>
				<Markdown text={content} />
				{trims && clipped && (
					<LoadFull host={trims.host} entryId={trims.entryId} records={[clipped]} label="load full text" />
				)}
			</>
		);
	}
	return (
		<>
			{content.map((block, i) => {
				switch (block.type) {
					case "text": {
						const image = blockTrim(trims, i, "image");
						if (trims && image) {
							return (
								<ElidedImage
									key={i}
									host={trims.host}
									entryId={trims.entryId}
									elided={image}
									placeholder={block.text}
								/>
							);
						}
						const clipped = blockTrim(trims, i, "string");
						return (
							<Fragment key={i}>
								<Markdown text={block.text} />
								{trims && clipped && (
									<LoadFull
										host={trims.host}
										entryId={trims.entryId}
										records={[clipped]}
										label="load full text"
									/>
								)}
							</Fragment>
						);
					}
					case "image":
						return (
							<img
								key={i}
								className="tr-msg-img"
								src={`data:${block.mimeType};base64,${block.data}`}
								alt="attachment"
							/>
						);
					default:
						return null;
				}
			})}
		</>
	);
}

function AssistantBody({
	message,
	results,
	active,
	pending,
	host,
	trims,
}: {
	message: AssistantMessage;
	results: ReadonlyMap<string, ToolResultEntry>;
	active: ReadonlyMap<string, ActiveTool>;
	/** Still streaming — suppress stop-reason chips on the partial message. */
	pending: boolean;
	host?: ToolRenderHost;
	/** Absent for the stream ghost, which the host never trims. */
	trims?: EntryTrims;
}): ReactNode {
	const blocks = message.content.map((block, i) => {
		switch (block.type) {
			case "thinking":
				return <ThinkingBlock key={i} text={block.thinking} />;
			case "redactedThinking":
				return <ThinkingBlock key={i} text="" redacted />;
			case "text": {
				const clipped = blockTrim(trims, i, "string");
				return (
					<Fragment key={i}>
						{pending ? <StreamingMarkdown text={block.text} /> : <Markdown text={block.text} />}
						{trims && clipped && (
							<LoadFull host={trims.host} entryId={trims.entryId} records={[clipped]} label="load full text" />
						)}
					</Fragment>
				);
			}
			case "toolCall": {
				const act = active.get(block.id);
				const result = results.get(block.id);
				const args = act?.args ?? block.arguments;
				return (
					<ToolCard
						key={block.id}
						toolCallId={block.id}
						name={block.name}
						intent={block.intent ?? act?.intent}
						args={args}
						result={result}
						host={host}
						running={!result && (act !== undefined || pending)}
						partialResult={act?.partialResult}
					/>
				);
			}
			default:
				return null;
		}
	});
	const stop = message.stopReason;
	const failed = !pending && (stop === "error" || stop === "aborted");
	return (
		<>
			{blocks}
			{failed && (
				<div className="tr-stop">
					<span className={`tr-chip ${stop === "error" ? "tr-chip--err" : "tr-chip--warn"}`}>{stop}</span>
					{message.errorMessage !== undefined && message.errorMessage.length > 0 && (
						<span className="tr-stop-msg">{message.errorMessage}</span>
					)}
				</div>
			)}
			<RowTrims trims={trims} content={message.content} />
		</>
	);
}

/** Where message and custom-message content sit in their entries, as trim paths address them. */
const MESSAGE_CONTENT = ["message", "content"];
const CUSTOM_CONTENT = ["content"];

interface EntryRowProps {
	entry: SessionEntry;
	results: ReadonlyMap<string, ToolResultEntry>;
	active: ReadonlyMap<string, ActiveTool>;
	host?: ToolRenderHost;
	actionsEnabled: boolean;
	onPromptContextMenu?: (entryId: string, event: ReactMouseEvent<HTMLDivElement>) => void;
	onPromptPointerDown?: (entryId: string, event: ReactPointerEvent<HTMLDivElement>) => void;
	onPromptPointerMove?: (entryId: string, event: ReactPointerEvent<HTMLDivElement>) => void;
	onPromptPointerEnd?: (entryId: string, event: ReactPointerEvent<HTMLDivElement>) => void;
	onPromptKeyboard?: (entryId: string, event: ReactKeyboardEvent<HTMLDivElement>) => void;
}

/** Targets that keep the browser's own context menu: links and code are copied or opened natively. */
function isNativeMenuTarget(target: EventTarget | null): boolean {
	return target instanceof Element && target.closest("a, pre, code") !== null;
}

/** True when the reader has text selected, so a menu opening would drop the selection. */
function hasTextSelection(): boolean {
	const selection = typeof window.getSelection === "function" ? window.getSelection() : null;
	return selection !== null && !selection.isCollapsed && selection.toString() !== "";
}
/** Re-render only when the entry itself or one of its tool pairings changed. */
function entryRowEqual(prev: EntryRowProps, next: EntryRowProps): boolean {
	if (
		prev.entry !== next.entry ||
		prev.host !== next.host ||
		prev.actionsEnabled !== next.actionsEnabled ||
		prev.onPromptContextMenu !== next.onPromptContextMenu ||
		prev.onPromptPointerDown !== next.onPromptPointerDown ||
		prev.onPromptPointerMove !== next.onPromptPointerMove ||
		prev.onPromptPointerEnd !== next.onPromptPointerEnd ||
		prev.onPromptKeyboard !== next.onPromptKeyboard
	)
		return false;
	const e = next.entry;
	if (e.type !== "message" || e.message.role !== "assistant") return true;
	for (const block of e.message.content) {
		if (block.type !== "toolCall") continue;
		if (prev.results.get(block.id) !== next.results.get(block.id)) return false;
		if (prev.active.get(block.id) !== next.active.get(block.id)) return false;
	}
	return true;
}

const EntryRow = memo(function EntryRow({
	entry,
	results,
	active,
	host,
	actionsEnabled,
	onPromptContextMenu,
	onPromptPointerDown,
	onPromptPointerMove,
	onPromptPointerEnd,
	onPromptKeyboard,
}: EntryRowProps): ReactNode {
	const promptProps =
		actionsEnabled && isPromptMenuTarget(entry)
			? {
					onContextMenu: (event: ReactMouseEvent<HTMLDivElement>) => onPromptContextMenu?.(entry.id, event),
					onPointerDown: (event: ReactPointerEvent<HTMLDivElement>) => onPromptPointerDown?.(entry.id, event),
					onPointerMove: (event: ReactPointerEvent<HTMLDivElement>) => onPromptPointerMove?.(entry.id, event),
					onPointerUp: (event: ReactPointerEvent<HTMLDivElement>) => onPromptPointerEnd?.(entry.id, event),
					onPointerCancel: (event: ReactPointerEvent<HTMLDivElement>) => onPromptPointerEnd?.(entry.id, event),
					onKeyDown: (event: ReactKeyboardEvent<HTMLDivElement>) => {
						if ((event.key === "F10" && event.shiftKey) || event.key === "ContextMenu") {
							event.preventDefault();
							onPromptKeyboard?.(entry.id, event);
						}
					},
				}
			: {};
	const compaction = compactionEntryLabel(entry, portableCompactionSymbols);
	if (compaction && !(entry.type === "custom_message" && entry.customType === "handoff")) {
		if (entry.type === "custom_message" && !entry.display) return null;
		let label = compaction;
		let title = entry.timestamp;
		if (entry.type === "compaction") {
			title = entry.shortSummary ?? entry.summary;
			const after = entry.tokensAfter === undefined ? "" : ` → ${fmtTokens(entry.tokensAfter)}`;
			label += ` · ${fmtTokens(entry.tokensBefore)}${after} tokens`;
			if (entry.warning) label += ` · ${entry.warning}`;
		}
		return (
			<div className="tr-divider" title={title} data-entry-id={entry.id}>
				<span>{label}</span>
			</div>
		);
	}
	switch (entry.type) {
		case "message": {
			const msg = entry.message;
			switch (msg.role) {
				case "user": {
					const trims = entryTrims(entry, host, MESSAGE_CONTENT);
					return (
						<Row {...promptProps} kind="user" gutter="host" title={entry.timestamp} entryId={entry.id}>
							<MsgContent content={msg.content} trims={trims} />
							<RowTrims trims={trims} content={msg.content} />
						</Row>
					);
				}
				case "assistant":
					return (
						<Row {...promptProps} kind="assistant" gutter="agent" title={entry.timestamp} entryId={entry.id}>
							<AssistantBody
								message={msg}
								results={results}
								active={active}
								pending={false}
								host={host}
								trims={entryTrims(entry, host, MESSAGE_CONTENT)}
							/>
						</Row>
					);
				default:
					// toolResult entries are consumed via pairing; developer & unknown roles skipped
					return null;
			}
		}
		case "custom_message": {
			const trims = entryTrims(entry, host, CUSTOM_CONTENT);
			if (entry.customType === COLLAB_PROMPT_MESSAGE_TYPE) {
				const details = entry.details;
				const from =
					details !== null &&
					typeof details === "object" &&
					typeof (details as Record<string, unknown>).from === "string"
						? ((details as Record<string, unknown>).from as string)
						: "guest";
				return (
					<Row
						{...promptProps}
						kind="user"
						gutter={<span className="tr-badge">{from}</span>}
						title={entry.timestamp}
						entryId={entry.id}
					>
						<MsgContent content={entry.content} trims={trims} />
						<RowTrims trims={trims} content={entry.content} />
					</Row>
				);
			}
			if (entry.customType === COLLAB_ENTRY_OMITTED_CUSTOM_TYPE) {
				// Stands in for an entry too large to send; loading swaps the original in.
				return (
					<Row kind="custom" gutter="" title={entry.timestamp} entryId={entry.id}>
						<div className="tr-custom">
							<span className="tr-chip tr-chip--warn">not sent</span>
							<MsgContent content={entry.content} />
							<RowTrims trims={trims} content={entry.content} />
						</div>
					</Row>
				);
			}
			if (!entry.display) return null;
			return (
				<Row {...promptProps} kind="custom" gutter="" title={entry.timestamp} entryId={entry.id}>
					<div className="tr-custom">
						<span className="tr-chip">{compaction ?? entry.customType}</span>
						<MsgContent content={entry.content} trims={trims} />
						<RowTrims trims={trims} content={entry.content} />
					</div>
				</Row>
			);
		}
		case "branch_summary":
			return (
				<div className="tr-divider" title={entry.summary} data-entry-id={entry.id}>
					<span>branch summary</span>
				</div>
			);
		case "model_change":
			return (
				<Row kind="marker" gutter="" title={entry.timestamp} entryId={entry.id}>
					<span className="tr-marker">model → {entry.model}</span>
				</Row>
			);
		case "thinking_level_change":
			return (
				<Row kind="marker" gutter="" title={entry.timestamp} entryId={entry.id}>
					<span className="tr-marker">thinking → {entry.thinkingLevel ?? "off"}</span>
				</Row>
			);
		default:
			// unknown entry types from newer hosts — skip tolerantly
			return null;
	}
}, entryRowEqual);

/**
 * Rows mounted at the tail. Large sessions carry thousands of entries; mounting
 * all of them makes every streamed token re-reconcile and re-lay-out the whole
 * transcript. Older rows mount a window at a time from the top.
 */
const WINDOW = 100;
/** Distance from the top (px) at which scrolling up mounts the previous window. */
const EARLIER_TRIGGER_PX = 200;
export function clampPromptMenuPosition(
	x: number,
	y: number,
	width: number,
	height: number,
	viewport: { left: number; top: number; width: number; height: number },
): { x: number; y: number } {
	const margin = 8;
	return {
		x: Math.max(viewport.left + margin, Math.min(x, viewport.left + viewport.width - width - margin)),
		y: Math.max(viewport.top + margin, Math.min(y, viewport.top + viewport.height - height - margin)),
	};
}


export function Transcript(props: TranscriptProps): ReactNode {
	const { entries, stream, streamDone, activeTools, working, compact, host, phase, history, onLoadEarlier } = props;
	const [promptMenu, setPromptMenu] = useState<(PromptMenuTarget & { x: number; y: number }) | null>(null);
	const touchTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
	const promptMenuRef = useRef<HTMLDivElement | null>(null);
	const touchOrigin = useRef<{ x: number; y: number } | null>(null);
	const lastPointerType = useRef("");
	const { rewind: rewindEnabled, fork: forkEnabled } = transcriptActionAvailability(props);
	const copyEnabled = props.onCopyReference !== undefined;
	const snapcompactEnabled = props.onSnapcompactFrom !== undefined;
	const actionsEnabled = rewindEnabled || forkEnabled || copyEnabled || snapcompactEnabled;
	const menuActions =
		promptMenu === null ? null : promptMenuActions(promptMenu, { rewindEnabled, forkEnabled, copyEnabled });
	const openPromptMenu = (entryId: string, x: number, y: number): void => {
		const target = promptMenuTarget(props.entries, entryId);
		if (target !== null) setPromptMenu({ ...target, x, y });
	};
	const onPromptContextMenu = (entryId: string, event: ReactMouseEvent<HTMLDivElement>): void => {
		// A touch long press is handled by its own timer, which yields to a text selection.
		if (lastPointerType.current === "touch") return;
		if (isNativeMenuTarget(event.target) || hasTextSelection()) return;
		event.preventDefault();
		openPromptMenu(entryId, event.clientX, event.clientY);
	};
	const onPromptKeyboard = (entryId: string, event: ReactKeyboardEvent<HTMLDivElement>): void => {
		const rect = event.currentTarget.getBoundingClientRect();
		openPromptMenu(entryId, rect.left, rect.bottom);
	};
	const onPromptPointerDown = (entryId: string, event: ReactPointerEvent<HTMLDivElement>): void => {
		lastPointerType.current = event.pointerType;
		if (event.pointerType !== "touch" || isNativeMenuTarget(event.target)) return;
		touchOrigin.current = { x: event.clientX, y: event.clientY };
		const { clientX, clientY } = event;
		touchTimer.current = setTimeout(() => {
			touchTimer.current = undefined;
			if (!hasTextSelection()) openPromptMenu(entryId, clientX, clientY);
		}, 600);
	};
	const onPromptPointerMove = (_entryId: string, event: ReactPointerEvent<HTMLDivElement>): void => {
		const origin = touchOrigin.current;
		if (origin !== null && Math.hypot(event.clientX - origin.x, event.clientY - origin.y) > 10) {
			clearTimeout(touchTimer.current);
			touchTimer.current = undefined;
		}
	};
	const onPromptPointerEnd = (): void => {
		clearTimeout(touchTimer.current);
		touchTimer.current = undefined;
		touchOrigin.current = null;
	};

	// null follows the tail. An entry id pins the first mounted row while the
	// reader is scrolled away from the bottom, so appended entries never
	// unmount rows above the reader and shift the page under them. An id, not
	// an index: a history page prepends entries and a reconnect's fresh tail
	// replaces them, and the reader's rows must stay mounted through both.
	const [pinnedId, setPinnedId] = useState<string | null>(null);
	const pinnedIndex = useMemo(
		() => (pinnedId === null ? -1 : entries.findIndex(entry => entry.id === pinnedId)),
		[entries, pinnedId],
	);
	const tailStart = Math.max(0, entries.length - WINDOW);
	const start = pinnedIndex < 0 ? tailStart : Math.min(pinnedIndex, tailStart);
	const visible = useMemo(() => entries.slice(start), [entries, start]);

	// Tool results by call id, as entries: the id and trims ride along to the card.
	// A result always follows its call, so visible rows only pair with visible results.
	const results = useMemo(() => {
		const map = new Map<string, ToolResultEntry>();
		for (const entry of visible) {
			if (entry.type === "message" && entry.message.role === "toolResult") {
				map.set(entry.message.toolCallId, entry as ToolResultEntry);
			}
		}
		return map;
	}, [visible]);

	const rootRef = useRef<HTMLDivElement | null>(null);
	const lockRef = useRef(true);
	const sentinelRef = useRef<HTMLDivElement | null>(null);
	/** Entries whose commit put the reader back on their row: the `live` jump leaves them there. */
	const anchoredEntriesRef = useRef<readonly SessionEntry[] | null>(null);
	/** Latest IntersectionObserver verdict: the sentinel is within a viewport of the top. */
	const nearTopRef = useRef(false);

	// A tail join's oldest entry changed: a history page was prepended, or a
	// reconnect swapped in a fresh tail. If every held row was mounted (the pin
	// sat on the oldest one) and rows landed above it, mount them too, or the
	// page the reader asked for would hide behind "show N earlier";
	// ScrollAnchorKeeper keeps the reader's row put.
	const [oldest, setOldest] = useState(entries[0]);
	if (entries[0] !== oldest) {
		setOldest(entries[0]);
		if (history != null && pinnedIndex > 0 && pinnedId === oldest?.id) setPinnedId(entries[0].id);
	}

	useEffect(() => {
		if (promptMenu !== null) rootRef.current?.querySelector<HTMLButtonElement>(".tr-prompt-menu button")?.focus();
	}, [promptMenu]);
	useLayoutEffect(() => {
		if (promptMenu === null) return;
		const placeMenu = (): void => {
			const menu = promptMenuRef.current;
			if (menu === null) return;
			const visual = window.visualViewport;
			const viewport = visual
				? { left: visual.offsetLeft, top: visual.offsetTop, width: visual.width, height: visual.height }
				: { left: 0, top: 0, width: window.innerWidth, height: window.innerHeight };
			const position = clampPromptMenuPosition(
				promptMenu.x,
				promptMenu.y,
				menu.offsetWidth,
				menu.offsetHeight,
				viewport,
			);
			if (position.x !== promptMenu.x || position.y !== promptMenu.y) {
				setPromptMenu({ ...promptMenu, ...position });
			}
		};
		placeMenu();
		const visual = window.visualViewport;
		visual?.addEventListener("resize", placeMenu);
		visual?.addEventListener("scroll", placeMenu);
		window.addEventListener("resize", placeMenu);
		return () => {
			visual?.removeEventListener("resize", placeMenu);
			visual?.removeEventListener("scroll", placeMenu);
			window.removeEventListener("resize", placeMenu);
		};
	}, [promptMenu]);


	useEffect(() => {
		if (!actionsEnabled) setPromptMenu(null);
	}, [actionsEnabled]);

	useEffect(
		() => () => {
			clearTimeout(touchTimer.current);
			touchTimer.current = undefined;
		},
		[],
	);

	// Follow the tail while bottom-locked; releasing/re-arming happens in onScroll.
	useEffect(() => {
		const el = rootRef.current;
		if (el !== null) followTranscriptTail(el, lockRef);
	}, [entries, stream, activeTools, working]);

	// A `live` transition (initial connect or reconnect) jumps to the latest message
	// regardless of the prior scroll position, unless a reconnect's fresh tail
	// still held the reader's row. Absent for the agent drawer's compact transcript.
	useEffect(() => {
		const el = rootRef.current;
		// `entries` is the commit that changed `phase`.
		if (phase !== "live" || el === null || anchoredEntriesRef.current === entries) return;
		setPinnedId(null);
		followTranscriptTail(el, lockRef, true);
	}, [phase]);

	// Mount the previous window of held entries above the reader.
	const showEarlier = (): void => {
		if (start > 0) setPinnedId(entries[Math.max(0, start - WINDOW)].id);
	};

	// Every held entry is mounted: only then does the host get asked for more.
	const canAutoLoad = start === 0 && history?.hasEarlier === true && !history.loading && history.error === null;

	// Near the top, page in earlier history. The observer is rebuilt per commit
	// so each layout gets a fresh verdict (IntersectionObserver reports only
	// changes); a layout effect so the stale verdict is gone before the scroll
	// event of an anchor restore. A tail-locked view never loads: reflow at
	// the bottom (join, streaming) must not page history in.
	useLayoutEffect(() => {
		nearTopRef.current = false;
		const root = rootRef.current;
		const sentinel = sentinelRef.current;
		if (!canAutoLoad || onLoadEarlier === undefined || root === null || sentinel === null) return;
		const observer = new IntersectionObserver(
			records => {
				nearTopRef.current = records[records.length - 1]?.isIntersecting === true;
				if (nearTopRef.current && !lockRef.current) onLoadEarlier();
			},
			{ root, rootMargin: "100% 0px 0px 0px" },
		);
		observer.observe(sentinel);
		return () => observer.disconnect();
	}, [entries, canAutoLoad, onLoadEarlier]);

	// Tool calls committed anywhere in the session: rescanned when entries change,
	// not per streaming token or tool output update.
	const committedToolIds = useMemo(() => {
		const ids = new Set<string>();
		for (const entry of entries) {
			if (entry.type !== "message" || entry.message.role !== "assistant") continue;
			for (const block of entry.message.content) {
				if (block.type === "toolCall") ids.add(block.id);
			}
		}
		return ids;
	}, [entries]);

	// Active tools not already represented as toolCall blocks in committed rows or the stream ghost.
	const tailTools = useMemo(() => {
		const tail: ActiveTool[] = [];
		for (const tool of activeTools.values()) {
			if (committedToolIds.has(tool.toolCallId)) continue;
			if (stream?.content.some(block => block.type === "toolCall" && block.id === tool.toolCallId)) continue;
			tail.push(tool);
		}
		return tail;
	}, [committedToolIds, stream, activeTools]);

	// While the snapshot downloads the banner reports progress; an empty transcript isn't "no activity".
	const settled = phase === undefined || phase === "live";

	const onScroll = (): void => {
		const el = rootRef.current;
		if (el === null) return;
		updateTranscriptTailLock(el, lockRef);
		// Back at the bottom: drop the pin so the window trims to the tail again.
		if (lockRef.current) {
			if (pinnedId !== null) setPinnedId(null);
		} else if (pinnedIndex < 0) {
			setPinnedId(visible[0]?.id ?? null);
		}
		if (el.scrollTop <= EARLIER_TRIGGER_PX) showEarlier();
		// Scrolling up off the tail with the sentinel already in range.
		if (canAutoLoad && nearTopRef.current && !lockRef.current) onLoadEarlier?.();
	};

	return (
		<div
			ref={rootRef}
			className={`tr-root${compact === true ? " tr-root--compact" : ""}`}
			onScroll={onScroll}
			onPointerDown={event => {
				if (!(event.target instanceof Element) || !event.target.closest(".tr-prompt-menu")) setPromptMenu(null);
			}}
		>
			<ScrollAnchorKeeper
				rootRef={rootRef}
				lockRef={lockRef}
				anchoredRef={anchoredEntriesRef}
				entries={entries}
				start={start}
				tailJoin={history != null}
			/>
			{start === 0 && history?.hasEarlier === true && (
				<div className="tr-history">
					<div ref={sentinelRef} className="tr-history-sentinel" aria-hidden="true" />
					<button
						type="button"
						className="tr-earlier"
						disabled={history.loading || onLoadEarlier === undefined}
						onClick={onLoadEarlier}
					>
						{history.loading && <span className="tv-spin" aria-hidden="true" />}
						{history.loading ? "loading earlier messages…" : "load earlier messages"}
					</button>
					{history.error !== null && (
						<div className={`tr-history-err${history.loading ? " tr-history-err--retrying" : ""}`} role="alert">
							couldn't load earlier messages: {history.error}
						</div>
					)}
				</div>
			)}
			{settled && entries.length === 0 && stream === null && !working && (
				<div className="tr-empty">no activity yet</div>
			)}
			{start > 0 && (
				<button type="button" className="tr-earlier" onClick={showEarlier}>
					show {start.toLocaleString("en-US")} earlier
				</button>
			)}
			{visible.map(entry => (
				<EntryRow
					key={entry.id}
					entry={entry}
					results={results}
					active={activeTools}
					host={host}
					actionsEnabled={actionsEnabled}
					onPromptContextMenu={onPromptContextMenu}
					onPromptPointerDown={onPromptPointerDown}
					onPromptPointerMove={onPromptPointerMove}
					onPromptPointerEnd={onPromptPointerEnd}
					onPromptKeyboard={onPromptKeyboard}
				/>
			))}
			{stream !== null && (
				<Row kind="assistant" gutter="agent">
					<AssistantBody
						message={stream}
						results={results}
						active={activeTools}
						pending={!streamDone}
						host={host}
					/>
				</Row>
			)}
			{tailTools.length > 0 && (
				<Row kind="assistant" gutter={stream === null ? "agent" : ""}>
					{tailTools.map(tool => (
						<ToolCard
							key={tool.toolCallId}
							toolCallId={tool.toolCallId}
							name={tool.toolName}
							intent={tool.intent}
							args={tool.args}
							running
							partialResult={tool.partialResult}
							host={host}
						/>
					))}
				</Row>
			)}
			{working && stream === null && activeTools.size === 0 && (
				<Row kind="assistant" gutter="agent">
					<div className="tr-shimmer">thinking…</div>
				</Row>
			)}
			{promptMenu !== null && menuActions !== null && (
				<div
					ref={promptMenuRef}
					className="tr-prompt-menu"
					role="menu"
					aria-label="Message actions"
					style={{ left: promptMenu.x, top: promptMenu.y }}
					onKeyDown={event => {
						if (event.key === "Escape") setPromptMenu(null);
					}}
				>
					{menuActions.rewind && (
						<button
							type="button"
							role="menuitem"
							onClick={() => {
								setPromptMenu(null);
								void props.onRewind?.(promptMenu.rewindId);
							}}
						>
							{promptMenu.kind === "prompt" ? "Rewind to before this prompt" : "Rewind to after this reply"}
						</button>
					)}
					{menuActions.fork && (
						<button
							type="button"
							role="menuitem"
							onClick={() => {
								const name = window.prompt("Name this forked session");
								if (name !== null && name.trim() !== "") void props.onFork?.(promptMenu.forkId, name.trim());
								setPromptMenu(null);
							}}
						>
							{promptMenu.kind === "prompt" ? "Fork from this prompt" : "Fork after this reply"}
						</button>
					)}
					{menuActions.copyReference && (
						<button
							type="button"
							role="menuitem"
							onClick={() => {
								setPromptMenu(null);
								props.onCopyReference?.(promptMenu.entryId);
							}}
						>
							Copy reference
						</button>
					)}
					{snapcompactEnabled && (
						<button
							type="button"
							role="menuitem"
							disabled={props.snapcompactPending === true}
							onClick={() => {
								setPromptMenu(null);
								props.onSnapcompactFrom?.(promptMenu.entryId);
							}}
						>
							Snapcompact from here
						</button>
					)}
				</div>
			)}
		</div>
	);
}
