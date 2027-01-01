import type { CollabUiRequest, ImageContent, SessionEntry } from "@oh-my-pi/pi-wire";
import { ImagePlus, SendHorizontal, Square, X } from "lucide-react";
import type { ClipboardEvent, DragEvent, KeyboardEvent, ReactNode, RefObject, TouchEvent } from "react";
import { memo, useCallback, useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { ConnectionPhase, GuestClient, GuestSnapshot } from "../../lib/client";
import { type CommandSuggestion, commandSuggestions, matchCommand } from "../../lib/commands";
import { createGuestSideRequestSource, useCollabGuestEmbed } from "../../lib/guest-embed";
import { parseCollabLink } from "../../lib/link";
import { canDecodeImage, decidePromptSend, type PrepareResult, prepareImageFiles } from "../../lib/prompt-images";
import { AskForm } from "./AskForm";
import { AskOptions } from "./AskOptions";
import { CommandResultPanel, CommandSuggestionList } from "./CommandUi";
import { htmlClipboardToMarkdown } from "./html-to-markdown";
import {
	mergePromptHistory,
	navigatePromptHistory,
	type PromptHistoryCursor,
	type PromptHistoryItem,
	promptHistorySwipeDirection,
	transcriptPrompts,
} from "./prompt-history";
import {
	clearPromptDraft,
	loadPromptDraft,
	loadPromptHistory,
	savePromptDraft,
	savePromptHistory,
} from "./prompt-history-store";

export interface ComposerProps {
	client: GuestClient;
	phase: ConnectionPhase;
	readOnly: boolean;
	/** Transcript entries the prompt history is read from; none until the guest has joined. */
	entries?: readonly SessionEntry[];
	/** Pending host-side UI request this guest can answer. */
	uiRequest: CollabUiRequest | null;
	uiFormStatus?: "idle" | "pending" | "rejected";
	/** Host agent turn in flight. */
	working: boolean;
	/** Prompts queued behind the running turn. */
	queuedMessageCount: number;
	rewindDraft?: { id: number; text?: string; images?: ImageContent[] };
	/** Slash commands the host advertised; absent or `null` sends slash text as a plain prompt. */
	commands?: GuestSnapshot["commands"];
	/** Latest slash command run, until dismissed. */
	command?: GuestSnapshot["command"];
	/** Called after a side request started through `window.ompCollabGuest`. */
	onSideRequestStarted?(agentId: string): void;
}

/** Textarea metrics: line-height 20px + 8px vertical padding × 2 (kept in sync with shell.css). */
const LINE_PX = 20;
const PAD_Y = 16;
const MAX_ROWS = 8;
function mergeStoredHistory(
	current: readonly PromptHistoryItem[],
	incoming: readonly PromptHistoryItem[],
): PromptHistoryItem[] {
	const byId = new Map(current.map(item => [item.id, item]));
	for (const item of incoming) byId.set(item.id, item);
	return [...byId.values()].sort((a, b) => a.createdAt - b.createdAt);
}

function autosize(el: HTMLTextAreaElement | null): void {
	if (!el) return;
	el.style.height = "0px";
	const max = MAX_ROWS * LINE_PX + PAD_Y;
	el.style.height = `${Math.max(LINE_PX + PAD_Y, Math.min(el.scrollHeight, max))}px`;
	el.style.overflowY = el.scrollHeight > max ? "auto" : "hidden";
}

/**
 * Decides whether an Enter keydown should commit the composer. Returns `false` while an IME
 * composition is active so the keystroke confirms the composition instead of submitting.
 * `nativeEvent.isComposing` covers most browsers; `composing` bridges WebKit, which fires the
 * confirming Enter keydown *after* `compositionend`.
 */
export function shouldSubmitOnEnter(e: KeyboardEvent<HTMLTextAreaElement>, composing: boolean): boolean {
	if (e.key !== "Enter" || e.shiftKey) return false;
	return !(e.nativeEvent.isComposing || composing);
}

/**
 * True for the paste-as-plain-text shortcut (Ctrl/Cmd+Shift+V). The paste event does not say
 * whether plain paste was requested, so the keydown is tracked to leave that paste to the browser.
 */
export function isPlainPasteShortcut(e: Pick<KeyboardEvent, "key" | "ctrlKey" | "metaKey" | "shiftKey">): boolean {
	return e.shiftKey && (e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "v";
}

/**
 * Tracks IME composition state via a ref the keydown handler reads synchronously. The
 * `compositionend` reset is deferred a tick because WebKit dispatches the confirming Enter
 * keydown after `compositionend`, when `nativeEvent.isComposing` is already `false`.
 */
function useCompositionGuard(): {
	composingRef: RefObject<boolean>;
	onCompositionStart(): void;
	onCompositionEnd(): void;
} {
	const composingRef = useRef(false);
	const onCompositionStart = useCallback((): void => {
		composingRef.current = true;
	}, []);
	const onCompositionEnd = useCallback((): void => {
		setTimeout(() => {
			composingRef.current = false;
		}, 0);
	}, []);
	return { composingRef, onCompositionStart, onCompositionEnd };
}

/** Splits picked, pasted or dropped files into images and a count of everything else. */
export function partitionImageFiles(files: Iterable<File>): { images: File[]; ignored: number } {
	const images: File[] = [];
	let ignored = 0;
	for (const file of files) {
		if (file.type.startsWith("image/")) images.push(file);
		else ignored++;
	}
	return { images, ignored };
}

/** The parts of a paste's `DataTransfer` that decide what it attaches. */
export interface PastedData {
	readonly files: ArrayLike<File> & Iterable<File>;
	readonly items: Iterable<{ readonly kind: string; getAsFile(): File | null }>;
	getData(format: string): string;
}

/** Plain text that is only the address of a copied image, as browsers put next to it. */
const IMAGE_ADDRESS_TEXT = /^(?:https?:|data:|blob:)\S*$/;

/**
 * Files a paste attaches. A paste carrying plain text is a text paste and
 * attaches nothing: Office apps and file managers put a rendered image of the
 * selection next to its text. Text that is a single URL does not count, since
 * a browser's "Copy Image" can carry the image's address as text. Some
 * browsers expose pasted images only through `items`.
 */
export function pastedFiles(data: PastedData): File[] {
	const text = data.getData("text/plain").trim();
	if (text.length > 0 && !IMAGE_ADDRESS_TEXT.test(text)) return [];
	if (data.files.length > 0) return [...data.files];
	const files: File[] = [];
	for (const item of data.items) {
		if (item.kind !== "file") continue;
		const file = item.getAsFile();
		if (file) files.push(file);
	}
	return files;
}

/** Tray notice for files a pick, paste or drop left out, or `null` when every file was attached. */
function attachNoticeText(ignored: number, unreadable: readonly string[]): string | null {
	const parts: string[] = [];
	if (ignored > 0) parts.push(`ignored ${ignored} non-image file${ignored === 1 ? "" : "s"}`);
	if (unreadable.length > 0) {
		parts.push(`${unreadable.join(", ")} could not be read as ${unreadable.length === 1 ? "an image" : "images"}`);
	}
	return parts.length > 0 ? parts.join("; ") : null;
}

/** A prompt can go out with text, with images alone, or with both; whitespace by itself is nothing to send. */
export function hasPromptContent(text: string, imageCount: number): boolean {
	return imageCount > 0 || text.trim().length > 0;
}

/**
 * Image preparer for `decidePromptSend` that prepends the images restored by a rewind to the newly
 * attached ones, so the prompt size check covers the combined prompt.
 */
function prepareWithRestored(restored: readonly ImageContent[]): (files: readonly File[]) => Promise<PrepareResult> {
	return async files => {
		const prepared: PrepareResult = files.length > 0 ? await prepareImageFiles(files) : { ok: true, images: [] };
		return prepared.ok ? { ok: true, images: [...restored, ...prepared.images] } : prepared;
	};
}

interface Attachment {
	id: number;
	file: File;
	/** Object URL backing the thumbnail; revoked when the attachment leaves the composer. */
	url: string;
}

interface AskEditorProps {
	prefill: string | undefined;
	onSubmit(value: string): void;
}

/**
 * Editor ask input. Rendered with `key={reqId}` so a new request remounts it with a fresh
 * draft seeded from `prefill`, while re-sends of the same request never clobber a half-typed
 * draft. Submits verbatim — whitespace-only responses are intentional.
 */
function AskEditor({ prefill, onSubmit }: AskEditorProps): ReactNode {
	const [draft, setDraft] = useState(prefill ?? "");
	const taRef = useRef<HTMLTextAreaElement | null>(null);
	const { composingRef, onCompositionStart, onCompositionEnd } = useCompositionGuard();

	useLayoutEffect(() => {
		autosize(taRef.current);
	}, [draft]);

	const onKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>): void => {
		if (shouldSubmitOnEnter(e, composingRef.current)) {
			e.preventDefault();
			onSubmit(draft);
		}
	};

	return (
		<div className="sh-composer-inner">
			<textarea
				ref={taRef}
				className="sh-composer-input"
				value={draft}
				onChange={e => setDraft(e.target.value)}
				onKeyDown={onKeyDown}
				onCompositionStart={onCompositionStart}
				onCompositionEnd={onCompositionEnd}
				placeholder="type your response…"
				rows={1}
				spellCheck={false}
			/>
			<div className="sh-composer-actions">
				<button
					type="button"
					className="sh-btn sh-btn-primary"
					onClick={() => onSubmit(draft)}
					title="submit response"
				>
					<SendHorizontal size={12} /> <span className="sh-btn-label">Submit</span>
				</button>
			</div>
		</div>
	);
}

const NO_ENTRIES: readonly SessionEntry[] = [];

/** Memoized on its snapshot fields, so streaming frames that leave them untouched skip it. */
export const Composer = memo(function Composer({
	client,
	phase,
	readOnly,
	entries = NO_ENTRIES,
	uiRequest,
	uiFormStatus = "idle",
	working,
	queuedMessageCount,
	rewindDraft,
	commands = null,
	command = null,
	onSideRequestStarted,
}: ComposerProps): ReactNode {
	const [text, setTextState] = useState("");
	// Read by the embed API, which must see keystrokes before React re-renders.
	const textRef = useRef("");
	const setText = useCallback((value: string): void => {
		textRef.current = value;
		setTextState(value);
	}, []);
	const [highlight, setHighlight] = useState<number | null>(null);
	const [dismissedAt, setDismissedAt] = useState<string | null>(null);
	const [attachments, setAttachments] = useState<readonly Attachment[]>([]);
	const [attachNotice, setAttachNotice] = useState<string | null>(null);
	const [preparing, setPreparing] = useState(false);
	const [checking, setChecking] = useState(0);
	const [dragging, setDragging] = useState(false);
	const [submittedHistory, setSubmittedHistory] = useState<PromptHistoryItem[]>([]);
	const [historyError, setHistoryError] = useState<string | null>(null);
	const [savingHistory, setSavingHistory] = useState(false);
	const taRef = useRef<HTMLTextAreaElement | null>(null);
	const listId = useId();
	const fileRef = useRef<HTMLInputElement | null>(null);
	const attachmentSeq = useRef(0);
	const liveUrls = useRef(new Set<string>());
	const sendingPrompt = useRef(false);
	const draftTouched = useRef(false);
	const mounted = useRef(false);
	const restoredDraftId = useRef<number | null>(null);
	const [rewindImages, setRewindImages] = useState<readonly ImageContent[]>([]);
	const { composingRef, onCompositionStart, onCompositionEnd } = useCompositionGuard();
	const roomId = useMemo(() => {
		if (typeof window === "undefined") return null;
		const link = window.location.hash.slice(1);
		if (!link) return null;
		const parsed = parseCollabLink(link);
		return "error" in parsed ? null : parsed.roomId;
	}, []);
	const promptHistory = useMemo(
		() => mergePromptHistory(transcriptPrompts(entries), submittedHistory),
		[entries, submittedHistory],
	);
	const historyCursor = useRef<PromptHistoryCursor>({ index: -1, draft: "" });
	const touchStart = useRef<{ x: number; y: number } | null>(null);
	const plainPasteRef = useRef(false);
	const startedRef = useRef(onSideRequestStarted);
	startedRef.current = onSideRequestStarted;
	// Refreshed below once the attachments are known; the embed API reads it on demand.
	const sendSideRequestRef = useRef<(text: string) => Promise<{ agentId: string }>>(undefined!);

	const sideSource = useMemo(
		() =>
			createGuestSideRequestSource(client, {
				read: () => textRef.current,
				clear: () => {
					setText("");
					historyCursor.current = { index: -1, draft: "" };
					if (roomId) void clearPromptDraft(roomId).catch(() => {});
				},
				send: text => sendSideRequestRef.current(text),
				onStarted: agentId => startedRef.current?.(agentId),
			}),
		[client, roomId, setText],
	);
	useCollabGuestEmbed(sideSource);

	const live = phase === "live";
	const commandRunning = command?.status === "running";
	const canPrompt = live && !readOnly;
	const canAttach = canPrompt && !preparing;
	const busy = working;
	const queued = queuedMessageCount;
	const trimmed = text.trim();
	const hasText = trimmed.length > 0;
	const hasImages = attachments.length > 0 || rewindImages.length > 0;
	sendSideRequestRef.current = async (message: string) => {
		if (sendingPrompt.current || preparing || checking > 0 || savingHistory) {
			throw new Error("Wait for the composer to finish preparing images");
		}
		const sent = attachments;
		const restored = rewindImages;
		let images: ImageContent[] | undefined;
		if (sent.length > 0 || restored.length > 0) {
			sendingPrompt.current = true;
			setPreparing(true);
			try {
				const decision = await decidePromptSend(
					message,
					sent.map(a => a.file),
					prepareWithRestored(restored),
					() => client.getSnapshot(),
				);
				if (!decision.ok) throw new Error(decision.notice);
				images = decision.images;
			} finally {
				sendingPrompt.current = false;
				if (mounted.current) setPreparing(false);
			}
		}
		const result = await client.sendSideRequest(message, images);
		if (mounted.current) {
			for (const attachment of sent) {
				URL.revokeObjectURL(attachment.url);
				liveUrls.current.delete(attachment.url);
			}
			const sentIds = new Set(sent.map(a => a.id));
			setAttachments(current => current.filter(a => !sentIds.has(a.id)));
			setRewindImages(current => (current === restored ? [] : current));
			setAttachNotice(null);
		}
		return result;
	};
	const matched = !hasImages && commands ? matchCommand(commands, trimmed) : undefined;
	const canSend =
		canPrompt &&
		!preparing &&
		checking === 0 &&
		hasPromptContent(text, attachments.length + rewindImages.length) &&
		!(matched && commandRunning) &&
		!savingHistory;
	const suggestions = useMemo(
		() => (!hasImages && commands && text.startsWith("/") ? commandSuggestions(commands, text) : []),
		[hasImages, commands, text],
	);
	const listOpen = canPrompt && suggestions.length > 0 && dismissedAt !== text;
	const active = Math.min(highlight ?? 0, suggestions.length - 1);

	useEffect(() => {
		let loading = true;
		setSubmittedHistory([]);
		setHistoryError(null);
		if (!roomId) return;
		void loadPromptHistory(roomId)
			.then(items => {
				if (loading) setSubmittedHistory(current => mergeStoredHistory(current, items));
			})
			.catch(() => {
				if (loading) setHistoryError("Previously saved prompt history could not be loaded.");
			});
		void loadPromptDraft(roomId)
			.then(draft => {
				if (loading && !draftTouched.current && draft !== null) setText(draft);
			})
			.catch(() => {});
		return () => {
			loading = false;
		};
	}, [roomId]);

	useLayoutEffect(() => {
		autosize(taRef.current);
	}, [text, uiRequest?.reqId]);
	const updateText = (next: string): void => {
		setText(next);
		setHighlight(null);
		setDismissedAt(null);
	};

	const changeText = (value: string): void => {
		updateText(value);
		setHistoryError(null);
		draftTouched.current = true;
		if (historyCursor.current.index === -1) historyCursor.current = { ...historyCursor.current, draft: value };
		if (roomId) void savePromptDraft(roomId, value).catch(() => {});
	};

	const onTextChange = (value: string): void => {
		if (sendingPrompt.current) return;
		changeText(value);
	};

	const applySuggestion = (suggestion: CommandSuggestion): void => {
		changeText(suggestion.replacement);
		taRef.current?.focus();
	};

	useEffect(() => {
		if (rewindDraft === undefined || restoredDraftId.current === rewindDraft.id) return;
		restoredDraftId.current = rewindDraft.id;
		changeText(rewindDraft.text ?? "");
		setRewindImages(rewindDraft.images ?? []);
		taRef.current?.focus();
	}, [rewindDraft]);

	useEffect(() => {
		const urls = liveUrls.current;
		mounted.current = true;
		return () => {
			mounted.current = false;
			for (const url of urls) URL.revokeObjectURL(url);
			urls.clear();
		};
	}, []);

	/**
	 * Attaches the decodable images among `files`. Each image is probed first so
	 * one the browser cannot read is reported now rather than failing the send;
	 * object URLs are created only once the probe is done and the composer is
	 * still mounted.
	 */
	const addFiles = useCallback(async (files: readonly File[]): Promise<void> => {
		const { images, ignored } = partitionImageFiles(files);
		if (images.length === 0) {
			setAttachNotice(attachNoticeText(ignored, []));
			return;
		}
		setChecking(n => n + 1);
		const decodable: File[] = [];
		const unreadable: string[] = [];
		// One at a time: each probe decodes the whole file.
		for (const file of images) {
			if (await canDecodeImage(file)) decodable.push(file);
			else unreadable.push(file.name || "image");
		}
		if (!mounted.current) return;
		setChecking(n => n - 1);
		setAttachNotice(attachNoticeText(ignored, unreadable));
		const added = decodable.map(file => {
			const url = URL.createObjectURL(file);
			liveUrls.current.add(url);
			return { id: ++attachmentSeq.current, file, url };
		});
		setAttachments(prev => [...prev, ...added]);
	}, []);

	const removeAttachment = useCallback((attachment: Attachment): void => {
		URL.revokeObjectURL(attachment.url);
		liveUrls.current.delete(attachment.url);
		setAttachments(prev => prev.filter(a => a.id !== attachment.id));
		setAttachNotice(null);
	}, []);

	const send = useCallback(async (): Promise<void> => {
		if (!canSend || sendingPrompt.current) return;
		if (!roomId) {
			setHistoryError("This session link is unavailable, so the prompt was not sent.");
			return;
		}
		sendingPrompt.current = true;
		setSavingHistory(true);
		setHistoryError(null);
		const sent = attachments;
		const restored = rewindImages;
		try {
			let images: ImageContent[] | undefined;
			if (!matched && (sent.length > 0 || restored.length > 0)) {
				setPreparing(true);
				const decision = await decidePromptSend(
					trimmed,
					sent.map(a => a.file),
					prepareWithRestored(restored),
					() => client.getSnapshot(),
				);
				if (!mounted.current) return;
				setPreparing(false);
				if (!decision.ok) {
					setAttachNotice(decision.notice);
					return;
				}
				images = decision.images;
			}
			if (hasText) {
				const item: PromptHistoryItem = { id: crypto.randomUUID(), text: trimmed, createdAt: Date.now() };
				try {
					await savePromptHistory(roomId, item);
				} catch {
					if (mounted.current) {
						setHistoryError(
							"The prompt was not sent because it could not be saved in browser history. The text is still in the composer.",
						);
					}
					return;
				}
				if (mounted.current) setSubmittedHistory(current => [...current, item]);
			}
			try {
				if (matched) client.sendCommand(trimmed);
				else client.sendPrompt(trimmed, images);
			} catch {
				if (mounted.current) setHistoryError("The prompt could not be sent. The text is still in the composer.");
				return;
			}
			await clearPromptDraft(roomId).catch(() => {});
			if (mounted.current) {
				setText("");
				historyCursor.current = { index: -1, draft: "" };
				for (const attachment of sent) {
					URL.revokeObjectURL(attachment.url);
					liveUrls.current.delete(attachment.url);
				}
				setAttachments([]);
				setRewindImages([]);
				setAttachNotice(null);
			}
		} finally {
			sendingPrompt.current = false;
			if (mounted.current) {
				setPreparing(false);
				setSavingHistory(false);
			}
		}
	}, [attachments, canSend, client, hasText, matched, rewindImages, roomId, trimmed]);

	const navigateHistory = (direction: "up" | "down"): boolean => {
		const next = navigatePromptHistory(historyCursor.current, direction, promptHistory, text);
		if (next === null) return false;
		historyCursor.current = next.cursor;
		draftTouched.current = true;
		updateText(next.text);
		if (roomId) void savePromptDraft(roomId, next.text).catch(() => {});
		return true;
	};

	const onTouchStart = (event: TouchEvent<HTMLTextAreaElement>): void => {
		const touch = event.touches[0];
		touchStart.current = touch ? { x: touch.clientX, y: touch.clientY } : null;
	};

	const onTouchMove = (event: TouchEvent<HTMLTextAreaElement>): void => {
		const start = touchStart.current;
		const touch = event.touches[0];
		if (!start || !touch) return;
		const direction = promptHistorySwipeDirection(start.x, start.y, touch.clientX, touch.clientY);
		if (direction && navigateHistory(direction)) touchStart.current = null;
	};

	const onTouchEnd = (event: TouchEvent<HTMLTextAreaElement>): void => {
		const start = touchStart.current;
		touchStart.current = null;
		const touch = event.changedTouches[0];
		if (!start || !touch) return;
		const direction = promptHistorySwipeDirection(start.x, start.y, touch.clientX, touch.clientY);
		if (direction) navigateHistory(direction);
	};

	const onKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>): void => {
		plainPasteRef.current = isPlainPasteShortcut(e);
		const composing = e.nativeEvent.isComposing || composingRef.current;
		if (listOpen && !composing) {
			const suggestion = suggestions[active]!;
			switch (e.key) {
				case "ArrowDown":
					e.preventDefault();
					setHighlight((active + 1) % suggestions.length);
					return;
				case "ArrowUp":
					e.preventDefault();
					setHighlight((active - 1 + suggestions.length) % suggestions.length);
					return;
				case "Tab":
					e.preventDefault();
					applySuggestion(suggestion);
					return;
				case "Escape":
					e.preventDefault();
					setDismissedAt(text);
					return;
				case "Enter": {
					// Enter completes only when that changes the command line, and not
					// right after a typed space unless a row was picked: `/model ` + Enter
					// runs `/model` rather than its first subcommand.
					const changes = suggestion.replacement.trimEnd() !== text.trimEnd();
					if (!e.shiftKey && changes && (highlight !== null || !/\s$/.test(text))) {
						e.preventDefault();
						applySuggestion(suggestion);
						return;
					}
					break;
				}
			}
		}
		if (
			e.key === "ArrowUp" &&
			!composing &&
			!e.shiftKey &&
			!e.altKey &&
			!e.ctrlKey &&
			!e.metaKey &&
			(historyCursor.current.index !== -1 ||
				!e.currentTarget.value.includes("\n") ||
				e.currentTarget.selectionStart === 0) &&
			navigateHistory("up")
		) {
			e.preventDefault();
			return;
		}
		if (
			e.key === "ArrowDown" &&
			!composing &&
			!e.shiftKey &&
			!e.altKey &&
			!e.ctrlKey &&
			!e.metaKey &&
			(historyCursor.current.index !== -1 ||
				!e.currentTarget.value.includes("\n") ||
				e.currentTarget.selectionEnd === e.currentTarget.value.length) &&
			navigateHistory("down")
		) {
			e.preventDefault();
			return;
		}
		if (shouldSubmitOnEnter(e, composingRef.current)) {
			e.preventDefault();
			void send();
		}
	};

	/** Pasted images attach; pasted rich text (`text/html`) is inserted as Markdown; everything else pastes natively. */
	const onPaste = (e: ClipboardEvent<HTMLTextAreaElement>): void => {
		const plainRequested = plainPasteRef.current;
		plainPasteRef.current = false;
		const files = pastedFiles(e.clipboardData);
		if (files.length > 0) {
			if (!canAttach) return;
			e.preventDefault();
			void addFiles(files);
			return;
		}
		if (plainRequested) return;
		const { clipboardData, currentTarget } = e;
		const html = clipboardData.getData("text/html");
		if (html.length === 0) return;
		const markdown = htmlClipboardToMarkdown({
			html,
			plain: clipboardData.getData("text/plain"),
			types: Array.from(clipboardData.types),
		});
		if (markdown === null) return;
		e.preventDefault();
		// execCommand keeps the native undo stack and fires the input event that drives onChange.
		if (document.execCommand("insertText", false, markdown)) return;
		currentTarget.setRangeText(markdown, currentTarget.selectionStart, currentTarget.selectionEnd, "end");
		onTextChange(currentTarget.value);
	};

	// A file drag is always claimed, so a drop while attaching is unavailable never
	// falls through to the browser opening the file in place of the session.
	const draggingFiles = (e: DragEvent<HTMLDivElement>): boolean => e.dataTransfer.types.includes("Files");

	const onDragOver = (e: DragEvent<HTMLDivElement>): void => {
		if (!draggingFiles(e)) return;
		e.preventDefault();
		e.dataTransfer.dropEffect = canAttach ? "copy" : "none";
		setDragging(canAttach);
	};

	const onDragLeave = (e: DragEvent<HTMLDivElement>): void => {
		if (e.relatedTarget instanceof Node && e.currentTarget.contains(e.relatedTarget)) return;
		setDragging(false);
	};

	const onDrop = (e: DragEvent<HTMLDivElement>): void => {
		setDragging(false);
		if (!draggingFiles(e)) return;
		e.preventDefault();
		if (canAttach) void addFiles([...e.dataTransfer.files]);
	};

	if (uiRequest && canPrompt) {
		return (
			<div className="sh-composer sh-composer-ask">
				<div className="sh-ask-title">{uiRequest.title}</div>
				{uiRequest.kind === "select" ? (
					<AskOptions request={uiRequest} onPick={label => client.sendUiResponse(uiRequest.reqId, label)} />
				) : uiRequest.kind === "form" ? (
					<AskForm
						key={uiRequest.reqId}
						reqId={uiRequest.reqId}
						html={uiRequest.html}
						pending={uiFormStatus === "pending"}
						rejected={uiFormStatus === "rejected"}
						onSubmit={value => client.sendUiResponse(uiRequest.reqId, value)}
					/>
				) : (
					<AskEditor
						key={uiRequest.reqId}
						prefill={uiRequest.prefill}
						onSubmit={value => client.sendUiResponse(uiRequest.reqId, value)}
					/>
				)}
				<div className="sh-composer-actions sh-ask-actions">
					<button type="button" className="sh-btn" onClick={() => client.sendUiResponse(uiRequest.reqId)}>
						Cancel
					</button>
					{busy && (
						<button
							type="button"
							className="sh-btn sh-btn-stop"
							onClick={() => client.sendAbort()}
							disabled={!live}
							title="stop the current turn"
						>
							<Square size={11} /> <span className="sh-btn-label">Stop</span>
						</button>
					)}
				</div>
			</div>
		);
	}

	const trayNotice = preparing ? "preparing images…" : checking > 0 ? "checking images…" : attachNotice;

	return (
		<div
			className={`sh-composer${dragging ? " sh-composer-dropping" : ""}`}
			onDragOver={onDragOver}
			onDragLeave={onDragLeave}
			onDrop={onDrop}
		>
			{command && <CommandResultPanel run={command} onDismiss={() => client.dismissCommand()} />}
			<div className="sh-composer-field">
				{listOpen && (
					<CommandSuggestionList id={listId} suggestions={suggestions} active={active} onApply={applySuggestion} />
				)}
				{!readOnly && (attachments.length > 0 || trayNotice) && (
					<div className="sh-attach-tray">
						{attachments.length > 0 && (
							<ul className="sh-attachments" aria-label="attached images">
								{attachments.map(attachment => (
									<li key={attachment.id} className="sh-attachment">
										<img src={attachment.url} alt={attachment.file.name} className="sh-attachment-thumb" />
										<button
											type="button"
											className="sh-attachment-remove"
											onClick={() => removeAttachment(attachment)}
											disabled={preparing}
											title="remove image"
											aria-label={`remove ${attachment.file.name || "image"}`}
										>
											<X size={11} />
										</button>
									</li>
								))}
							</ul>
						)}
						{trayNotice && (
							<div className="sh-attach-notice" role="status">
								{trayNotice}
							</div>
						)}
					</div>
				)}
				<div className="sh-composer-inner">
					{rewindImages.length > 0 && (
						<div className="sh-rewind-images" aria-label="Images restored from the selected prompt">
							{rewindImages.map((image, index) => (
								<div className="sh-rewind-image" key={`${index}-${image.mimeType}`}>
									<img
										src={`data:${image.mimeType};base64,${image.data}`}
										alt={`Restored image ${index + 1}`}
									/>
									<button
										type="button"
										onClick={() => setRewindImages(current => current.filter((_, i) => i !== index))}
										disabled={preparing}
										aria-label={`Remove restored image ${index + 1}`}
									>
										×
									</button>
								</div>
							))}
						</div>
					)}
					<textarea
						ref={taRef}
						className="sh-composer-input"
						value={text}
						onChange={e => onTextChange(e.target.value)}
						onKeyDown={onKeyDown}
						onKeyUp={() => {
							plainPasteRef.current = false;
						}}
						onPaste={onPaste}
						onTouchStart={onTouchStart}
						onTouchMove={onTouchMove}
						onTouchEnd={onTouchEnd}
						onTouchCancel={() => {
							touchStart.current = null;
						}}
						onCompositionStart={onCompositionStart}
						onCompositionEnd={onCompositionEnd}
						placeholder={
							readOnly
								? "Read-only session — watching only"
								: live
									? attachments.length > 0
										? "Add a message, or send the images alone…"
										: commands
											? "Prompt the host agent, or / for commands…"
											: "Prompt the host agent…"
									: "Waiting for the session…"
						}
						disabled={!canPrompt}
						readOnly={preparing || savingHistory}
						rows={1}
						spellCheck={false}
						aria-autocomplete={commands && !hasImages ? "list" : undefined}
						aria-controls={listOpen ? listId : undefined}
						aria-activedescendant={listOpen ? `${listId}-${active}` : undefined}
					/>
					<div className="sh-composer-actions">
						{busy && queued > 0 && (
							<span className="sh-queued">
								<span className="sh-queued-label">queued </span>×{queued}
							</span>
						)}
						{busy && !readOnly && (
							<button
								type="button"
								className="sh-btn sh-btn-stop"
								onClick={() => client.sendAbort()}
								disabled={!live}
								title="stop the current turn"
							>
								<Square size={11} /> <span className="sh-btn-label">Stop</span>
							</button>
						)}
						{!readOnly && (
							<>
								<input
									ref={fileRef}
									type="file"
									accept="image/*"
									multiple
									hidden
									onChange={e => {
										void addFiles([...(e.target.files ?? [])]);
										e.target.value = "";
									}}
								/>
								<button
									type="button"
									className="sh-btn sh-btn-icon"
									onClick={() => fileRef.current?.click()}
									disabled={!canAttach}
									title="attach images"
									aria-label="attach images"
								>
									<ImagePlus size={12} />
								</button>
							</>
						)}
						<button
							type="button"
							className="sh-btn sh-btn-primary"
							onClick={() => void send()}
							disabled={!canSend}
							title="send (Enter)"
						>
							<SendHorizontal size={12} /> <span className="sh-btn-label">Send</span>
						</button>
					</div>
				</div>
			</div>
			{historyError && (
				<div className="sh-history-error" role="alert">
					{historyError}
				</div>
			)}
		</div>
	);
});
