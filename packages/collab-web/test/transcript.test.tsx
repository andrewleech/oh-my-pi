import type { CollabElided, SessionEntry } from "@oh-my-pi/pi-wire";
import { describe, expect, it } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { IDLE_COMPACTION_MARKER_MESSAGE_TYPE } from "../../coding-agent/src/session/compaction/labels";
import { SHAKE_DELTA_TYPE } from "../../coding-agent/src/session/compaction/types";
import "./transcript-dom-shim";
import {
	clampPromptMenuPosition,
	captureScrollAnchor,
	followTranscriptTail,
	restoreScrollAnchor,
	Transcript,
	transcriptActionAvailability,
	updateTranscriptTailLock,
} from "../src/components/transcript/Transcript";
import { applyElidedValue } from "../src/lib/elided";
import type { ActiveTool, HistoryState } from "../src/lib/client";
import { assistant, message, TIMESTAMP, userEntry } from "./helpers/Ucollabweb1";
it("clamps prompt menus to the visible viewport", () => {
	expect(clampPromptMenuPosition(390, 120, 180, 80, { left: 0, top: 0, width: 400, height: 800 })).toEqual({
		x: 212,
		y: 120,
	});
	expect(clampPromptMenuPosition(40, 760, 180, 80, { left: 0, top: 20, width: 400, height: 600 })).toEqual({
		x: 40,
		y: 532,
	});
});


function render(props: Partial<React.ComponentProps<typeof Transcript>> = {}): string {
	return renderToStaticMarkup(
		<Transcript entries={[]} stream={null} streamDone activeTools={new Map()} working={false} {...props} />,
	);
}

function countElements(html: string, selector: string): number {
	let count = 0;
	new HTMLRewriter()
		.on(selector, {
			element() {
				count++;
			},
		})
		.transform(html);
	return count;
}

it("keeps fork available while busy and leaves rewind disabled; hides fork on a read-only link", () => {
	expect(
		transcriptActionAvailability({
			canRewind: true,
			actionsEnabled: false,
			forkEnabled: true,
			onRewind: async () => {},
			onFork: async () => {},
		}),
	).toEqual({ rewind: false, fork: true });
	expect(
		transcriptActionAvailability({ canRewind: false, actionsEnabled: false, forkEnabled: false, onFork: async () => {} }),
	).toEqual({ rewind: false, fork: false });
});

it("exposes context actions on user prompt and assistant rows only when rewind is available", () => {
	const userSkill: SessionEntry = {
		type: "custom_message",
		id: "skill-user",
		parentId: "prompt-1",
		timestamp: TIMESTAMP,
		customType: "skill-prompt",
		content: "skill:review",
		display: true,
		attribution: "user",
	};
	const agentSkill: SessionEntry = { ...userSkill, id: "skill-agent", attribution: "agent" };
	const html = render({
		entries: [
			userEntry("prompt-1", "prompt"),
			userSkill,
			agentSkill,
			message("answer-1", assistant([{ type: "text", text: "answer" }])),
		],
		forkEnabled: true,
		canRewind: true,
		actionsEnabled: true,
		onRewind: async () => {},
		onFork: async () => {},
	});
	const row = (from: string, to?: string) =>
		html.slice(html.indexOf(`data-entry-id="${from}"`), to === undefined ? undefined : html.indexOf(`data-entry-id="${to}"`));
	const promptRow = row("prompt-1", "skill-user");
	const userSkillRow = row("skill-user", "skill-agent");
	const agentSkillRow = row("skill-agent", "answer-1");
	const answerRow = row("answer-1");
	expect(promptRow).toContain('aria-haspopup="menu"');
	expect(promptRow).toContain('tabindex="0"');
	expect(userSkillRow).toContain('tabindex="0"');
	expect(userSkillRow).toContain('aria-haspopup="menu"');
	expect(agentSkillRow).not.toContain('tabindex="0"');
	expect(agentSkillRow).not.toContain('aria-haspopup="menu"');
	expect(answerRow).toContain('aria-haspopup="menu"');
	expect(answerRow).toContain('tabindex="0"');
});

it("keeps dividers, markers and non-user custom messages free of context actions", () => {
	const base = { parentId: null, timestamp: TIMESTAMP } as const;
	const entries = [
		{ ...base, type: "compaction", id: "compaction-1", summary: "s", firstKeptEntryId: "x", tokensBefore: 10 },
		{ ...base, type: "branch_summary", id: "summary-1", fromId: "x", summary: "s" },
		{ ...base, type: "model_change", id: "model-1", model: "test/model" },
		{ ...base, type: "custom_message", id: "custom-1", customType: "note", content: "c", display: true },
	] as SessionEntry[];
	const html = render({
		entries,
		canRewind: true,
		actionsEnabled: true,
		onRewind: async () => {},
		onFork: async () => {},
	});
	expect(html).not.toContain('aria-haspopup="menu"');
});

it("offers no context actions to a guest that cannot rewind", () => {
	const html = render({
		entries: [message("reply", assistant([{ type: "text", text: "answer" }]))],
		canRewind: false,
		actionsEnabled: true,
		onRewind: async () => {},
		onFork: async () => {},
	});
	expect(html).not.toContain('aria-haspopup="menu"');
});

it("uses active args for a single running card, replacing the working shimmer", () => {
	const call = { type: "toolCall", id: "call", name: "probe_tool", arguments: { target: "stale-target" } } as const;
	const active: ActiveTool = {
		toolCallId: call.id,
		toolName: call.name,
		args: { target: "effective-target" },
		startedAt: 1,
	};
	const entries = [message("reply", assistant([call]))];
	const html = render({ entries, activeTools: new Map([[call.id, active]]), working: true });
	expect(countElements(html, ".tv-card")).toBe(1);
	expect(countElements(html, '[aria-label="running"]')).toBe(1);
	expect(html).toContain("effective-target");
	expect(html).not.toContain("stale-target");
	expect(html).not.toContain("thinking…");
	expect(render({ working: true })).toContain("thinking…");
});

it("renders both host strings and guest text blocks as user Markdown", () => {
	const html = render({
		entries: [
			userEntry("host", "Use `code`"),
			{
				type: "custom_message",
				id: "guest",
				parentId: "host",
				timestamp: TIMESTAMP,
				customType: "collab-prompt",
				content: [{ type: "text", text: "Guest uses **Markdown**" }],
				details: { from: "guest" },
				display: true,
			},
		],
	});
	expect(countElements(html, ".tr-row--user .tr-md code")).toBe(1);
	expect(countElements(html, ".tr-row--user .tr-md strong")).toBe(1);
});

it("exposes the prompt menu on user prompts only when Snapcompact is available", () => {
	const entries: SessionEntry[] = [
		userEntry("selected-prompt", "Select this prompt"),
		{
			type: "custom_message",
			id: "guest-prompt",
			parentId: "selected-prompt",
			timestamp: TIMESTAMP,
			customType: "collab-prompt",
			content: "Guest prompt",
			details: { from: "guest" },
			display: true,
		},
		message("reply", assistant([{ type: "text", text: "Done" }])),
	];

	const unavailable = render({ entries });
	const available = render({ entries, onSnapcompactFrom: () => {} });

	expect(countElements(unavailable, '[aria-haspopup="menu"]')).toBe(0);
	expect(countElements(available, '[aria-haspopup="menu"][tabindex="0"]')).toBe(2);
});

it("recomputes visible compaction titles from recorded metadata without displaying hidden custom messages", () => {
	const base = { parentId: null, timestamp: TIMESTAMP };
	const compact = {
		...base,
		type: "compaction" as const,
		firstKeptEntryId: "z",
		summary: "Earlier work",
		tokensBefore: 600,
	};
	const idle = {
		...base,
		type: "custom_message" as const,
		customType: IDLE_COMPACTION_MARKER_MESSAGE_TYPE,
		content: "Old idle marker",
		display: true,
		details: { method: "soft", trigger: "cold-resume", tokensBefore: 500, tokensAfter: 80 },
	};
	const handoff = {
		...base,
		type: "custom_message" as const,
		customType: "handoff",
		content: "Continue the earlier work",
		display: true,
	};
	const delta = { ...base, type: "custom" as const, customType: SHAKE_DELTA_TYPE };
	const html = render({
		entries: [
			{ ...compact, id: "c", method: "spotlight", tokensAfter: 50, warning: "Limited savings" },
			{ ...compact, id: "legacy" },
			{ ...idle, id: "i" },
			{ ...idle, id: "hidden-idle", display: false },
			{ ...handoff, id: "h" },
			{ ...handoff, id: "hidden-handoff", display: false, content: "Secret handoff" },
			{
				...delta,
				id: "s",
				data: { marker: { method: "shake", trigger: "shake", tokensBefore: 90, tokensAfter: 40 } },
			},
			{ ...delta, id: "old-delta", data: { edits: [] } },
		],
	});
	expect(html).toContain("🔦 Spotlit · 600 → 50 tokens · Limited savings");
	expect(html).toContain("📦 Compacted · 600 tokens");
	expect(html).toContain("🪶 Soft compacted ❄️ · 500 → 80 tokens");
	expect(html).toContain("🫨 Shaken · 90 → 40 tokens");
	expect(html).toContain("🤝 Handed off");
	expect(html).toContain("Continue the earlier work");
	expect(html).not.toContain("Old idle marker");
	expect(html).not.toContain("Secret handoff");
	expect(countElements(html, ".tr-divider")).toBe(4);
});

it("follows the tail when live, but preserves manual scroll until the next reconnect", () => {
	const element = { scrollTop: 0, scrollHeight: 1_000, clientHeight: 200 };
	const lock = { current: false };
	followTranscriptTail(element, lock, true);
	expect(lock.current).toBe(true);
	expect(element.scrollTop).toBe(1_000);

	element.scrollTop = 600;
	updateTranscriptTailLock(element, lock);
	expect(lock.current).toBe(false);
	element.scrollHeight = 1_200;
	followTranscriptTail(element, lock);
	expect(element.scrollTop).toBe(600);
	followTranscriptTail(element, lock, true);
	expect(lock.current).toBe(true);
	expect(element.scrollTop).toBe(1_200);
});

function userEntries(count: number): SessionEntry[] {
	return Array.from({ length: count }, (_, i) => ({
		type: "message",
		id: `m${i}`,
		parentId: i === 0 ? null : `m${i - 1}`,
		timestamp: "2026-07-15T00:00:00Z",
		message: { role: "user", content: `message-${i}-end`, timestamp: i },
	}));
}

it("mounts only the newest 100 entries and offers the rest", () => {
	const html = render({ entries: userEntries(250) });
	expect(countElements(html, ".tr-row--user")).toBe(100);
	expect(html).toContain("message-249-end");
	expect(html).toContain("message-150-end");
	expect(html).not.toContain("message-149-end");
	expect(html).toContain("show 150 earlier");
});

describe("Transcript earlier history", () => {
	const idle: HistoryState = { startId: "m0", hasEarlier: true, loading: false, error: null };
	const render = (history: HistoryState | null, entries: SessionEntry[] = []) =>
		renderToStaticMarkup(
			<Transcript
				entries={entries}
				stream={null}
				streamDone
				activeTools={new Map()}
				working={false}
				history={history}
				onLoadEarlier={() => {}}
			/>,
		);

	it("offers the host's earlier history only once every held entry is mounted", () => {
		expect(countElements(render(idle), ".tr-history button:not([disabled])")).toBe(1);
		expect(countElements(render({ ...idle, loading: true }), ".tr-history button[disabled] .tv-spin")).toBe(1);
		expect(countElements(render({ ...idle, hasEarlier: false }), ".tr-history")).toBe(0);
		expect(countElements(render(null), ".tr-history")).toBe(0);

		const held = render(idle, userEntries(250));
		expect(held).toContain("show 150 earlier");
		expect(countElements(held, ".tr-history")).toBe(0);
	});

	it("keeps the reader's row in place when a page is prepended", () => {
		// Rows 100px tall, stacked from y = 0 under a viewport scrolled by `scrollTop`.
		const view = {
			ids: Array.from({ length: 10 }, (_, i) => `tail${i}`),
			scrollTop: 150,
			clientHeight: 300,
			get scrollHeight() {
				return view.ids.length * 100;
			},
			getBoundingClientRect: () => ({ top: 0 }),
			querySelectorAll: () =>
				view.ids.map((id, i) => ({
					getAttribute: () => id,
					getBoundingClientRect: () => ({ top: i * 100 - view.scrollTop, bottom: (i + 1) * 100 - view.scrollTop }),
				})),
		};
		const lock = { current: true };
		updateTranscriptTailLock(view, lock);

		const anchor = captureScrollAnchor(view);
		expect(anchor).toEqual({ id: "tail1", offset: -50 });
		view.ids = ["page0", "page1", ...view.ids];
		expect(anchor !== null && restoreScrollAnchor(view, anchor)).toBe(true);
		expect(view.scrollTop).toBe(350);
		followTranscriptTail(view, lock);
		expect(view.scrollTop).toBe(350);

		// A fresh tail that no longer holds the row reports it gone.
		view.ids = view.ids.slice(5);
		expect(anchor !== null && restoreScrollAnchor(view, anchor)).toBe(false);
	});
});

describe("Transcript trimmed images", () => {
	it("shows a tile for a trimmed image until its original is loaded", () => {
		const record: CollabElided = {
			path: ["message", "content", 1],
			kind: "image",
			bytes: 120,
			hash: "i",
			mimeType: "image/png",
		};
		const held: SessionEntry = {
			type: "message",
			id: "u1",
			parentId: null,
			timestamp: "2026-09-24T00:00:01Z",
			message: {
				role: "user",
				content: [
					{ type: "text", text: "the layout is broken" },
					{ type: "text", text: "[image image/png, 120B not sent]" },
				],
				timestamp: 1,
			},
			collabElided: [record],
		};
		const render = (entry: SessionEntry) =>
			renderToStaticMarkup(
				<Transcript
					entries={[entry]}
					stream={null}
					streamDone
					activeTools={new Map()}
					working={false}
					host={{ loadFull: () => Promise.resolve(null) }}
				/>,
			);

		expect(countElements(render(held), ".tv-img-tile")).toBe(1);
		const loaded = render(applyElidedValue(held, record, { type: "image", mimeType: "image/png", data: "AAAA" }));
		expect(loaded).toContain('src="data:image/png;base64,AAAA"');
		expect(loaded).not.toContain("tv-img-tile");
	});
});
