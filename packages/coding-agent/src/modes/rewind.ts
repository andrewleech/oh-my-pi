import type { ImageContent } from "@oh-my-pi/pi-ai";
import { isTranscriptEntry } from "../session/session-context";
import { isUserRequestEntry } from "../session/transcript/transcript-entry";
import type { InteractiveModeContext } from "./types";

export interface RewindResult {
	draft?: string;
	images?: ImageContent[];
	replaceDraft: boolean;
}

/** Move the active session to a transcript entry using the same semantics as the TUI rewind selector. */
export async function rewindToTranscriptEntry(ctx: InteractiveModeContext, entryId: string): Promise<RewindResult> {
	const entry = ctx.sessionManager.getEntry(entryId);
	if (!entry || !isTranscriptEntry(entry)) throw new Error("The selected prompt is no longer available");
	if (!ctx.sessionManager.getBranch().some(candidate => candidate.id === entryId))
		throw new Error("The selected prompt is no longer on the active branch");

	const isUserTarget = isUserRequestEntry(entry);
	if (entryId === ctx.sessionManager.getLeafId() && !isUserTarget) throw new Error("Already at this point");

	const draftEmpty = ctx.composer.text().trim().length === 0 && ctx.composer.pendingImages.length === 0;
	const replaceDraft = isUserTarget || draftEmpty;
	const result = await ctx.session.navigateTree(entryId, { summarize: false, requireIdle: true });
	if (result.cancelled) throw new Error("Navigation cancelled");
	await ctx.renderInitialMessages({ clearTerminalHistory: true });
	await ctx.reloadTodos();
	ctx.statusLine.refresh();
	return { draft: result.editorText, images: result.editorImages, replaceDraft };
}
