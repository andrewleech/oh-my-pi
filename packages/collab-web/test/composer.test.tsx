import { expect, it } from "bun:test";
import type { KeyboardEvent } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import {
	Composer,
	type ComposerProps,
	type PastedData,
	hasPromptContent,
	partitionImageFiles,
	pastedFiles,
	shouldSubmitOnEnter,
} from "../src/components/shell/Composer";
import { guestClient } from "./helpers/Ucollabweb1";

function render(uiRequest: ComposerProps["uiRequest"]): string {
	return renderToStaticMarkup(
		<Composer
			client={guestClient()}
			phase="live"
			readOnly={false}
			entries={[]}
			uiRequest={uiRequest}
			working
			queuedMessageCount={0}
			commands={null}
			command={null}
		/>,
	);
}

it("offers host choices and their descriptions to mobile guests", () => {
	const html = render({
		reqId: 1,
		kind: "select",
		title: "Continue?",
		options: ["Yes", { label: "No", description: "Stop here" }],
	});
	for (const label of ["Continue?", "Yes", "Stop here"]) expect(html).toContain(label);
});

/** Each option row's marker, in order ("" for a row without one). */
function markers(html: string): string[] {
	return [...html.matchAll(/<span class="sh-ask-option-marker">([^<]*)<\/span>/g)].map(match => match[1]!);
}

it("fills the radio row the host preselected, as the terminal does", () => {
	const html = render({
		reqId: 3,
		kind: "select",
		title: "Pick one",
		options: ["A", "B", "C"],
		initialIndex: 1,
		selectionMarker: "radio",
	});
	expect(markers(html)).toEqual(["○", "◉", "○"]);
	expect(html.match(/sh-ask-option-checked/g)?.length).toBe(1);
});

it("leaves action rows after markableCount without a marker", () => {
	const radio = render({
		reqId: 4,
		kind: "select",
		title: "Pick one",
		options: ["A", "B", "Other (type your own)", "Discuss in chat"],
		initialIndex: 0,
		selectionMarker: "radio",
		markableCount: 2,
	});
	expect(markers(radio)).toEqual(["◉", "○", "", ""]);
	const checkbox = render({
		reqId: 5,
		kind: "select",
		title: "Pick some",
		options: ["A", "B", "Next"],
		selectionMarker: "checkbox",
		checkedIndices: [1],
		markableCount: 2,
	});
	expect(markers(checkbox)).toEqual(["☐", "☑", ""]);
});

it("renders whole-form requests with a cancel action", () => {
	const html = render({
		reqId: 6,
		kind: "form",
		title: "Questions",
		html: '<form><label><input type="radio" name="answer" value="yes">Yes</label><label><input type="radio" name="answer" value="no">No</label></form>',
	});
	for (const label of ["Questions", "Other", "Submit", "Cancel"]) expect(html).toContain(label);
});

it("preserves a whitespace-only host editor draft and keeps submit enabled", () => {
	const html = render({ reqId: 2, kind: "editor", title: "Other", prefill: "   " });
	expect(html).toContain("Other");
	expect(html).toContain(">   </textarea>");
	expect(html).toContain("Submit");
	let enabled = false;
	new HTMLRewriter()
		.on('button[title="submit response"]:not([disabled])', {
			element() {
				enabled = true;
			},
		})
		.transform(html);
	expect(enabled).toBe(true);
});

it.each([
	["Enter", false, false, false, true],
	["Enter", true, false, false, false],
	["Enter", false, true, false, false],
	["Enter", false, false, true, false],
	["a", false, false, false, false],
])("submits %s with Shift=%s, native IME=%s, WebKit IME=%s: %s", (key, shiftKey, isComposing, webkit, submit) => {
	const event = { key, shiftKey, nativeEvent: { isComposing } } as KeyboardEvent<HTMLTextAreaElement>;
	expect(shouldSubmitOnEnter(event, webkit)).toBe(submit);
});

it.each([false, true])("shows attachment controls only for writable guests (readOnly=%s)", readOnly => {
	const html = renderToStaticMarkup(
		<Composer
			client={guestClient()}
			phase="live"
			readOnly={readOnly}
			uiRequest={null}
			working
			queuedMessageCount={0}
			commands={null}
			command={null}
		/>,
	);
	const found = { button: false, input: null as string | null };
	new HTMLRewriter()
		.on('button[aria-label="attach images"]', {
			element() {
				found.button = true;
			},
		})
		.on('input[type="file"]', {
			element(el) {
				found.input = `${el.getAttribute("accept")}|${el.hasAttribute("multiple")}`;
			},
		})
		.transform(html);
	expect(found).toEqual(readOnly ? { button: false, input: null } : { button: true, input: "image/*|true" });
});

it("leaves the prompt textarea enabled for a live writable guest so it keeps focus while a send prepares", () => {
	const html = render(null);
	const states: boolean[] = [];
	new HTMLRewriter()
		.on("textarea.sh-composer-input", {
			element(el) {
				states.push(el.hasAttribute("disabled"));
			},
		})
		.transform(html);
	expect(states).toEqual([false]);
});

it("lets a prompt go out with images alone but not with whitespace alone", () => {
	expect(hasPromptContent("", 0)).toBe(false);
	expect(hasPromptContent(" \n\t", 0)).toBe(false);
	expect(hasPromptContent("review this", 0)).toBe(true);
	expect(hasPromptContent("", 1)).toBe(true);
	expect(hasPromptContent("  ", 2)).toBe(true);
});

it("keeps image files and counts other files as ignored", () => {
	const png = new File(["x"], "shot.png", { type: "image/png" });
	const heic = new File(["x"], "photo.heic", { type: "image/heic" });
	const pdf = new File(["x"], "doc.pdf", { type: "application/pdf" });
	const unknown = new File(["x"], "blob");
	expect(partitionImageFiles([pdf, png, unknown, heic])).toEqual({ images: [png, heic], ignored: 2 });
});

it("distinguishes pasted image files from text", () => {
	const shot = new File(["x"], "image.png", { type: "image/png" });
	const clipboard = (text: string, files: File[], items: File[] = []): PastedData => ({
		files,
		items: items.map(file => ({ kind: "file", getAsFile: () => file })),
		getData: format => (format === "text/plain" ? text : ""),
	});
	expect(pastedFiles(clipboard("", [shot]))).toEqual([shot]);
	expect(pastedFiles(clipboard("", [], [shot]))).toEqual([shot]);
	expect(pastedFiles(clipboard("A1\tB1", [shot], [shot]))).toEqual([]);
	expect(pastedFiles(clipboard("https://example.com/a.png", [shot]))).toEqual([shot]);
	expect(pastedFiles(clipboard("see https://example.com/a.png", [shot]))).toEqual([]);
});

it("shows command availability and a finished result", () => {
	const html = renderToStaticMarkup(
		<Composer
			client={guestClient()}
			phase="live"
			readOnly={false}
			uiRequest={null}
			working={false}
			queuedMessageCount={0}
			commands={[{ name: "compact", source: "builtin" }]}
			command={{ reqId: 1, text: "/compact", status: "done", output: "compacted" }}
		/>,
	);
	expect(html).toContain("/ for commands");
	expect(html).toContain("compacted");
	expect(html).toContain("Dismiss command result");
});
