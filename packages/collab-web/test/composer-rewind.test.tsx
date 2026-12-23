import { afterAll, afterEach, describe, expect, it } from "bun:test";
import type { ImageContent } from "@oh-my-pi/pi-wire";
import { Window } from "happy-dom";
import { act } from "react";
import type { Root } from "react-dom/client";
import type { GuestClient } from "../src/lib/client";
import type { CollabGuestEmbed } from "../src/lib/guest-embed";
import { encodeBase64Url } from "../src/lib/link";
import { PROMPT_FRAME_LIMIT_BYTES } from "../src/lib/prompt-images";
import { guestClient } from "./helpers/Ucollabweb1";

const window = new Window();
const originalGlobals = new Map<string, PropertyDescriptor | undefined>();
const globals: Record<string, unknown> = {
	window,
	document: window.document,
	navigator: window.navigator,
	DOMParser: window.DOMParser,
	Node: window.Node,
	Element: window.Element,
	HTMLElement: window.HTMLElement,
	HTMLIFrameElement: window.HTMLIFrameElement,
	SVGElement: window.SVGElement,
	Event: window.Event,
	FileReader: window.FileReader,
	File: window.File,
	IS_REACT_ACT_ENVIRONMENT: true,
	// Every picked file decodes as a 10x10 image.
	createImageBitmap: async () => ({ width: 10, height: 10, close: () => undefined }),
};
for (const [name, value] of Object.entries(globals)) {
	originalGlobals.set(name, Object.getOwnPropertyDescriptor(globalThis, name));
	Object.defineProperty(globalThis, name, { configurable: true, value, writable: true });
}
// A composer that keeps a prompt history derives its room id from the page hash.
window.location.hash = `#roomroomroom1234#${encodeBase64Url(new Uint8Array(32))}`;
const originalCreateObjectURL = URL.createObjectURL;
const originalRevokeObjectURL = URL.revokeObjectURL;
URL.createObjectURL = () => "blob:attachment";
URL.revokeObjectURL = () => undefined;

// react-dom decides at import time whether the `input` event drives onChange, so it must load
// after the DOM globals exist.
const { Composer } = await import("../src/components/shell/Composer");
const { createRoot } = await import("react-dom/client");

let root: Root | null = null;

afterEach(async () => {
	if (root) {
		const mounted = root;
		await act(async () => mounted.unmount());
		root = null;
	}
	window.document.body.innerHTML = "";
});

afterAll(() => {
	URL.createObjectURL = originalCreateObjectURL;
	URL.revokeObjectURL = originalRevokeObjectURL;
	for (const [name, descriptor] of originalGlobals) {
		if (descriptor) Object.defineProperty(globalThis, name, descriptor);
		else Reflect.deleteProperty(globalThis, name);
	}
});

type Sent = { text: string; images: readonly ImageContent[] | undefined };

/** A live guest client whose prompts are recorded instead of sealed and relayed. */
function liveClient(sent: Sent[]): GuestClient {
	const client = guestClient();
	client.sendPrompt = (text, images) => {
		sent.push({ text, images });
	};
	client.getSnapshot = () => ({ phase: "live", readOnly: false }) as ReturnType<GuestClient["getSnapshot"]>;
	return client;
}

function image(chars: number): ImageContent {
	return { type: "image", mimeType: "image/png", data: "A".repeat(chars) };
}

async function mount(client: GuestClient, images: ImageContent[], text?: string): Promise<HTMLElement> {
	const container = window.document.createElement("div");
	window.document.body.appendChild(container);
	root = createRoot(container as unknown as Element);
	await act(async () => {
		root?.render(
			<Composer
				client={client}
				phase="live"
				readOnly={false}
				uiRequest={null}
				working={false}
				queuedMessageCount={0}
				rewindDraft={{ id: 1, text, images }}
			/>,
		);
	});
	return container as unknown as HTMLElement;
}

function click(button: Element | null): Promise<void> {
	if (!button) throw new Error("button not rendered");
	return act(async () => {
		button.dispatchEvent(new window.MouseEvent("click", { bubbles: true, cancelable: true }) as unknown as Event);
		// Let image preparation (file reads) settle.
		await new Promise(resolve => setTimeout(resolve, 20));
	});
}

/** Attaches `file` through the hidden file input, as the picker would. */
async function attach(container: HTMLElement, file: File): Promise<void> {
	const input = container.querySelector('input[type="file"]') as HTMLInputElement;
	Object.defineProperty(input, "files", { configurable: true, value: [file] });
	await act(async () => {
		input.dispatchEvent(new window.Event("change", { bubbles: true }) as unknown as Event);
		// Let the decodability probe settle.
		await new Promise(resolve => setTimeout(resolve, 0));
	});
}

const sendButton = (container: HTMLElement) => container.querySelector("button.sh-btn-primary");
const placeholder = (container: HTMLElement) => container.querySelector("textarea")?.getAttribute("placeholder");

describe("Composer rewound images", () => {
	it("renders the restored images inside the input box", async () => {
		const container = await mount(liveClient([]), [image(10)]);
		const chips = container.querySelector(".sh-composer-inner .sh-rewind-images");
		expect(chips?.querySelectorAll("img").length).toBe(1);
	});

	it("sends restored images that fit the prompt limit", async () => {
		const sent: Sent[] = [];
		const container = await mount(liveClient(sent), [image(1000)]);
		await click(sendButton(container));
		expect(sent.length).toBe(1);
		expect(sent[0]?.images?.length).toBe(1);
	});

	it("refuses restored images that exceed the prompt limit", async () => {
		const sent: Sent[] = [];
		const container = await mount(liveClient(sent), [image(PROMPT_FRAME_LIMIT_BYTES)]);
		await click(sendButton(container));
		expect(sent).toEqual([]);
		expect(container.querySelector(".sh-attach-notice")?.textContent).toContain("over the");
		// Still restored, so the user can remove one and retry.
		expect(container.querySelectorAll(".sh-rewind-image").length).toBe(1);
	});

	it("counts restored images together with newly attached ones", async () => {
		const sent: Sent[] = [];
		// Each fits the limit on its own; with the attachment the prompt does not.
		const container = await mount(liveClient(sent), [image(PROMPT_FRAME_LIMIT_BYTES - 1000)]);
		await attach(
			container,
			new window.File([new Uint8Array(4000)], "new.png", { type: "image/png" }) as unknown as File,
		);
		expect(container.querySelectorAll(".sh-attachment").length).toBe(1);
		await click(sendButton(container));
		expect(sent).toEqual([]);
		expect(container.querySelector(".sh-attach-notice")?.textContent).toContain("over the");
	});

	it("hints that a message is optional once images are attached", async () => {
		const container = await mount(liveClient([]), [image(10)]);
		expect(placeholder(container)).toBe("Prompt the host agent…");
		await attach(
			container,
			new window.File([new Uint8Array(100)], "new.png", { type: "image/png" }) as unknown as File,
		);
		expect(placeholder(container)).toBe("Add a message, or send the images alone…");
	});
});

type SideSent = { text: string; images: readonly ImageContent[] | undefined };

/** A live guest client that advertises side requests and records them instead of relaying them. */
function sideRequestClient(sent: SideSent[]): GuestClient {
	const client = liveClient([]);
	client.getSnapshot = () =>
		({ phase: "live", readOnly: false, sideRequests: true, uiRequest: null }) as ReturnType<GuestClient["getSnapshot"]>;
	client.sendSideRequest = async (text, images) => {
		sent.push({ text, images });
		return { agentId: "child" };
	};
	return client;
}

const embed = () => (window as unknown as { ompCollabGuest?: CollabGuestEmbed }).ompCollabGuest;

describe("Composer side request with images", () => {
	it("stays available while the composer holds restored images", async () => {
		await mount(sideRequestClient([]), [image(10)], "look");
		expect(embed()?.sideRequests).toBe(true);
	});

	it("sends restored and attached images with the text, then clears them", async () => {
		const sent: SideSent[] = [];
		const container = await mount(sideRequestClient(sent), [image(1000)], "look into this");
		await attach(
			container,
			new window.File([new Uint8Array(100)], "new.png", { type: "image/png" }) as unknown as File,
		);
		await act(async () => {
			await embed()?.submitSideRequest();
		});
		expect(sent.length).toBe(1);
		expect(sent[0]?.text).toBe("look into this");
		expect(sent[0]?.images?.length).toBe(2);
		expect(sent[0]?.images?.[0]).toEqual(image(1000));
		expect(container.querySelectorAll(".sh-rewind-image").length).toBe(0);
		expect(container.querySelectorAll(".sh-attachment").length).toBe(0);
		expect(container.querySelector("textarea")?.value).toBe("");
	});

	it("refuses images over the prompt limit and keeps the draft and the images", async () => {
		const sent: SideSent[] = [];
		const container = await mount(sideRequestClient(sent), [image(PROMPT_FRAME_LIMIT_BYTES)], "look");
		let error: unknown;
		await act(async () => {
			await embed()
				?.submitSideRequest()
				.catch(e => {
					error = e;
				});
		});
		expect(String(error)).toContain("over the");
		expect(sent).toEqual([]);
		expect(container.querySelectorAll(".sh-rewind-image").length).toBe(1);
		expect(container.querySelector("textarea")?.value).toBe("look");
	});
});
