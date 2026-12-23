/**
 * Contract: a socket never lets work begun under an earlier connection touch a later one: a frame sealed across
 * an intentional close is not sent on the next connection, and a frame of a replaced connection that fails to
 * decrypt does not close its successor.
 */
import { afterEach, expect, it, vi } from "bun:test";
import { packEnvelope } from "../src/lib/link";
import { CollabSocket } from "../src/lib/socket";

const NativeWebSocket = globalThis.WebSocket;
const sockets: TestWebSocket[] = [];

class TestWebSocket {
	static readonly OPEN = 1;
	readyState = 1;
	binaryType = "";
	onopen: (() => void) | null = null;
	onclose: ((event: CloseEvent) => void) | null = null;
	onmessage: ((event: MessageEvent) => void) | null = null;
	onerror: (() => void) | null = null;
	sent: unknown[] = [];
	closed = false;

	constructor(_url: string) {
		sockets.push(this);
	}

	send(data: unknown): void {
		this.sent.push(data);
	}

	close(): void {
		this.closed = true;
	}
}

afterEach(() => {
	sockets.length = 0;
	Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: NativeWebSocket });
	vi.restoreAllMocks();
	vi.useRealTimers();
});

it("does not send a frame sealed across an intentional close", async () => {
	Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: TestWebSocket });
	const started = Promise.withResolvers<void>();
	const encrypted = Promise.withResolvers<ArrayBuffer>();
	const encrypt = vi.spyOn(crypto.subtle, "encrypt").mockImplementation(() => {
		started.resolve();
		return encrypted.promise;
	});
	const socket = new CollabSocket({ wsUrl: "wss://example.test", role: "guest", key: {} as CryptoKey });
	socket.connect();
	socket.send({ t: "prompt", text: "old" });
	await started.promise;
	socket.close();
	socket.connect();
	// A frame queued on the new connection seals behind the old one, so its arrival marks the old one's end.
	const delivered = Promise.withResolvers<void>();
	const next = sockets[1] as TestWebSocket;
	next.send = data => {
		next.sent.push(data);
		delivered.resolve();
	};
	encrypt.mockImplementation(() => Promise.resolve(new ArrayBuffer(16)));
	socket.send({ t: "abort" });
	encrypted.resolve(new ArrayBuffer(16));
	await delivered.promise;
	expect(next.sent).toHaveLength(1);
	socket.close();
});

it("does not close a new socket when an old frame fails to decrypt", async () => {
	vi.useFakeTimers();
	Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: TestWebSocket });
	const key = Promise.withResolvers<CryptoKey>();
	const socket = new CollabSocket({ wsUrl: "wss://example.test", role: "guest", key: key.promise });
	const closes: string[] = [];
	socket.onClose = reason => closes.push(reason);
	socket.connect();
	sockets[0]?.onmessage?.({ data: packEnvelope(0, new Uint8Array([1])) } as MessageEvent);
	await Promise.resolve();
	sockets[0]?.onclose?.({ code: 1006, reason: "lost" } as CloseEvent);
	vi.advanceTimersByTime(2_000);
	expect(sockets).toHaveLength(2);
	key.reject(new Error("old key failed"));
	await Promise.resolve();
	await Promise.resolve();
	await Promise.resolve();
	expect(sockets[1]?.closed).toBe(false);
	expect(closes).toEqual(["lost"]);
	socket.close();
});

it("announces each connection attempt, after any retry backoff", () => {
	vi.useFakeTimers();
	Object.defineProperty(globalThis, "WebSocket", { configurable: true, value: TestWebSocket });
	const socket = new CollabSocket({ wsUrl: "wss://example.test", role: "guest", key: {} as CryptoKey });
	let attempts = 0;
	socket.onConnecting = () => attempts++;
	socket.connect();
	expect(attempts).toBe(1);
	sockets[0]?.onclose?.({ code: 1006, reason: "lost" } as CloseEvent);
	expect(attempts).toBe(1);
	vi.advanceTimersByTime(60_000);
	expect(attempts).toBe(2);
	socket.close();
});
