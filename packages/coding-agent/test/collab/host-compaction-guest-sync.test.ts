/**
 * Contract: a joined guest's replicated model context matches the host's —
 * after a compaction (#9781), across entries guests never receive (tool start
 * records, /clear boundaries, parent cycles), and on a branch a tree move
 * created. A real host SessionManager broadcasts through CollabHost; a real
 * CollabGuestLink backed by a real AgentSession applies it.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, type Mock, spyOn } from "bun:test";
import * as os from "node:os";
import { Agent, type AgentMessage } from "@oh-my-pi/pi-agent-core";
import type { AssistantMessage, Model, ToolResultMessage } from "@oh-my-pi/pi-ai";
import { getBundledModel } from "@oh-my-pi/pi-catalog/models";
import { CollabGuestLink } from "@oh-my-pi/pi-coding-agent/collab/guest";
import { COLLAB_PROTO } from "@oh-my-pi/pi-coding-agent/collab/protocol";
import { CollabSocket } from "@oh-my-pi/pi-coding-agent/collab/relay-client";
import { ModelRegistry } from "@oh-my-pi/pi-coding-agent/config/model-registry";
import { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
import { AgentSession } from "@oh-my-pi/pi-coding-agent/session/agent-session";
import { TOOL_EXECUTION_START_CUSTOM_TYPE } from "@oh-my-pi/pi-coding-agent/session/exit-diagnostics";
import { SessionManager } from "@oh-my-pi/pi-coding-agent/session/session-manager";
import { tryAcquireSessionLease } from "@oh-my-pi/pi-coding-agent/session/session-storage";
import { refreshDirsFromEnv, TempDir } from "@oh-my-pi/pi-utils";
import { createAssistantMessage, createInMemoryAuthStorage } from "../helpers/agent-session-setup";
import { defer, guestContext, hostContext, runDeferred, startHost, until } from "../helpers/tcodingagen21";
import { FakeWebSocket, installInMemoryRelay, uninstallInMemoryRelay } from "./helpers/in-memory-relay";

// The guest writes its replica under getConfigRootDir(): keep it out of the real ~/.omp.
const homeDir = TempDir.createSync("@pi-collab-guest-home-");
const authStorage = createInMemoryAuthStorage();
let modelRegistry: ModelRegistry;
let model: Model;
let homedirSpy: Mock<typeof os.homedir>;

beforeAll(() => {
	homedirSpy = spyOn(os, "homedir").mockReturnValue(homeDir.path());
	refreshDirsFromEnv();
	installInMemoryRelay();
	authStorage.keys.setRuntime("anthropic", "test-key");
	modelRegistry = new ModelRegistry(authStorage);
	model = getBundledModel("anthropic", "claude-sonnet-4-5")!;
});

afterEach(runDeferred);

afterAll(async () => {
	uninstallInMemoryRelay();
	authStorage.close();
	homedirSpy.mockRestore();
	refreshDirsFromEnv();
	await homeDir.remove().catch(() => {});
});

/** Host `hostManager` and join it from a real guest session; returns that session. */
async function joinedGuest(hostManager: SessionManager): Promise<AgentSession> {
	const host = await startHost(hostContext({ sessionManager: hostManager }));
	const dir = TempDir.createSync("@pi-collab-guest-sync-");
	const manager = SessionManager.create(dir.path(), dir.path());
	const agent = new Agent({ initialState: { model, systemPrompt: ["Test"], tools: [], messages: [] } });
	const session = new AgentSession({ agent, sessionManager: manager, settings: Settings.isolated(), modelRegistry });
	const guest = new CollabGuestLink(guestContext({ sessionManager: manager, session }));
	defer(async () => {
		await guest.leave("test cleanup").catch(() => {});
		await session.dispose().catch(() => {});
		await dir.remove().catch(() => {});
	});
	await guest.join(host.link);
	return session;
}

/** What a model context holds of each message: its role and its content. */
const contextView = (messages: readonly AgentMessage[]) =>
	messages.map(message => ({ role: message.role, ...("content" in message && { content: message.content }) }));

/** Wait for the guest to hold `lastId`, then check its model context is the host's; returns the host's roles. */
async function expectHostContext(session: AgentSession, hostManager: SessionManager, lastId: string) {
	await until(() => session.sessionManager.getEntry(lastId) !== undefined, "guest never received the last entry");
	const hostContext = contextView(hostManager.buildSessionContext().messages);
	expect(contextView(session.messages)).toEqual(hostContext);
	return hostContext.map((message): string => message.role);
}

function seeded(...contents: string[]): { manager: SessionManager; ids: string[] } {
	const manager = SessionManager.inMemory();
	const ids = contents.map(content =>
		content === "reply"
			? manager.appendMessage(createAssistantMessage(content))
			: manager.appendMessage({ role: "user", content, timestamp: 0 }),
	);
	return { manager, ids };
}

function readResult(text: string): ToolResultMessage {
	return {
		role: "toolResult",
		toolCallId: "call-1",
		toolName: "read",
		content: [{ type: "text", text }],
		isError: false,
		timestamp: 3,
	};
}

/** One tool turn as AgentSession writes it, including the `tool_execution_start` record the host never sends. */
function appendToolTurn(manager: SessionManager): string {
	manager.appendMessage({ role: "user", content: "read a.txt", timestamp: 1 });
	const call: AssistantMessage = {
		...createAssistantMessage(""),
		content: [{ type: "toolCall", id: "call-1", name: "read", arguments: { path: "a.txt" } }],
		stopReason: "toolUse",
	};
	manager.appendMessage(call);
	manager.appendCustomEntry(TOOL_EXECUTION_START_CUSTOM_TYPE, {
		toolCallId: "call-1",
		toolName: "read",
		startedAt: new Date(0).toISOString(),
	});
	const toolId = manager.appendMessage(readResult("heavy tool output"));
	manager.appendMessage(createAssistantMessage("done"));
	return toolId;
}

const TOOL_TURN_ROLES = ["user", "user", "assistant", "toolResult", "assistant", "user"];

function makeGuestHarness() {
	const dir = TempDir.createSync("@pi-collab-guest-sync-");
	const manager = SessionManager.create(dir.path(), dir.path());
	const agent = new Agent({ initialState: { model, systemPrompt: ["Test"], tools: [], messages: [] } });
	const session = new AgentSession({ agent, sessionManager: manager, settings: Settings.isolated(), modelRegistry });
	const statuses: string[] = [];
	const ctx = guestContext({
		session,
		showStatus: (message: string) => statuses.push(message),
		showError: (message: string) => statuses.push(message),
		handleResumeSession: (path: string) => session.switchSession(path),
	});
	Object.defineProperty(ctx, "sessionManager", { get: () => session.sessionManager });
	const guest = new CollabGuestLink(ctx);
	defer(async () => {
		await guest.leave("test cleanup").catch(() => {});
		await session.dispose().catch(() => {});
		await dir.remove().catch(() => {});
	});
	return { ctx, guest, session, statuses };
}

for (const trigger of ["replacement hello", "host resync"] as const) {
	it(`restores a welcomed guest after a rejected ${trigger}, even if its notice is shed`, async () => {
		let hostTransport: CollabSocket | undefined;
		let guestTransport: CollabSocket | undefined;
		let hostWire: FakeWebSocket | undefined;
		let reject = false;
		let refusals = 0;
		let terminalAttempts = 0;
		const sendBatch = CollabSocket.prototype.sendBatch;
		const batchSpy = spyOn(CollabSocket.prototype, "sendBatch").mockImplementation(function (this: CollabSocket, ...args) {
			hostTransport = this;
			if (reject) {
				refusals++;
				args[0][Symbol.iterator]().return?.(undefined);
				return false;
			}
			return sendBatch.call(this, ...args);
		});
		const send = CollabSocket.prototype.send;
		const sendSpy = spyOn(CollabSocket.prototype, "send").mockImplementation(function (this: CollabSocket, frame, peer) {
			if (typeof frame !== "string" && frame.t === "hello") guestTransport = this;
			if (typeof frame !== "string" && frame.t === "bye" && frame.reason.includes("backlog is full")) terminalAttempts++;
			return send.call(this, frame, peer);
		});
		const wireSend = FakeWebSocket.prototype.send;
		const wireSpy = spyOn(FakeWebSocket.prototype, "send").mockImplementation(function (this: FakeWebSocket, data) {
			if (this.role === "host") hostWire = this;
			return wireSend.call(this, data);
		});
		defer(() => { batchSpy.mockRestore(); sendSpy.mockRestore(); wireSpy.mockRestore(); });
		const manager = SessionManager.inMemory();
		manager.appendMessage({ role: "user", content: "host", timestamp: Date.now() });
		const host = await startHost(hostContext({ sessionManager: manager }));
		const harness = makeGuestHarness();
		harness.ctx.sessionManager.appendMessage({ role: "user", content: "local", timestamp: Date.now() });
		const localPath = harness.ctx.sessionManager.getSessionFile();
		if (!localPath) throw new Error("local session has no file");
		expect(await Bun.file(localPath).exists()).toBe(false);
		await harness.guest.join(host.link);
		expect(await Bun.file(localPath).exists()).toBe(true);
		expect(harness.ctx.collabGuest).toBe(harness.guest);
		expect(harness.session.messages.some(message => "content" in message && message.content === "host")).toBe(true);
		hostWire!.bufferedAmount = 64 * 1024;
		reject = true;
		if (trigger === "replacement hello") {
			guestTransport!.send({ t: "hello", proto: COLLAB_PROTO, name: "guest", compactionFragments: true });
		} else {
			hostTransport!.onBacklogDropped!();
		}
		await until(() => refusals > 0 && terminalAttempts > 0);
		// Fill this peer's queue to discard the admitted terminal notice.
		for (let i = 0; i < 32; i++) hostTransport!.send({ t: "error", message: `queued ${i}` }, 1);
		guestTransport!.send({ t: "hello", proto: COLLAB_PROTO, name: "guest" });
		guestTransport!.send({ t: "prompt", text: "not accepted" });
		await until(() => terminalAttempts >= 2);
		hostWire!.bufferedAmount = 0;
		await until(() => harness.ctx.collabGuest === undefined);
		expect(harness.statuses).toContain("Collab session ended (Collab transfer backlog is full; reconnect to resync.)");
		expect(harness.session.sessionManager.getSessionFile()).toBe(localPath);
		expect(harness.session.messages.some(message => "content" in message && message.content === "local")).toBe(true);
		expect(host.stopped).toBe(false);
	}, 20_000);
}

describe("collab host compaction → guest sync (#9781)", () => {
	it("collapses the guest's context behind the summary, keeping its own replica id and lease across the resync", async () => {
		const {
			manager: hostManager,
			ids: [, , keptId],
		} = seeded("first", "reply", "keep");
		const session = await joinedGuest(hostManager);
		await until(() => session.messages.length === 3, "snapshot never replicated");
		expect(session.messages.map(m => ("content" in m && typeof m.content === "string" ? m.content : m.role))).toEqual(
			["first", "assistant", "keep"],
		);

		// The lease is keyed by session id: sharing the host's would let a guest displace the host.
		const replicaId = session.sessionManager.getSessionId();
		expect(replicaId).not.toBe(hostManager.getSessionId());
		expect(session.sessionManager.getHeader()?.parentSession).toBe(hostManager.getSessionId());
		// `omp gc` probes this lease: an idle joined guest's replica is live.
		const leaseFree = () => {
			const probe = tryAcquireSessionLease(replicaId);
			probe?.release();
			return probe !== null;
		};
		expect(leaseFree()).toBe(false);

		hostManager.appendCompaction("SUMMARY", undefined, keptId, 100);
		await until(() => session.messages[0]?.role === "compactionSummary", "compaction never applied");
		expect(session.messages).toHaveLength(2);
		expect(session.messages).toMatchObject([
			{ role: "compactionSummary", summary: "SUMMARY" },
			{ role: "user", content: "keep" },
		]);
		expect(session.sessionManager.getSessionId()).toBe(replicaId);
		expect(leaseFree()).toBe(false);

		// A live message after compaction builds on the compacted base, not the stale history.
		const afterId = hostManager.appendMessage({ role: "user", content: "after", timestamp: 0 });
		expect(await expectHostContext(session, hostManager, afterId)).toEqual(["compactionSummary", "user", "user"]);
	});
});

describe("collab host → guest: entries linked past entries guests never receive", () => {
	it("keeps the whole context of a tool turn the host appends live", async () => {
		const { manager } = seeded("seed");
		const session = await joinedGuest(manager);
		await until(() => session.messages.length === 1, "snapshot never replicated");
		appendToolTurn(manager);
		const lastId = manager.appendMessage({ role: "user", content: "after", timestamp: 9 });
		expect(await expectHostContext(session, manager, lastId)).toEqual(TOOL_TURN_ROLES);
		expect(contextView(session.buildDisplaySessionContext().messages)).toEqual(contextView(session.messages));
	});

	it("gives a joining guest the whole context of a session whose tool result's parent the host never sends", async () => {
		const { manager } = seeded("seed");
		appendToolTurn(manager);
		const lastId = manager.appendMessage({ role: "user", content: "after", timestamp: 9 });
		const session = await joinedGuest(manager);
		expect(await expectHostContext(session, manager, lastId)).toEqual(TOOL_TURN_ROLES);
		expect(contextView(session.buildDisplaySessionContext().messages)).toEqual(contextView(session.messages));
	});

	it("keeps the kept tool turn in the guest's context when the host compacts after it", async () => {
		const { manager } = seeded("seed");
		const session = await joinedGuest(manager);
		await until(() => session.messages.length === 1, "snapshot never replicated");
		const keptId = manager.appendMessage({ role: "user", content: "keep", timestamp: 1 });
		appendToolTurn(manager);
		manager.appendCompaction("SUMMARY", undefined, keptId, 100);
		const lastId = manager.appendMessage({ role: "user", content: "after", timestamp: 9 });
		expect(await expectHostContext(session, manager, lastId)).toEqual(["compactionSummary", ...TOOL_TURN_ROLES]);
	});

	// Answering an `ask` again from `/tree` puts a second result under the call's start record.
	it("gives a joining guest the host's branch after a tree move answers a tool call again", async () => {
		const { manager } = seeded("seed");
		const toolStartId = manager.getEntry(appendToolTurn(manager))?.parentId;
		if (!toolStartId) throw new Error("Expected the tool result's parent");
		manager.branch(
			manager.appendMessageToBranch(readResult("answered again"), toolStartId, { preserveActiveLeaf: false }),
		);
		const lastId = manager.appendMessage({ role: "user", content: "after", timestamp: 9 });
		const session = await joinedGuest(manager);
		expect(await expectHostContext(session, manager, lastId)).toEqual([
			"user",
			"user",
			"assistant",
			"toolResult",
			"user",
		]);
	});

	it("gives a joining guest only the conversation after the host's /clear", async () => {
		const { manager } = seeded("before clear", "reply");
		manager.appendResetBoundary();
		const lastId = manager.appendMessage({ role: "user", content: "after clear", timestamp: 1 });
		const session = await joinedGuest(manager);
		await expectHostContext(session, manager, lastId);
		expect(contextView(session.messages)).toEqual([{ role: "user", content: "after clear" }]);
	});

	// A walk that loops runs synchronously, so no timer can end it; the runner's process timeout does.
	it("gives a joining guest the message under a parent cycle of entries guests never receive", async () => {
		const manager = SessionManager.inMemory();
		const timestamp = new Date(0).toISOString();
		manager.ingestReplicatedEntry({ type: "custom", customType: "corrupt", id: "c1", parentId: "c2", timestamp });
		manager.ingestReplicatedEntry({ type: "custom", customType: "corrupt", id: "c2", parentId: "c1", timestamp });
		manager.ingestReplicatedEntry({
			type: "message",
			id: "m1",
			parentId: "c1",
			timestamp,
			message: { role: "user", content: "under the cycle", timestamp: 0 },
		});
		const session = await joinedGuest(manager);
		await until(() => session.sessionManager.getEntry("m1") !== undefined, "guest never received m1");
		expect(contextView(session.messages)).toEqual([{ role: "user", content: "under the cycle" }]);
	});
});
