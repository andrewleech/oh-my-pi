/**
 * Contract: while a transfer holds a running session as its `source`, the
 * session refuses every new user-originated input with "session is being
 * transferred (operation <id>)", and keeps running, flushing and shutting down
 * whatever is already in flight. Without a source reservation it behaves as before.
 */
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as fsp from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { Agent } from "@oh-my-pi/pi-agent-core";
import { createMockModel, type MockHandler, type MockModel } from "@oh-my-pi/pi-ai/providers/mock";
import { getBundledModel } from "@oh-my-pi/pi-catalog/models";
import { ModelRegistry } from "@oh-my-pi/pi-coding-agent/config/model-registry";
import { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
import { AgentSession } from "@oh-my-pi/pi-coding-agent/session/agent-session";
import { AuthStorage } from "@oh-my-pi/pi-coding-agent/session/auth-storage";
import { convertToLlm } from "@oh-my-pi/pi-coding-agent/session/messages";
import { SessionManager } from "@oh-my-pi/pi-coding-agent/session/session-manager";
import { SessionTransferError } from "@oh-my-pi/pi-coding-agent/session/session-transfer";
import {
	isTransferFenced,
	releaseSession,
	reserveSession,
} from "@oh-my-pi/pi-coding-agent/session/transfer-reservation";
import { getConfigRootDir, setAgentDir, TempDir } from "@oh-my-pi/pi-utils";

/** The refusal an input entry point rejected with, or `undefined` when it was accepted. */
async function refusal(work: () => Promise<unknown>): Promise<{ code: string; message: string } | undefined> {
	try {
		await work();
	} catch (error) {
		if (error instanceof SessionTransferError) return { code: error.code, message: error.message };
		throw error;
	}
	return undefined;
}

describe("transfer input fence", () => {
	let tempDir: TempDir;
	let authStorage: AuthStorage;
	let modelRegistry: ModelRegistry;
	let agentDir: string;
	let session: AgentSession | undefined;
	const originalAgentDir = process.env.PI_CODING_AGENT_DIR;

	beforeAll(async () => {
		tempDir = TempDir.createSync("@pi-transfer-fence-");
		authStorage = await AuthStorage.create(path.join(tempDir.path(), "auth.db"));
		authStorage.keys.setRuntime("anthropic", "test-key");
		modelRegistry = new ModelRegistry(authStorage, path.join(tempDir.path(), "models.yml"));
	});

	beforeEach(async () => {
		agentDir = await fsp.mkdtemp(path.join(os.tmpdir(), "omp-transfer-fence-"));
		setAgentDir(agentDir);
	});

	afterEach(async () => {
		await session?.dispose();
		session = undefined;
		if (originalAgentDir) {
			setAgentDir(originalAgentDir);
		} else {
			setAgentDir(path.join(getConfigRootDir(), "agent"));
			delete process.env.PI_CODING_AGENT_DIR;
		}
		await fsp.rm(agentDir, { recursive: true, force: true });
	});

	afterAll(() => {
		authStorage.close();
		tempDir.removeSync();
	});

	function createSession(responses: MockHandler[]): { session: AgentSession; mock: MockModel; id: string } {
		const mock = createMockModel({ responses });
		const agent = new Agent({
			getApiKey: () => "test-key",
			initialState: { model: getBundledModel("anthropic", "claude-sonnet-4-5")!, systemPrompt: ["Test"], tools: [] },
			convertToLlm,
			streamFn: mock.stream,
		});
		const sessionManager = SessionManager.inMemory();
		session = new AgentSession({
			agent,
			sessionManager,
			settings: Settings.isolated({ "compaction.enabled": false }),
			modelRegistry,
		});
		return { session, mock, id: sessionManager.getSessionId() };
	}

	describe("isTransferFenced", () => {
		it("fences only for a source reservation or an unreadable reservation file", () => {
			expect(isTransferFenced("sess-free")).toEqual({ fenced: false });

			reserveSession("sess-src", "op-a", "source");
			expect(isTransferFenced("sess-src")).toEqual({ fenced: true, operationId: "op-a" });
			expect(releaseSession("sess-src", "op-a")).toBe(true);
			expect(isTransferFenced("sess-src")).toEqual({ fenced: false });

			// The destination side holds a session that is not running here; it fences nothing.
			reserveSession("sess-dst", "op-a", "destination");
			expect(isTransferFenced("sess-dst")).toEqual({ fenced: false });

			const damaged = path.join(agentDir, "session-transfer", "reservations", "sess-bad.json");
			fs.mkdirSync(path.dirname(damaged), { recursive: true });
			fs.writeFileSync(damaged, "{not json");
			expect(isTransferFenced("sess-bad")).toEqual({ fenced: true });

			expect(isTransferFenced("../escape")).toEqual({ fenced: false });
		});
	});

	describe("without a source reservation", () => {
		it("accepts prompts as before, also while only the destination role is reserved", async () => {
			const { session, mock, id } = createSession([{ content: ["one"] }, { content: ["two"] }]);
			expect(await session.prompt("first")).toBe(true);
			await session.waitForIdle();

			reserveSession(id, "op-a", "destination");
			expect(await session.prompt("second")).toBe(true);
			await session.waitForIdle();

			expect(mock.calls).toHaveLength(2);
		});
	});

	describe("with a source reservation", () => {
		it("refuses prompt, resume, steer, follow-up, sendUserMessage and custom prompts, and calls no model", async () => {
			const { session, mock, id } = createSession([{ content: ["never"] }]);
			reserveSession(id, "op-a", "source");

			const entryPoints: Record<string, () => Promise<unknown>> = {
				prompt: () => session.prompt("hello"),
				resume: () => session.resume(),
				steer: () => session.steer("hello"),
				followUp: () => session.followUp("hello"),
				sendUserMessage: () => session.sendUserMessage("hello"),
				sendUserMessageQueued: () => session.sendUserMessage("hello", { deliverAs: "followUp" }),
				promptCustomMessage: () =>
					session.promptCustomMessage({
						customType: "collab-prompt",
						content: "hello",
						display: true,
						attribution: "user",
					}),
			};
			for (const [name, work] of Object.entries(entryPoints)) {
				expect({ name, ...(await refusal(work)) }).toEqual({
					name,
					code: "reserved",
					message: "session is being transferred (operation op-a)",
				});
			}

			expect(mock.calls).toHaveLength(0);
			expect(session.agent.state.messages).toHaveLength(0);
		});

		it("still takes agent-attributed and internal messages, so subagent returns and notices continue", async () => {
			const { session, id } = createSession([]);
			reserveSession(id, "op-a", "source");

			expect(
				await refusal(() => session.sendCustomMessage({ customType: "note", content: "internal", display: false })),
			).toBeUndefined();
			expect(session.agent.state.messages.map(message => message.role)).toEqual(["custom"]);
			expect(await refusal(() => session.followUp("hidden", undefined, { synthetic: true }))).toBeUndefined();
		});

		it("lets the turn in flight finish when the reservation lands mid-turn, then refuses the next prompt", async () => {
			let id = "";
			const {
				session,
				mock,
				id: sessionId,
			} = createSession([
				() => {
					reserveSession(id, "op-a", "source");
					return { content: ["finished"] };
				},
			]);
			id = sessionId;

			expect(await session.prompt("start")).toBe(true);
			await session.waitForIdle();
			expect(session.agent.state.messages.map(message => message.role)).toEqual(["user", "assistant"]);
			expect(mock.calls).toHaveLength(1);

			expect((await refusal(() => session.prompt("again")))?.code).toBe("reserved");
			expect(mock.calls).toHaveLength(1);
		});

		it("accepts input again once the reservation is released", async () => {
			const { session, mock, id } = createSession([{ content: ["back"] }]);
			reserveSession(id, "op-a", "source");
			expect((await refusal(() => session.prompt("blocked")))?.code).toBe("reserved");

			releaseSession(id, "op-a");
			expect(await session.prompt("open")).toBe(true);
			await session.waitForIdle();
			expect(mock.calls).toHaveLength(1);
		});
	});
});
