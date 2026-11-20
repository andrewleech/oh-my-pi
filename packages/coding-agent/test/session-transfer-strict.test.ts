import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as fsp from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { BlobStore } from "@oh-my-pi/pi-coding-agent/session/blob-store";
import type { FileEntry } from "@oh-my-pi/pi-coding-agent/session/session-entries";
import { closeSessionIndex } from "@oh-my-pi/pi-coding-agent/session/session-index";
import { findSessionFiles } from "@oh-my-pi/pi-coding-agent/session/session-listing";
import { loadEntriesFromFile } from "@oh-my-pi/pi-coding-agent/session/session-loader";
import { SessionManager } from "@oh-my-pi/pi-coding-agent/session/session-manager";
import {
	lastSessionTransfer,
	markSessionMoved,
	packSession,
	SessionTransferError,
	type SessionTransferErrorCode,
	unpackSession,
} from "@oh-my-pi/pi-coding-agent/session/session-transfer";
import { getBlobsDir, getConfigRootDir, setAgentDir } from "@oh-my-pi/pi-utils";
import { readArchiveEntries, writeArchive } from "@oh-my-pi/pi-utils/ar";
import { makeAssistantMessage } from "./session-manager/helpers";

const TEXT_DECODER = new TextDecoder();
const TEXT_ENCODER = new TextEncoder();

function userTexts(entries: FileEntry[]): string[] {
	const texts: string[] = [];
	for (const entry of entries) {
		if (entry.type !== "message") continue;
		const message = entry.message;
		if (message.role !== "user") continue;
		if (typeof message.content === "string") {
			texts.push(message.content);
			continue;
		}
		for (const block of message.content) if (block.type === "text") texts.push(block.text);
	}
	return texts;
}

/** Append a user turn (with an image of `fill` bytes when given) and an assistant reply. */
async function appendTurn(sessionFile: string, text: string, fill?: number): Promise<void> {
	const session = await SessionManager.open(sessionFile);
	session.appendMessage({
		role: "user",
		content:
			fill === undefined
				? text
				: [
						{ type: "text", text },
						{ type: "image", data: Buffer.alloc(4096, fill).toString("base64"), mimeType: "image/png" },
					],
		timestamp: Date.now(),
	});
	session.appendMessage(makeAssistantMessage());
	await session.flush();
	await session.close();
}

async function blobNames(archive: string): Promise<string[]> {
	const members = await readArchiveEntries({ path: archive, format: "tar" });
	return [...members.keys()].filter(name => name.startsWith("blobs/")).map(name => name.slice("blobs/".length));
}

async function expectTransferError(promise: Promise<unknown>, code: SessionTransferErrorCode): Promise<void> {
	const error = await promise.then(
		() => undefined,
		(caught: unknown) => caught,
	);
	expect(error).toBeInstanceOf(SessionTransferError);
	expect((error as SessionTransferError).code).toBe(code);
}

describe("omp session strict transfer", () => {
	let root: string;
	let agentA: string;
	let agentB: string;
	let cwdA: string;
	let cwdB: string;
	const originalAgentDir = process.env.PI_CODING_AGENT_DIR;

	beforeEach(async () => {
		root = fs.realpathSync(await fsp.mkdtemp(path.join(os.tmpdir(), "omp-session-transfer-strict-")));
		agentA = path.join(root, "agent-a");
		agentB = path.join(root, "agent-b");
		cwdA = path.join(root, "host-a", "project");
		cwdB = path.join(root, "host-b", "project");
		fs.mkdirSync(cwdA, { recursive: true });
		fs.mkdirSync(cwdB, { recursive: true });
		setAgentDir(agentA);
	});

	afterEach(async () => {
		closeSessionIndex();
		if (originalAgentDir) {
			setAgentDir(originalAgentDir);
		} else {
			setAgentDir(path.join(getConfigRootDir(), "agent"));
			delete process.env.PI_CODING_AGENT_DIR;
		}
		await fsp.rm(root, { recursive: true, force: true });
	});

	/** Host A session with one turn; returns its file and id. */
	async function sessionOnA(): Promise<{ file: string; id: string }> {
		const session = SessionManager.create(cwdA);
		session.appendMessage({ role: "user", content: "first", timestamp: 1 });
		session.appendMessage(makeAssistantMessage());
		await session.flush();
		const file = session.getSessionFile();
		const id = session.getSessionId();
		if (!file) throw new Error("session has no file");
		await session.close();
		return { file, id };
	}

	/** Copy `file` into host B's session directory under the same name, as an older copy of the session. */
	async function copyToB(file: string): Promise<string> {
		setAgentDir(agentB);
		const target = path.join(SessionManager.getDefaultSessionDir(cwdB), path.basename(file));
		await fsp.mkdir(path.dirname(target), { recursive: true });
		await fsp.copyFile(file, target);
		setAgentDir(agentA);
		return target;
	}

	/** Rewrite the session header of `file` with `fields`. */
	async function setHeaderFields(file: string, fields: Record<string, unknown>): Promise<void> {
		const lines = (await Bun.file(file).text()).split("\n");
		const index = lines.findIndex(line => line.startsWith('{"type":"session"'));
		if (index < 0) throw new Error("no session header line");
		lines[index] = JSON.stringify({ ...JSON.parse(lines[index]), ...fields });
		await Bun.write(file, lines.join("\n"));
	}

	describe("refusals leave the destination untouched", () => {
		it("refuses a diverged local copy before writing any blob", async () => {
			const { file, id } = await sessionOnA();
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			setAgentDir(agentB);
			const onB = await unpackSession(out, { cwd: cwdB, strict: true });
			await appendTurn(onB.sessionFile, "work on b");
			const bBefore = await Bun.file(onB.sessionFile).text();

			setAgentDir(agentA);
			await appendTurn(file, "work on a", 9);
			const back = path.join(root, "back.tar");
			await packSession(file, back);
			const known = new Set(await blobNames(out));
			const incomingNew = (await blobNames(back)).filter(hash => !known.has(hash));
			expect(incomingNew.length).toBeGreaterThan(0);

			setAgentDir(agentB);
			await expectTransferError(unpackSession(back, { cwd: cwdB, strict: true }), "diverged");

			expect(await findSessionFiles(id)).toEqual([onB.sessionFile]);
			expect(await Bun.file(onB.sessionFile).text()).toBe(bBefore);
			const blobs = new BlobStore(getBlobsDir());
			for (const hash of incomingNew) expect(await blobs.has(hash)).toBe(false);
		});

		it("refuses changed message content under the same entry ids, where the default unpack replaces", async () => {
			const { file, id } = await sessionOnA();
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			const onB = await copyToB(file);
			const members = await readArchiveEntries({ path: out, format: "tar" });
			const journal = TEXT_DECODER.decode(members.get("session.jsonl")).replace('"first"', '"edited"');
			members.set("session.jsonl", TEXT_ENCODER.encode(journal));
			const edited = path.join(root, "edited.tar");
			await writeArchive(edited, "tar", members);
			setAgentDir(agentB);
			const bBefore = await Bun.file(onB).text();

			await expectTransferError(unpackSession(edited, { cwd: cwdB, strict: true }), "diverged");
			expect(await Bun.file(onB).text()).toBe(bBefore);

			const lenient = await unpackSession(edited, { cwd: cwdB });
			expect(lenient.mode).toBe("replaced");
			expect(lenient.id).toBe(id);
			expect(userTexts(await loadEntriesFromFile(lenient.sessionFile))).toEqual(["edited"]);
		});

		it("refuses an older local copy until allowPrefixReplace is given", async () => {
			const { file, id } = await sessionOnA();
			const onB = await copyToB(file);
			await appendTurn(file, "second");
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			setAgentDir(agentB);
			const bBefore = await Bun.file(onB).text();

			await expectTransferError(
				unpackSession(out, { cwd: cwdB, strict: true }),
				"prefix-replace-requires-confirmation",
			);
			expect(await Bun.file(onB).text()).toBe(bBefore);

			const result = await unpackSession(out, { cwd: cwdB, strict: true, allowPrefixReplace: true });
			expect(result.mode).toBe("replaced");
			expect(result.id).toBe(id);
			expect(await findSessionFiles(id)).toEqual([result.sessionFile]);
			expect(userTexts(await loadEntriesFromFile(result.sessionFile))).toEqual(["first", "second"]);
		});

		it("replaces a local copy equal to the archive without confirmation", async () => {
			const { file, id } = await sessionOnA();
			await copyToB(file);
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			setAgentDir(agentB);

			const result = await unpackSession(out, { cwd: cwdB, strict: true });

			expect(result.mode).toBe("replaced");
			expect(await findSessionFiles(id)).toEqual([result.sessionFile]);
		});

		it("checks every project bucket, not only the destination cwd's", async () => {
			const { file } = await sessionOnA();
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			setAgentDir(agentB);
			const elsewhere = path.join(root, "host-b", "other");
			fs.mkdirSync(elsewhere, { recursive: true });
			const stray = await unpackSession(out, { cwd: elsewhere, strict: true });
			await appendTurn(stray.sessionFile, "stray work");

			await expectTransferError(unpackSession(out, { cwd: cwdB, strict: true }), "diverged");
			expect(userTexts(await loadEntriesFromFile(stray.sessionFile))).toEqual(["first", "stray work"]);
		});
	});

	describe("replay", () => {
		it("reports replayed without touching the copy its own operation placed", async () => {
			const { file, id } = await sessionOnA();
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			setAgentDir(agentB);
			const placed = await unpackSession(out, { cwd: cwdB, strict: true, operationId: "op-1" });
			expect(placed.mode).toBe("created");
			const pastSeconds = 1_700_000_000;
			await fsp.utimes(placed.sessionFile, pastSeconds, pastSeconds);
			const before = await fsp.stat(placed.sessionFile);
			const bytes = await Bun.file(placed.sessionFile).text();

			const replay = await unpackSession(out, { cwd: cwdB, strict: true, operationId: "op-1" });

			expect(replay).toEqual({ sessionFile: placed.sessionFile, id, mode: "replayed" });
			const after = await fsp.stat(placed.sessionFile);
			expect(after.mtimeMs).toBe(before.mtimeMs);
			expect(await Bun.file(placed.sessionFile).text()).toBe(bytes);

			// Work done after arrival does not turn the replay into a conflict.
			await appendTurn(placed.sessionFile, "after arrival");
			const later = await unpackSession(out, { cwd: cwdB, strict: true, operationId: "op-1" });
			expect(later.mode).toBe("replayed");
			expect(userTexts(await loadEntriesFromFile(placed.sessionFile))).toEqual(["first", "after arrival"]);
		});

		it("does not treat another operation's arrival as a replay", async () => {
			const { file } = await sessionOnA();
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			setAgentDir(agentB);
			await unpackSession(out, { cwd: cwdB, strict: true, operationId: "op-1" });

			await expectTransferError(unpackSession(out, { cwd: cwdB, strict: true, operationId: "op-2" }), "diverged");
		});
	});

	it("returns a session to its retained source without confirmation, and on again", async () => {
		const { file, id } = await sessionOnA();
		const out = path.join(root, "out.tar");
		await packSession(file, out, { operationId: "op-1" });
		await markSessionMoved(file, "host-b", { operationId: "op-1" });

		setAgentDir(agentB);
		const onB = await unpackSession(out, { cwd: cwdB, strict: true, operationId: "op-1" });
		await appendTurn(onB.sessionFile, "work on b");
		const back = path.join(root, "back.tar");
		await packSession(onB.sessionFile, back, { operationId: "op-2" });
		await markSessionMoved(onB.sessionFile, "host-a", { operationId: "op-2" });

		setAgentDir(agentA);
		const returned = await unpackSession(back, { cwd: cwdA, strict: true, operationId: "op-2" });
		expect(returned.mode).toBe("replaced");
		expect(returned.id).toBe(id);
		expect(userTexts(await loadEntriesFromFile(returned.sessionFile))).toEqual(["first", "work on b"]);

		await appendTurn(returned.sessionFile, "work on a");
		const again = path.join(root, "again.tar");
		await packSession(returned.sessionFile, again, { operationId: "op-3" });
		setAgentDir(agentB);
		const second = await unpackSession(again, { cwd: cwdB, strict: true, operationId: "op-3" });
		expect(second.mode).toBe("replaced");
		expect(await findSessionFiles(id)).toEqual([second.sessionFile]);
		expect(userTexts(await loadEntriesFromFile(second.sessionFile))).toEqual(["first", "work on b", "work on a"]);
	});

	describe("default unpack", () => {
		it("keeps its result modes and never reports a replay", async () => {
			const { file, id } = await sessionOnA();
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			setAgentDir(agentB);

			const created = await unpackSession(out, { cwd: cwdB, operationId: "op-1" });
			expect(created.mode).toBe("created");
			// The id-only prefix check sees the arrival marker as a local divergence.
			const forked = await unpackSession(out, { cwd: cwdB, operationId: "op-1" });
			expect(forked.mode).toBe("forked");
			expect(forked.id).not.toBe(id);
			expect(await findSessionFiles(id)).toEqual([created.sessionFile]);
		});
	});

	describe("markers", () => {
		it("record the operation id on arrival and departure, and omit it otherwise", async () => {
			const { file } = await sessionOnA();
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			await markSessionMoved(file, "host-b", { operationId: "op-7" });
			expect(lastSessionTransfer(await loadEntriesFromFile(file))).toEqual({
				kind: "departed",
				to: "host-b",
				operationId: "op-7",
			});

			setAgentDir(agentB);
			const placed = await unpackSession(out, { cwd: cwdB, strict: true, operationId: "op-7" });
			expect(lastSessionTransfer(await loadEntriesFromFile(placed.sessionFile))).toEqual({
				kind: "arrived",
				fromCwd: path.resolve(cwdA),
				cwd: path.resolve(cwdB),
				operationId: "op-7",
			});

			const plain = await sessionOnA();
			await markSessionMoved(plain.file, "host-b");
			const marker = lastSessionTransfer(await loadEntriesFromFile(plain.file));
			expect(marker && "operationId" in marker).toBe(false);
		});
	});

	describe("error codes", () => {
		it("classify a missing archive and an unsupported archive version", async () => {
			await expectTransferError(unpackSession(path.join(root, "absent.tar"), { cwd: cwdB }), "missing-input");

			const { file } = await sessionOnA();
			const out = path.join(root, "out.tar");
			await packSession(file, out);
			const members = await readArchiveEntries({ path: out, format: "tar" });
			const manifest = JSON.parse(TEXT_DECODER.decode(members.get("manifest.json")));
			members.set("manifest.json", TEXT_ENCODER.encode(JSON.stringify({ ...manifest, version: 2 })));
			const future = path.join(root, "future.tar");
			await writeArchive(future, "tar", members);
			await expectTransferError(unpackSession(future, { cwd: cwdB }), "invalid-archive");
		});
	});

	describe("pack result", () => {
		it("reports children, size, skipped symlinks and external references", async () => {
			const { file } = await sessionOnA();
			await setHeaderFields(file, { parentSession: "/home/user/main-parent.jsonl" });
			const artifacts = file.slice(0, -".jsonl".length);
			const child = (fields: Record<string, unknown>): string =>
				`${JSON.stringify({ type: "session", id: "sub", cwd: "/x", ...fields })}\n`;
			await Bun.write(
				path.join(artifacts, "0-Explore.jsonl"),
				child({
					parentSession: "/home/user/elsewhere/parent.jsonl",
					additionalDirectories: ["/home/user/extra"],
				}),
			);
			await Bun.write(
				path.join(artifacts, "nested", "1-Child.jsonl"),
				child({
					parentSession: path.join(artifacts, "0-Explore.jsonl"),
					previousSessionFiles: ["/home/user/old/prev.jsonl"],
				}),
			);
			await Bun.write(path.join(artifacts, "notes.jsonl"), "not a session header\n");
			await Bun.write(path.join(artifacts, "1.bash.log"), "build output");
			const target = path.join(root, "outside.log");
			await Bun.write(target, "outside");
			const link = path.join(artifacts, "link.log");
			fs.symlinkSync(target, link);

			const archive = path.join(root, "out.tar");
			const packed = await packSession(file, archive);

			expect(packed.children).toBe(2);
			expect(packed.bytes).toBe((await fsp.stat(archive)).size);
			expect(packed.skippedSymlinks).toEqual([link]);
			expect(packed.externalReferences).toEqual([
				"/home/user/elsewhere/parent.jsonl",
				"/home/user/extra",
				"/home/user/main-parent.jsonl",
				"/home/user/old/prev.jsonl",
			]);
			const members = await readArchiveEntries({ path: archive, format: "tar" });
			expect([...members.keys()].some(name => name.includes("link.log"))).toBe(false);
		});

		it("reports empty lists for a session without artifacts", async () => {
			const { file } = await sessionOnA();

			const packed = await packSession(file, path.join(root, "out.tar"));

			expect(packed.children).toBe(0);
			expect(packed.skippedSymlinks).toEqual([]);
			expect(packed.externalReferences).toEqual([]);
		});
	});
});
