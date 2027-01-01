import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "node:fs";
import * as fsp from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { parseArgs } from "@oh-my-pi/pi-coding-agent/cli/args";
import { locateSessionFile } from "@oh-my-pi/pi-coding-agent/commands/session";
import { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
import { createSessionManager } from "@oh-my-pi/pi-coding-agent/main";
import { closeSessionIndex } from "@oh-my-pi/pi-coding-agent/session/session-index";
import { SessionManager } from "@oh-my-pi/pi-coding-agent/session/session-manager";
import { markSessionMoved, SessionTransferError } from "@oh-my-pi/pi-coding-agent/session/session-transfer";
import {
	assertNotReserved,
	isTransferFenced,
	readReservation,
	releaseSession,
	reserveSession,
	withReservationOperation,
} from "@oh-my-pi/pi-coding-agent/session/transfer-reservation";
import { getConfigRootDir, setAgentDir } from "@oh-my-pi/pi-utils";
import { makeAssistantMessage } from "./session-manager/helpers";

/** The `code` a synchronous call fails with, or `undefined` when it succeeds. */
function failureCode(fn: () => unknown): string | undefined {
	try {
		fn();
	} catch (error) {
		return error instanceof SessionTransferError ? error.code : "not-a-transfer-error";
	}
	return undefined;
}

/** The `code` a promise rejects with, or `undefined` when it resolves. */
async function rejectionCode(promise: Promise<unknown>): Promise<string | undefined> {
	try {
		await promise;
	} catch (error) {
		return error instanceof SessionTransferError ? error.code : "not-a-transfer-error";
	}
	return undefined;
}

describe("transfer reservations", () => {
	let root: string;
	let agentDir: string;
	let cwd: string;
	const originalAgentDir = process.env.PI_CODING_AGENT_DIR;

	beforeEach(async () => {
		root = await fsp.mkdtemp(path.join(os.tmpdir(), "omp-transfer-reservation-"));
		agentDir = path.join(root, "agent");
		cwd = path.join(root, "project");
		fs.mkdirSync(cwd, { recursive: true });
		setAgentDir(agentDir);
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

	function reservationPath(sessionId: string): string {
		return path.join(agentDir, "session-transfer", "reservations", `${sessionId}.json`);
	}

	async function savedSession(projectDir = cwd): Promise<{ file: string; id: string }> {
		fs.mkdirSync(projectDir, { recursive: true });
		const session = SessionManager.create(projectDir);
		session.appendMessage({ role: "user", content: "hello", timestamp: 1 });
		session.appendMessage(makeAssistantMessage());
		await session.flush();
		const file = session.getSessionFile();
		const id = session.getSessionId();
		if (!file) throw new Error("session has no file");
		await session.close();
		return { file, id };
	}

	describe("reserve and release", () => {
		it("keeps the first holder, repeats idempotently for the same operation and role, and refuses everyone else", () => {
			const first = reserveSession("sess-1", "op-a", "source");
			// A retry by the holder must neither move createdAt nor fail: workers retry after restarts.
			expect(reserveSession("sess-1", "op-a", "source")).toEqual(first);
			expect(failureCode(() => reserveSession("sess-1", "op-b", "source"))).toBe("reserved");
			expect(failureCode(() => reserveSession("sess-1", "op-a", "destination"))).toBe("reserved");
			expect(readReservation("sess-1")).toEqual(first);
		});

		it("lets only the holder release, after which the session can be reserved again", () => {
			reserveSession("sess-2", "op-a", "destination");
			expect(releaseSession("sess-2", "op-b")).toBe(false);
			expect(readReservation("sess-2")?.operationId).toBe("op-a");
			expect(releaseSession("sess-2", "op-a")).toBe(true);
			expect(readReservation("sess-2")).toBeUndefined();
			expect(releaseSession("sess-2", "op-a")).toBe(false);
			expect(reserveSession("sess-2", "op-b", "source").operationId).toBe("op-b");
		});

		it("does not release a successor installed after its initial holder inspection", () => {
			const id = "sess-handoff";
			const file = reservationPath(id);
			reserveSession(id, "op-a", "source");
			const read = fs.readFileSync;
			const spy = spyOn(fs, "readFileSync").mockImplementationOnce((...args: unknown[]) => {
				const old = Reflect.apply(read, fs, args);
				// A concurrent releaser removes A, then another operation reserves B.
				fs.unlinkSync(file);
				reserveSession(id, "op-b", "source");
				return old;
			});
			try {
				expect(releaseSession(id, "op-a")).toBe(false);
			} finally {
				spy.mockRestore();
			}
			expect(readReservation(id)?.operationId).toBe("op-b");
		});

		it("grants exactly one of several processes racing to reserve the same session", async () => {
			const script = path.join(root, "reserve-child.ts");
			const reservationModule = path.join(import.meta.dir, "../src/session/transfer-reservation.ts");
			await Bun.write(
				script,
				[
					`import { reserveSession } from ${JSON.stringify(reservationModule)};`,
					"try {",
					'\treserveSession("sess-race", process.argv[2], "source");',
					'\tconsole.log("won");',
					"} catch (error) {",
					'\tconsole.log(["lost", Reflect.get(error as object, "code")].join(":"));',
					"}",
					"",
				].join("\n"),
			);
			const children = Array.from({ length: 6 }, (_, index) =>
				Bun.spawn([process.execPath, script, `op-${index}`], {
					env: { ...process.env, PI_CODING_AGENT_DIR: agentDir },
					stdout: "pipe",
					stderr: "pipe",
				}),
			);
			const outputs = await Promise.all(
				children.map(async child => (await new Response(child.stdout).text()).trim()),
			);
			await Promise.all(children.map(child => child.exited));

			expect(outputs.filter(line => line === "won")).toHaveLength(1);
			expect(outputs.filter(line => line === "lost:reserved")).toHaveLength(5);
			expect(readReservation("sess-race")?.operationId).toBe(`op-${outputs.indexOf("won")}`);
		});

		it("rejects ids that cannot name a reservation file and never writes outside the reservations directory", () => {
			for (const id of ["../escape", "a/b", "", "x".repeat(129), "bad id"]) {
				expect(failureCode(() => reserveSession(id, "op-a", "source"))).toBe("other");
			}
			expect(failureCode(() => reserveSession("sess-3", "op a", "source"))).toBe("other");
			expect(fs.existsSync(path.join(agentDir, "session-transfer", "escape.json"))).toBe(false);
			// An id that cannot be reserved is never reported as reserved.
			expect(failureCode(() => assertNotReserved("../escape"))).toBeUndefined();
		});

		it("links again when the session was reserved and released between the failed link and the re-read", () => {
			// The first link fails as if another reserver had won; by the re-read that reserver has released.
			const link = spyOn(fs, "linkSync").mockImplementationOnce(() => {
				throw Object.assign(new Error("EEXIST: file already exists"), { code: "EEXIST" });
			});
			try {
				expect(reserveSession("sess-flap", "op-a", "source").operationId).toBe("op-a");
			} finally {
				link.mockRestore();
			}
			expect(readReservation("sess-flap")?.operationId).toBe("op-a");
		});

		it("removes this process's and hour-old staging files for the session and keeps everyone else's", () => {
			const dir = path.dirname(reservationPath("sess-s"));
			fs.mkdirSync(dir, { recursive: true });
			const own = path.join(dir, `.sess-s.${process.pid}.aaaa.tmp`);
			const old = path.join(dir, ".sess-s.999999.bbbb.tmp");
			const recentForeign = path.join(dir, ".sess-s.999998.cccc.tmp");
			const otherSession = path.join(dir, `.sess-other.${process.pid}.dddd.tmp`);
			for (const file of [own, old, recentForeign, otherSession]) fs.writeFileSync(file, "{}");
			const twoHoursAgo = new Date(Date.now() - 2 * 60 * 60 * 1000);
			fs.utimesSync(old, twoHoursAgo, twoHoursAgo);

			reserveSession("sess-s", "op-a", "source");

			expect(fs.existsSync(own)).toBe(false);
			expect(fs.existsSync(old)).toBe(false);
			expect(fs.existsSync(recentForeign)).toBe(true);
			expect(fs.existsSync(otherSession)).toBe(true);
		});
	});

	describe("damaged reservation files", () => {
		it("count as reserved for every reader and are never replaced", () => {
			const file = reservationPath("sess-bad");
			fs.mkdirSync(path.dirname(file), { recursive: true });
			fs.writeFileSync(file, '{"sessionId": "sess-bad", "operat');

			expect(failureCode(() => readReservation("sess-bad"))).toBe("reserved");
			expect(failureCode(() => assertNotReserved("sess-bad"))).toBe("reserved");
			// The holder cannot be proven, so even a named operation is refused.
			expect(failureCode(() => assertNotReserved("sess-bad", { operationId: "op-a" }))).toBe("reserved");
			expect(failureCode(() => reserveSession("sess-bad", "op-a", "source"))).toBe("reserved");
			expect(failureCode(() => releaseSession("sess-bad", "op-a"))).toBe("reserved");
			expect(fs.readFileSync(file, "utf8")).toBe('{"sessionId": "sess-bad", "operat');
		});

		it("fences when the reservation path cannot be traversed or is a dangling symlink", () => {
			const dir = path.dirname(reservationPath("sess-inaccessible"));
			fs.mkdirSync(path.dirname(dir), { recursive: true });
			fs.writeFileSync(dir, "not a directory");
			expect(isTransferFenced("sess-inaccessible")).toEqual({ fenced: true });
			fs.unlinkSync(dir);
			fs.mkdirSync(dir);
			fs.symlinkSync(path.join(agentDir, "missing"), reservationPath("sess-link"));
			expect(isTransferFenced("sess-link")).toEqual({ fenced: true });
			expect(failureCode(() => assertNotReserved("sess-link"))).toBe("reserved");
		});

		it("count as reserved when the record names another session", () => {
			const file = reservationPath("sess-moved");
			fs.mkdirSync(path.dirname(file), { recursive: true });
			fs.writeFileSync(
				file,
				JSON.stringify({
					sessionId: "other",
					operationId: "op-a",
					role: "source",
					createdAt: "2026-01-01T00:00:00Z",
				}),
			);
			expect(failureCode(() => assertNotReserved("sess-moved", { operationId: "op-a" }))).toBe("reserved");
		});
	});

	describe("assertNotReserved", () => {
		it("passes for a free session and for the holding operation, and refuses any other operation", async () => {
			expect(failureCode(() => assertNotReserved("sess-4"))).toBeUndefined();
			reserveSession("sess-4", "op-a", "source");

			expect(failureCode(() => assertNotReserved("sess-4"))).toBe("reserved");
			expect(failureCode(() => assertNotReserved("sess-4", { operationId: "op-b" }))).toBe("reserved");
			expect(failureCode(() => assertNotReserved("sess-4", { operationId: "op-a" }))).toBeUndefined();
			// Code called from a holder's command acts as that operation across awaits.
			await withReservationOperation("op-a", async () => {
				await fsp.stat(root);
				expect(failureCode(() => assertNotReserved("sess-4"))).toBeUndefined();
			});
			await withReservationOperation("op-b", async () => {
				await fsp.stat(root);
				expect(failureCode(() => assertNotReserved("sess-4"))).toBe("reserved");
			});
		});
	});

	describe("enforcement in SessionManager", () => {
		it("blocks open, setSessionFile, continueRecent and forkFrom of a reserved session until the holder acts or releases", async () => {
			const { file, id } = await savedSession();
			reserveSession(id, "op-a", "source");

			expect(await rejectionCode(SessionManager.open(file))).toBe("reserved");
			// The terminal breadcrumb still names the reserved session; a later create() would
			// replace it with a fresh-session boundary that continueRecent honours by design.
			expect(await rejectionCode(SessionManager.continueRecent(cwd))).toBe("reserved");
			const other = SessionManager.create(cwd);
			expect(await rejectionCode(other.setSessionFile(file))).toBe("reserved");
			await other.close();
			expect(await rejectionCode(SessionManager.forkFrom(file, cwd))).toBe("reserved");

			// The operation that holds the reservation can still open it.
			const opened = await withReservationOperation("op-a", () => SessionManager.open(file));
			expect(opened.getSessionId()).toBe(id);
			await opened.close();

			expect(releaseSession(id, "op-a")).toBe(true);
			const resumed = await SessionManager.open(file);
			expect(resumed.getSessionId()).toBe(id);
			await resumed.close();
		});

		it("lets the holder mark the session moved and refuses everyone else", async () => {
			const { file, id } = await savedSession();
			reserveSession(id, "op-a", "source");

			expect(await rejectionCode(markSessionMoved(file, "worker-host"))).toBe("reserved");
			await withReservationOperation("op-a", () => markSessionMoved(file, "worker-host"));
			releaseSession(id, "op-a");
			const reopened = await SessionManager.open(file);
			expect(reopened.getEntries().some(entry => entry.type === "custom_message")).toBe(true);
			await reopened.close();
		});
	});

	describe("startup resume of a reserved session", () => {
		it("lets implicit auto-resume start a new session with a warning, while explicit resume flags still fail", async () => {
			const { file, id } = await savedSession();
			reserveSession(id, "op-a", "source");

			const stderr = spyOn(process.stderr, "write").mockImplementation(() => true);
			let auto: SessionManager | undefined;
			let warning = "";
			try {
				auto = await createSessionManager(parseArgs([]), cwd, Settings.isolated({ autoResume: true }));
			} finally {
				warning = stderr.mock.calls.map(call => String(call[0])).join("");
				stderr.mockRestore();
			}
			expect(auto).toBeUndefined();
			expect(warning).toContain("not auto-resuming");
			expect(warning).toContain("operation op-a");

			const isolated = Settings.isolated({});
			expect(await rejectionCode(createSessionManager(parseArgs(["--continue"]), cwd, isolated))).toBe("reserved");
			expect(await rejectionCode(createSessionManager(parseArgs(["--resume", file]), cwd, isolated))).toBe(
				"reserved",
			);
			expect(await rejectionCode(createSessionManager(parseArgs(["--fork", file]), cwd, isolated))).toBe("reserved");
		});
	});

	describe("locateSessionFile", () => {
		it("finds a session filed under another project directory and ignores id prefixes", async () => {
			const { file, id } = await savedSession(path.join(root, "elsewhere"));

			const located = await locateSessionFile(id, cwd);
			expect(located.sessionFile).toBe(file);
			expect(path.dirname(file)).not.toBe(located.sessionDir);

			expect((await locateSessionFile(id.slice(0, 8), cwd)).sessionFile).toBeUndefined();
			expect(await rejectionCode(locateSessionFile("../x", cwd))).toBe("other");
		});

		it("prefers the copy in the project's own session directory over a newer copy elsewhere", async () => {
			const own = await savedSession(cwd);
			const elsewhere = await savedSession(path.join(root, "elsewhere"));
			const newerCopy = path.join(path.dirname(elsewhere.file), path.basename(own.file));
			fs.copyFileSync(own.file, newerCopy);

			expect((await locateSessionFile(own.id, cwd)).sessionFile).toBe(own.file);
		});
	});
});
