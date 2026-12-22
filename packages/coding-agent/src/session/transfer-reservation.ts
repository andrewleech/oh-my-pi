/**
 * Transfer reservations: a durable claim on one session id while a send-to-host
 * operation moves it between machines.
 *
 * A reservation is the file `<agentDir>/session-transfer/reservations/<sessionId>.json`.
 * It is created atomically, never expires by time, and only its holder releases it.
 * A file that cannot be read or parsed counts as reserved: a reservation is never
 * treated as free because it looks damaged.
 *
 * {@link assertNotReserved} is the single check every open, resume, continue,
 * fork or claim of an existing session goes through (see `SessionManager`). The
 * operation that holds a reservation names itself either through `opts.operationId`
 * or, for code it calls indirectly, through {@link withReservationOperation}.
 */
import { AsyncLocalStorage } from "node:async_hooks";
import * as fs from "node:fs";
import * as path from "node:path";
import { getAgentDir, isEnoent, isRecord, withFileLockSync } from "@oh-my-pi/pi-utils";
import { SessionTransferError } from "./session-transfer";

export type TransferReservationRole = "source" | "destination";

export interface TransferReservation {
	sessionId: string;
	operationId: string;
	role: TransferReservationRole;
	createdAt: string;
	note?: string;
}

/** Ids name files; anything else cannot name a reservation. Matches the session id rule of archives. */
export const SESSION_ID_RE = /^[A-Za-z0-9_-]{1,128}$/;
const OPERATION_ID_RE = /^[A-Za-z0-9_.:-]{1,128}$/;
const ROLES: readonly TransferReservationRole[] = ["source", "destination"];

const ambientOperation = new AsyncLocalStorage<string>();

/** Link attempts a reservation makes while other reservers create and release the same file. */
const RESERVE_ATTEMPTS = 5;
/** Staging files of a crashed reserver older than this are removed. */
const STALE_STAGING_MS = 60 * 60 * 1000;

/**
 * Run `fn` as transfer operation `operationId`: every {@link assertNotReserved}
 * inside it, including those in code `fn` calls, treats that operation as the
 * reservation holder.
 */
export function withReservationOperation<T>(operationId: string, fn: () => T): T {
	assertOperationId(operationId);
	return ambientOperation.run(operationId, fn);
}

function assertOperationId(operationId: string): void {
	if (!OPERATION_ID_RE.test(operationId)) {
		throw new SessionTransferError("Invalid transfer operation id.", "other");
	}
}

function assertSessionId(sessionId: string): void {
	if (!SESSION_ID_RE.test(sessionId)) {
		throw new SessionTransferError(`Invalid session id "${sessionId}".`, "other");
	}
}

function reservationsDir(): string {
	return path.join(getAgentDir(), "session-transfer", "reservations");
}

function reservationFile(sessionId: string): string {
	return path.join(reservationsDir(), `${sessionId}.json`);
}

type Inspection =
	| { kind: "free" }
	| { kind: "held"; reservation: TransferReservation }
	| { kind: "unreadable"; file: string; reason: string };

function parseReservation(sessionId: string, text: string): TransferReservation | undefined {
	let value: unknown;
	try {
		value = JSON.parse(text);
	} catch {
		return undefined;
	}
	if (!isRecord(value)) return undefined;
	const { operationId, role, createdAt, note } = value;
	if (value.sessionId !== sessionId) return undefined;
	if (typeof operationId !== "string" || !OPERATION_ID_RE.test(operationId)) return undefined;
	if (!ROLES.some(candidate => candidate === role)) return undefined;
	if (typeof createdAt !== "string") return undefined;
	if (note !== undefined && typeof note !== "string") return undefined;
	const reservation: TransferReservation = {
		sessionId,
		operationId,
		role: role as TransferReservationRole,
		createdAt,
	};
	if (note !== undefined) reservation.note = note;
	return reservation;
}

function inspect(sessionId: string): Inspection {
	const file = reservationFile(sessionId);
	let text: string;
	try {
		text = fs.readFileSync(file, "utf8");
	} catch (error) {
		if (isEnoent(error)) {
			// A dangling symlink also makes readFile return ENOENT, but is not a free reservation.
			try {
				fs.lstatSync(file);
			} catch (statError) {
				if (isEnoent(statError)) return { kind: "free" };
				return {
					kind: "unreadable",
					file,
					reason: statError instanceof Error ? statError.message : String(statError),
				};
			}
		}
		return { kind: "unreadable", file, reason: error instanceof Error ? error.message : String(error) };
	}
	const reservation = parseReservation(sessionId, text);
	if (!reservation) return { kind: "unreadable", file, reason: "not a valid reservation record" };
	return { kind: "held", reservation };
}

function reservedError(sessionId: string, inspection: Exclude<Inspection, { kind: "free" }>): SessionTransferError {
	if (inspection.kind === "unreadable") {
		return new SessionTransferError(
			`Session ${sessionId} has a transfer reservation that cannot be read (${inspection.file}: ${inspection.reason}). Treating it as reserved; remove the file only after confirming no transfer is running.`,
			"reserved",
		);
	}
	const { operationId, role } = inspection.reservation;
	return new SessionTransferError(
		`Session ${sessionId} is reserved by transfer operation ${operationId} (${role}). Finish or recover that transfer first.`,
		"reserved",
	);
}

function isHolder(reservation: TransferReservation, operationId: string, role?: TransferReservationRole): boolean {
	return reservation.operationId === operationId && (role === undefined || reservation.role === role);
}

/**
 * Reserve `sessionId` for `operationId`. Repeating the call with the same
 * operation and role returns the existing reservation; any other holder, or an
 * unreadable reservation file, throws code `reserved`.
 */
export function reserveSession(
	sessionId: string,
	operationId: string,
	role: TransferReservationRole,
): TransferReservation {
	assertSessionId(sessionId);
	assertOperationId(operationId);
	if (!ROLES.includes(role)) throw new SessionTransferError(`Invalid reservation role "${role}".`, "other");

	const claimExisting = (): TransferReservation | undefined => {
		const current = inspect(sessionId);
		if (current.kind === "free") return undefined;
		if (current.kind === "held" && isHolder(current.reservation, operationId, role)) return current.reservation;
		throw reservedError(sessionId, current);
	};
	const existing = claimExisting();
	if (existing) return existing;

	const dir = reservationsDir();
	fs.mkdirSync(dir, { recursive: true });
	sweepStagedFiles(dir, sessionId);
	const reservation: TransferReservation = {
		sessionId,
		operationId,
		role,
		createdAt: new Date().toISOString(),
	};
	// Publish a complete file with a hard link: link(2) fails with EEXIST when
	// another reserver won, and readers never see a partly written record.
	const staged = path.join(dir, `.${sessionId}.${process.pid}.${crypto.randomUUID()}.tmp`);
	const fd = fs.openSync(staged, "wx", 0o600);
	try {
		fs.writeSync(fd, `${JSON.stringify(reservation)}\n`);
		fs.fsyncSync(fd);
	} finally {
		fs.closeSync(fd);
	}
	try {
		for (let attempt = 0; attempt < RESERVE_ATTEMPTS; attempt++) {
			try {
				fs.linkSync(staged, reservationFile(sessionId));
				return reservation;
			} catch (error) {
				if (!isEexist(error)) throw error;
			}
			// Lost the race: the same operation and role is idempotent, any other holder throws.
			// A winner that already released leaves the session free, so link again.
			const winner = claimExisting();
			if (winner) return winner;
		}
	} finally {
		fs.rmSync(staged, { force: true });
	}
	throw new SessionTransferError(
		`Could not reserve session ${sessionId}: its reservation kept changing. Try again.`,
		"reserved",
	);
}

function isEexist(error: unknown): boolean {
	return error instanceof Error && "code" in error && error.code === "EEXIST";
}

/**
 * Remove leftover staging files for `sessionId`: this process's own (none can be
 * in use between reserve calls) and any older than {@link STALE_STAGING_MS}. Best effort.
 */
function sweepStagedFiles(dir: string, sessionId: string): void {
	const prefix = `.${sessionId}.`;
	try {
		for (const name of fs.readdirSync(dir)) {
			if (!name.startsWith(prefix) || !name.endsWith(".tmp")) continue;
			const file = path.join(dir, name);
			const ownerPid = name.slice(prefix.length).split(".")[0];
			if (ownerPid === String(process.pid) || Date.now() - fs.statSync(file).mtimeMs > STALE_STAGING_MS) {
				fs.rmSync(file, { force: true });
			}
		}
	} catch {
		// A file that vanished or cannot be removed is another reserver's or not ours to clean.
	}
}

/**
 * Release the reservation of `sessionId` when `operationId` holds it. Returns
 * whether a reservation was removed; a reservation held by another operation
 * stays. An unreadable reservation file throws code `reserved`, since its
 * holder cannot be established.
 */
export function releaseSession(sessionId: string, operationId: string): boolean {
	assertSessionId(sessionId);
	assertOperationId(operationId);
	// Serialize all releases across the holder check and unlink. Reservers publish
	// with link(2), so they cannot replace a held file; a subsequent release must
	// recheck the holder after the preceding release has dropped this gate.
	const file = reservationFile(sessionId);
	const initial = inspect(sessionId);
	if (initial.kind === "free") return false;
	if (initial.kind === "unreadable") throw reservedError(sessionId, initial);
	return withFileLockSync(file, () => {
		const current = inspect(sessionId);
		if (current.kind === "free") return false;
		if (current.kind === "unreadable") throw reservedError(sessionId, current);
		if (!isHolder(current.reservation, operationId)) return false;
		try {
			fs.unlinkSync(file);
		} catch (error) {
			if (isEnoent(error)) return false;
			throw error;
		}
		return true;
	});
}

/** The reservation on `sessionId`, or `undefined` when free. An unreadable reservation file throws code `reserved`. */
export function readReservation(sessionId: string): TransferReservation | undefined {
	assertSessionId(sessionId);
	const current = inspect(sessionId);
	if (current.kind === "free") return undefined;
	if (current.kind === "unreadable") throw reservedError(sessionId, current);
	return current.reservation;
}

/**
 * Throw code `reserved` when `sessionId` is reserved by an operation other than
 * `opts.operationId` (or, without it, the operation from
 * {@link withReservationOperation}). An id that cannot name a reservation file is never reserved.
 */
export function assertNotReserved(sessionId: string, opts?: { operationId?: string }): void {
	if (!SESSION_ID_RE.test(sessionId)) return;
	const current = inspect(sessionId);
	if (current.kind === "free") return;
	const operationId = opts?.operationId ?? ambientOperation.getStore();
	if (current.kind === "held" && operationId !== undefined && isHolder(current.reservation, operationId)) return;
	throw reservedError(sessionId, current);
}

/** Whether a running session must refuse new user input because a transfer reserved it as the source. */
export interface TransferFence {
	fenced: boolean;
	/** The reserving operation; absent when the reservation file is unreadable. */
	operationId?: string;
}

/**
 * Whether `sessionId` carries a `source` reservation. Reads the reservation
 * file on every call, so a reservation made by
 * another process is seen at once. An unreadable reservation file fences: the
 * session is not known to be free.
 */
export function isTransferFenced(sessionId: string): TransferFence {
	if (!SESSION_ID_RE.test(sessionId)) return { fenced: false };
	const current = inspect(sessionId);
	if (current.kind === "unreadable") return { fenced: true };
	if (current.kind === "held" && current.reservation.role === "source") {
		return { fenced: true, operationId: current.reservation.operationId };
	}
	return { fenced: false };
}

/** Throw code `reserved` ("session is being transferred (operation <id>)") when {@link isTransferFenced} reports `sessionId` fenced. */
export function assertNotTransferFenced(sessionId: string): void {
	const { fenced, operationId } = isTransferFenced(sessionId);
	if (!fenced) return;
	throw new SessionTransferError(
		`session is being transferred (${operationId === undefined ? "reservation unreadable" : `operation ${operationId}`})`,
		"reserved",
	);
}
