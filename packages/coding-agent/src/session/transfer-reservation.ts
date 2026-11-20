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
import { getAgentDir, isEnoent, isRecord } from "@oh-my-pi/pi-utils";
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

/** How long {@link isTransferFenced} reuses a reading of a reservation file. */
const FENCE_CACHE_MS = 250;
const FENCE_CACHE_LIMIT = 32;
const fenceCache = new Map<string, { checkedAt: number; status: TransferFence }>();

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
		if (isEnoent(error)) return { kind: "free" };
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
		fs.linkSync(staged, reservationFile(sessionId));
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "EEXIST") {
			const winner = claimExisting();
			if (winner) return winner;
		}
		throw error;
	} finally {
		fs.rmSync(staged, { force: true });
	}
	fenceCache.delete(sessionId);
	return reservation;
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
	const current = inspect(sessionId);
	if (current.kind === "free") return false;
	if (current.kind === "unreadable") throw reservedError(sessionId, current);
	if (!isHolder(current.reservation, operationId)) return false;
	try {
		fs.unlinkSync(reservationFile(sessionId));
	} catch (error) {
		if (isEnoent(error)) return false;
		throw error;
	}
	fenceCache.delete(sessionId);
	return true;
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
 * Whether `sessionId` carries a `source` reservation. The answer is cached for
 * {@link FENCE_CACHE_MS}, so input entry points can ask on every call; reserving or
 * releasing in this process refreshes it at once. An unreadable reservation file
 * fences: the session is not known to be free.
 */
export function isTransferFenced(sessionId: string): TransferFence {
	if (!SESSION_ID_RE.test(sessionId)) return { fenced: false };
	const now = Date.now();
	const cached = fenceCache.get(sessionId);
	if (cached && now >= cached.checkedAt && now - cached.checkedAt < FENCE_CACHE_MS) return cached.status;
	const current = inspect(sessionId);
	let status: TransferFence;
	if (current.kind === "free") status = { fenced: false };
	else if (current.kind === "unreadable") status = { fenced: true };
	else if (current.reservation.role === "source")
		status = { fenced: true, operationId: current.reservation.operationId };
	else status = { fenced: false };
	if (fenceCache.size >= FENCE_CACHE_LIMIT) fenceCache.clear();
	fenceCache.set(sessionId, { checkedAt: now, status });
	return status;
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
