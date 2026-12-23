/**
 * Locates where a forked agent's own transcript starts inside its session file.
 *
 * A side request's session file begins with a copy of the parent's history, then a `tan-fork-boundary`
 * record naming the child's own session id, then the child's own records. A guest that reads the file from
 * byte 0 would scroll through that copy, so the host serves the file from the end of the boundary record.
 * The boundary is written once, right after the copy: it is found by one forward scan that stops there, and
 * the result is kept per file so a poll does not read the history again.
 */
import type { FileHandle } from "node:fs/promises";
import { isRecord } from "@oh-my-pi/pi-utils";
import { TAN_FORK_BOUNDARY_CUSTOM_TYPE } from "../session/session-entries";

const SCAN_CHUNK_BYTES = 256 * 1024;
const NEWLINE = 0x0a;
const BOUNDARY_NEEDLE = Buffer.from(TAN_FORK_BOUNDARY_CUSTOM_TYPE);

interface ScanState {
	/** The file this state describes; another identity or a smaller file starts the scan over. */
	identity: string;
	/** Id of the file's own session; `null` when the file is not a fork (its header names no parent). */
	headerId: string | null | undefined;
	/** Offset of the first record not yet scanned: always the start of a record. */
	scanned: number;
	/** Offset just after the newline of the boundary record, once found. */
	end: number | undefined;
	/** Serialises scans of one file, so concurrent polls share the work. */
	queue: Promise<void>;
}

/** Whether `line` (without its newline) is the boundary record of the session `headerId`. */
function isOwnBoundary(line: Buffer, headerId: string): boolean {
	// Most records are far from it: a byte search spares parsing them.
	if (!line.includes(BOUNDARY_NEEDLE)) return false;
	try {
		const entry: unknown = JSON.parse(line.toString("utf-8"));
		// A copied history may hold the boundary of an earlier clone: only this file's own id counts.
		return (
			isRecord(entry) &&
			entry.type === "custom" &&
			entry.customType === TAN_FORK_BOUNDARY_CUSTOM_TYPE &&
			entry.data === headerId
		);
	} catch {
		return false;
	}
}

/** The id a fork's header carries, or `null` when the line is not the header of a session with a parent. */
function forkHeaderId(line: Buffer): string | null {
	try {
		const header: unknown = JSON.parse(line.toString("utf-8"));
		if (!isRecord(header) || header.type !== "session") return null;
		return typeof header.id === "string" && typeof header.parentSession === "string" ? header.id : null;
	} catch {
		return null;
	}
}

/** Per-file cache of fork boundary offsets. */
export class ForkBoundaryIndex {
	readonly #states = new Map<string, ScanState>();

	/**
	 * The offset where the agent's own records start in `file`, or 0 when the file has no boundary of its own
	 * (an ordinary subagent, or a fork whose boundary is not written yet).
	 *
	 * Only a reader whose cursor lies before the scanned part can be served from inside the copied history, so
	 * a file is scanned on a read from before what is scanned and on the first read. A scan reads from the open
	 * `handle` up to `size`, never past the boundary once found, and resumes where the last one stopped.
	 */
	async startOf(file: string, handle: FileHandle, identity: string, size: number, fromByte: number): Promise<number> {
		let state = this.#states.get(file);
		if (!state || state.identity !== identity || size < state.scanned) {
			state = { identity, headerId: undefined, scanned: 0, end: undefined, queue: Promise.resolve() };
			this.#states.set(file, state);
		}
		const current = state;
		const scan = current.queue.then(async () => {
			if (current.end !== undefined || current.headerId === null) return;
			if (current.scanned > 0 && fromByte >= current.scanned) return;
			await this.#scan(current, handle, size);
		});
		// A failed scan reaches its own caller; the next one must still run.
		current.queue = scan.catch(() => {});
		await scan;
		return current.end ?? 0;
	}

	async #scan(state: ScanState, handle: FileHandle, size: number): Promise<void> {
		const chunk = Buffer.allocUnsafe(SCAN_CHUNK_BYTES);
		// The bytes of the record being read, which no newline has ended yet.
		let pending: Buffer[] = [];
		let position = state.scanned;
		while (position < size) {
			const { bytesRead } = await handle.read(chunk, 0, Math.min(SCAN_CHUNK_BYTES, size - position), position);
			if (bytesRead === 0) return;
			let lineStart = 0;
			for (;;) {
				const newline = chunk.subarray(lineStart, bytesRead).indexOf(NEWLINE);
				if (newline < 0) break;
				const tail = chunk.subarray(lineStart, lineStart + newline);
				const line = pending.length > 0 ? Buffer.concat([...pending, tail]) : tail;
				pending = [];
				const next = position + lineStart + newline + 1;
				lineStart += newline + 1;
				if (state.scanned === 0 && state.headerId === undefined) {
					state.headerId = forkHeaderId(line);
					if (state.headerId === null) {
						state.scanned = next;
						return;
					}
				} else if (state.headerId && isOwnBoundary(line, state.headerId)) {
					state.end = next;
					state.scanned = next;
					return;
				}
				state.scanned = next;
			}
			if (lineStart < bytesRead) pending.push(Buffer.from(chunk.subarray(lineStart, bytesRead)));
			position += bytesRead;
		}
	}
}
