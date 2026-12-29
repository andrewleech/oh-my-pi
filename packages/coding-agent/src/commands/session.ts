/**
 * Hand a session to another machine, or check who owns it.
 *
 * `omp session pack <session> <out.tar>` writes a self-contained archive,
 * `omp session unpack <archive.tar> --cwd <dir>` lands it in `<dir>`'s session
 * directory (printing the session file path as the only stdout line),
 * `omp session import-claude <transcript.jsonl> --cwd <dir>` copies the
 * conversation into `<dir>`'s session directory and prints its new path,
 * `omp session moved <session> --label <text>` marks the copy left behind stale
 * so resuming it forks instead of continuing it,
 * `omp session reserve|release|reservation <id>` manage the transfer reservation
 * that keeps ordinary resumes away from a session while a transfer runs,
 * `omp session locate <id> --cwd <dir>` finds a session's journal file, and
 * `omp session lease --json -- <id>...` reports which sessions a running omp owns
 * without taking their ownership leases.
 *
 * With `--json`, every action except `lease` prints exactly one JSON object on
 * stdout and diagnostics on stderr. A {@link SessionTransferError} prints
 * `{ok: false, code, message}` and exits 2.
 */
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { isEnoent, isEnotdir } from "@oh-my-pi/pi-utils";
import chalk from "@oh-my-pi/pi-utils/chalk";
import { Args, CliUsageError, Command, Flags } from "@oh-my-pi/pi-utils/cli";
import { sessionHelp as commandHelp } from "../cli/command-help";
import { resolveSessionFileArg } from "../cli/session-arg";
import { ClaudeSessionStore } from "../session/claude-session-store";
import { findSessionFiles } from "../session/session-listing";
import { readSessionHeaderId } from "../session/session-loader";
import { SessionManager, SessionMoveRefusedError } from "../session/session-manager";
import { probeSessionLeases } from "../session/session-storage";
import {
	markSessionMoved,
	packSession,
	SessionTransferError,
	unpackSession,
	type UnpackMode,
} from "../session/session-transfer";
import {
	isTransferFenced,
	readReservation,
	releaseSession,
	reserveSession,
	SESSION_ID_RE,
	type TransferReservation,
	withReservationOperation,
} from "../session/transfer-reservation";

const ACTIONS = [
	"pack",
	"unpack",
	"moved",
	"reserve",
	"release",
	"reservation",
	"fence-status",
	"locate",
	"lease",
	"import-claude",
] as const;
type SessionAction = (typeof ACTIONS)[number];

const USAGE: Record<SessionAction, string> = {
	pack: "omp session pack <session> (<out.tar> | -o <out.tar>) [--operation <id>] [--json]",
	unpack:
		"omp session unpack <archive.tar> --cwd <dir> [--strict [--allow-prefix-replace]] [--operation <id>] [--json]",
	moved: "omp session moved <session> --label <text> [--operation <id>] [--json]",
	reserve: "omp session reserve <session-id> --operation <id> --role source|destination [--json]",
	release: "omp session release <session-id> --operation <id> [--json]",
	reservation: "omp session reservation <session-id> [--json]",
	"fence-status": "omp session fence-status <session-id> [--json]",
	locate: "omp session locate <session-id> --cwd <dir> [--json]",
	lease: "omp session lease [--json] -- <session-id>...",
	"import-claude": "omp session import-claude <transcript.jsonl> --cwd <dir> [--json]",
};

/** The actions each flag applies to; a flag given to any other action is a usage error. */
const FLAG_ACTIONS: Record<string, readonly SessionAction[]> = {
	cwd: ["unpack", "locate", "import-claude"],
	label: ["moved"],
	to: ["moved"],
	operation: ["pack", "unpack", "moved", "reserve", "release"],
	role: ["reserve"],
	strict: ["unpack"],
	"allow-prefix-replace": ["unpack"],
	output: ["pack"],
};

const UNPACK_NOTE: Record<UnpackMode, string> = {
	created: "Unpacked session",
	replaced: "Replaced the local copy of this session",
	forked: "The local copy of this session diverged; unpacked as a fork",
	replayed: "This operation already unpacked the session; nothing changed",
};

function isSessionAction(value: string): value is SessionAction {
	return ACTIONS.some(action => action === value);
}

/** What an action produced: the `--json` object, plus the human-mode stdout text and stderr notes. */
interface ActionResult {
	json: Record<string, unknown>;
	stdout?: string;
	notes?: string[];
	/** Stderr notes printed in human mode only. */
	humanNotes?: string[];
	/** Exit code in human mode; JSON mode reports absence as `null` fields with exit 0. */
	humanExitCode?: number;
}

interface ActionOptions {
	cwd?: string;
	label?: string;
	operation?: string;
	role?: string;
	output?: string;
	strict: boolean;
	allowPrefixReplace: boolean;
}

/**
 * Probe each id's ownership lease without taking it. JSON consumers (omp-web)
 * get `{held, unknown}`; ids in neither list are free, including ids that name
 * no session.
 */
function printSessionLeases(sessionIds: string[], json: boolean): void {
	const report = probeSessionLeases(sessionIds);
	if (json) {
		process.stdout.write(`${JSON.stringify(report)}\n`);
		return;
	}
	for (const id of report.held) process.stdout.write(`held\t${id}\n`);
	for (const id of report.unknown) process.stdout.write(`unknown\t${id}\n`);
}

/**
 * The journal file of session `sessionId`, searched in every project bucket and
 * in `cwd`'s own session directory. A copy in `cwd`'s directory wins, then the
 * most recently modified one. `sessionFile` is `undefined` when no copy exists.
 */
export async function locateSessionFile(
	sessionId: string,
	cwd: string,
): Promise<{ sessionFile: string | undefined; sessionDir: string }> {
	if (!SESSION_ID_RE.test(sessionId)) throw new SessionTransferError(`Invalid session id "${sessionId}".`, "other");
	const sessionDir = path.resolve(SessionManager.getDefaultSessionDir(cwd));
	const candidates = new Set((await findSessionFiles(sessionId)).map(file => path.resolve(file)));
	try {
		for await (const name of new Bun.Glob(`*_${sessionId}.jsonl`).scan({ cwd: sessionDir, followSymlinks: true })) {
			candidates.add(path.resolve(sessionDir, name));
		}
	} catch (error) {
		if (!isEnoent(error) && !isEnotdir(error)) throw error;
	}
	const copies: { file: string; local: boolean; mtimeMs: number }[] = [];
	for (const file of candidates) {
		if ((await readSessionHeaderId(file)) !== sessionId) continue;
		try {
			copies.push({ file, local: path.dirname(file) === sessionDir, mtimeMs: (await fs.stat(file)).mtimeMs });
		} catch (error) {
			if (!isEnoent(error)) throw error;
		}
	}
	copies.sort((a, b) => Number(b.local) - Number(a.local) || b.mtimeMs - a.mtimeMs || a.file.localeCompare(b.file));
	return { sessionFile: copies[0]?.file, sessionDir };
}

function describeReservation(reservation: TransferReservation | undefined): string {
	return reservation ? `${reservation.operationId}\t${reservation.role}\t${reservation.createdAt}\n` : "free\n";
}

export default class Session extends Command {
	static description = commandHelp.description;

	static args = {
		action: Args.string({
			description:
				"pack, unpack, moved, reserve, release, reservation, fence-status, locate, lease, or import-claude",
			required: true,
			options: ACTIONS,
		}),
		source: Args.string({
			description:
				"Session .jsonl path or id (pack, moved); archive path (unpack); session id (reserve, release, reservation, locate); session ids (lease); Claude JSONL (import-claude)",
			required: false,
		}),
		output: Args.string({
			description: "Archive file to write (pack)",
			required: false,
		}),
	};

	static flags = {
		cwd: Flags.string({
			description:
				"Directory the session continues in on this machine (unpack, import-claude); project whose sessions to search (locate)",
		}),
		label: Flags.string({ description: "Where the session went, e.g. a machine name (moved)" }),
		to: Flags.string({ description: "Same as --label (moved)" }),
		output: Flags.string({ char: "o", description: "Archive file to write (pack)" }),
		operation: Flags.string({
			description: "Transfer operation id; lets this command act on a session that operation reserved",
		}),
		role: Flags.string({ description: "Which side of the transfer holds the reservation (reserve)" }),
		strict: Flags.boolean({
			description: "Refuse a local copy that diverged from the archive instead of forking it (unpack)",
		}),
		"allow-prefix-replace": Flags.boolean({
			description: "With --strict, replace a local copy that is a strict prefix of the archive (unpack)",
		}),
		json: Flags.boolean({
			description:
				"Print one JSON object on stdout; failures print {ok: false, code, message} and exit 2. With lease: {held, unknown} id lists",
		}),
	};

	static examples = [
		"# Pack a session with its artifacts and image blobs\n  omp session pack ~/.omp/agent/sessions/<project>/<file>.jsonl /tmp/session.tar",
		"# Unpack it on another machine; prints the session file path\n  omp session unpack /tmp/session.tar --cwd ~/src/project",
		"# Mark the local copy stale; resuming it later forks it\n  omp session moved <file>.jsonl --label cloud",
		"# Keep ordinary resumes away from a session while a transfer runs\n  omp session reserve <id> --operation <op> --role source --json",
		"# Find a session's journal file in any project bucket\n  omp session locate <id> --cwd ~/src/project --json",
		"# List which of these sessions a running omp owns, without taking ownership (`--` keeps ids starting with `-` from parsing as options)\n  omp session lease --json -- <id> <id>",
		"# Import a local Claude transcript into a specific checkout without starting a turn\n  omp session import-claude /path/to/claude-session.jsonl --cwd ~/src/project",
	];

	async run(): Promise<void> {
		try {
			await this.#runAction();
		} catch (error) {
			// Options after `--` are session ids, so only an earlier --json asks for JSON.
			const optionEnd = this.argv.indexOf("--");
			const jsonRequested = this.argv.slice(0, optionEnd < 0 ? undefined : optionEnd).includes("--json");
			if (!(error instanceof CliUsageError) || !jsonRequested) throw error;
			process.stdout.write(`${JSON.stringify({ ok: false, code: "usage", message: error.message })}\n`);
			process.exitCode = 1;
		}
	}

	async #runAction(): Promise<void> {
		const { args, flags, argv } = await this.parse(Session);
		const action = args.action ?? "";
		if (!isSessionAction(action)) throw new CliUsageError(`Unknown action: ${action}`);
		const usage = USAGE[action];
		const given: Record<string, unknown> = flags;
		for (const [flag, actions] of Object.entries(FLAG_ACTIONS)) {
			if (given[flag] !== undefined && !actions.includes(action)) {
				throw new CliUsageError(`--${flag} only applies to ${actions.join(", ")}. Usage: ${usage}`);
			}
		}
		if (action === "lease") {
			const sessionIds = argv.slice(1);
			if (sessionIds.length === 0) throw new CliUsageError(`Missing session id. Usage: ${usage}`);
			printSessionLeases(sessionIds, flags.json === true);
			return;
		}
		if (flags.output !== undefined && args.output !== undefined) {
			throw new CliUsageError(`Give the archive path once, as an argument or with -o. Usage: ${usage}`);
		}
		if (argv.length > (action === "pack" && flags.output === undefined ? 3 : 2)) {
			throw new CliUsageError(`Unexpected argument "${argv.at(-1)}". Usage: ${usage}`);
		}
		const source = args.source;
		if (!source) {
			const what =
				action === "unpack"
					? "archive"
					: action === "import-claude"
						? "transcript"
						: action === "pack" || action === "moved"
							? "session"
							: "session id";
			throw new CliUsageError(`Missing ${what}. Usage: ${usage}`);
		}
		if (flags["allow-prefix-replace"] && !flags.strict) {
			throw new CliUsageError(`--allow-prefix-replace requires --strict. Usage: ${usage}`);
		}
		if (flags.label !== undefined && flags.to !== undefined && flags.label !== flags.to) {
			throw new CliUsageError(`--label and --to differ; give one. Usage: ${usage}`);
		}

		const options: ActionOptions = {
			cwd: flags.cwd,
			label: flags.label ?? flags.to,
			operation: flags.operation,
			role: flags.role,
			output: flags.output ?? args.output,
			strict: flags.strict === true,
			allowPrefixReplace: flags["allow-prefix-replace"] === true,
		};
		const json = flags.json === true;
		try {
			const execute = () => this.#execute(action, source, options, usage);
			const result =
				options.operation === undefined
					? await execute()
					: await withReservationOperation(options.operation, execute);
			for (const note of [...(result.notes ?? []), ...(json ? [] : (result.humanNotes ?? []))]) {
				process.stderr.write(`${note}\n`);
			}
			if (json) process.stdout.write(`${JSON.stringify({ ok: true, ...result.json })}\n`);
			else if (result.stdout) process.stdout.write(result.stdout);
			if (!json && result.humanExitCode) process.exitCode = result.humanExitCode;
		} catch (error) {
			if (error instanceof CliUsageError) throw error;
			const failure =
				error instanceof SessionTransferError
					? { code: error.code, message: error.message, exitCode: 2 }
					: error instanceof SessionMoveRefusedError
						? { code: "live-owner", message: error.message, exitCode: 2 }
						: undefined;
			if (json) {
				const message = failure?.message ?? (error instanceof Error ? error.message : String(error));
				process.stdout.write(`${JSON.stringify({ ok: false, code: failure?.code ?? "other", message })}\n`);
				process.exitCode = failure?.exitCode ?? 1;
				return;
			}
			if (failure) {
				process.stderr.write(`${chalk.red(`error: ${failure.message}`)}\n`);
				process.exitCode = 1;
				return;
			}
			throw error;
		}
	}

	async #execute(
		action: Exclude<SessionAction, "lease">,
		source: string,
		options: ActionOptions,
		usage: string,
	): Promise<ActionResult> {
		switch (action) {
			case "pack": {
				if (!options.output) throw new CliUsageError(`Missing output archive path. Usage: ${usage}`);
				const file = await this.#resolveSession(source);
				const result = await packSession(file, options.output, { operationId: options.operation });
				const notes: string[] = [];
				if (result.missingBlobs.length > 0) {
					notes.push(
						chalk.yellow(
							`warning: ${result.missingBlobs.length} referenced blob(s) are missing from the local blob store and were not packed; those images will not load after unpacking.`,
						),
					);
				}
				if (result.skippedSymlinks.length > 0) {
					notes.push(
						chalk.yellow(
							`warning: ${result.skippedSymlinks.length} symlink(s) in the artifacts were not packed.`,
						),
					);
				}
				if (result.externalReferences.length > 0) {
					notes.push(
						chalk.yellow(
							`warning: ${result.externalReferences.length} path(s) in the session point outside the packed tree.`,
						),
					);
				}
				return {
					json: {
						archivePath: result.archivePath,
						id: result.id,
						missingBlobs: result.missingBlobs,
						children: result.children,
						bytes: result.bytes,
						skippedSymlinks: result.skippedSymlinks,
						externalReferences: result.externalReferences,
					},
					stdout: `${result.archivePath}\n`,
					notes,
				};
			}
			case "unpack": {
				if (!options.cwd) throw new CliUsageError(`Missing --cwd <dir>. Usage: ${usage}`);
				const result = await unpackSession(source, {
					cwd: options.cwd,
					strict: options.strict,
					allowPrefixReplace: options.allowPrefixReplace,
					operationId: options.operation,
				});
				return {
					json: { sessionFile: result.sessionFile, id: result.id, mode: result.mode },
					stdout: `${result.sessionFile}\n`,
					notes: [chalk.dim(`${UNPACK_NOTE[result.mode]} (${result.id}).`)],
				};
			}
			case "import-claude": {
				if (!options.cwd) throw new CliUsageError(`Missing --cwd <dir>. Usage: ${usage}`);
				try {
					const manager = await new ClaudeSessionStore().importTranscript(source, options.cwd, {
						suppressBreadcrumb: true,
					});
					const file = manager.getSessionFile();
					await manager.close();
					if (!file) throw new Error("Imported session was not saved");
					return { json: { sessionFile: file }, stdout: `${file}\n` };
				} catch (error) {
					throw new SessionTransferError(error instanceof Error ? error.message : String(error));
				}
			}
			case "moved": {
				if (options.label === undefined) throw new CliUsageError(`Missing --label <text>. Usage: ${usage}`);
				await markSessionMoved(await this.#resolveSession(source), options.label, {
					operationId: options.operation,
				});
				return { json: {} };
			}
			case "reserve": {
				if (options.operation === undefined) throw new CliUsageError(`Missing --operation <id>. Usage: ${usage}`);
				if (options.role !== "source" && options.role !== "destination") {
					throw new CliUsageError(`Missing --role source|destination. Usage: ${usage}`);
				}
				const reservation = reserveSession(source, options.operation, options.role);
				return { json: { reservation }, stdout: describeReservation(reservation) };
			}
			case "release": {
				if (options.operation === undefined) throw new CliUsageError(`Missing --operation <id>. Usage: ${usage}`);
				const released = releaseSession(source, options.operation);
				const remaining = readReservation(source);
				return {
					json: { released, reservation: remaining ?? null },
					stdout: released ? "released\n" : "not held by this operation\n",
				};
			}
			case "reservation": {
				const reservation = readReservation(source);
				return { json: { reservation: reservation ?? null }, stdout: describeReservation(reservation) };
			}
			case "fence-status": {
				if (!SESSION_ID_RE.test(source)) {
					throw new SessionTransferError(`Invalid session id "${source}".`, "other");
				}
				const { fenced, operationId } = isTransferFenced(source);
				return {
					json: { fenced, ...(operationId === undefined ? {} : { operationId }) },
					stdout: fenced ? `fenced\t${operationId ?? "unknown"}\n` : "open\n",
				};
			}
			case "locate": {
				if (!options.cwd) throw new CliUsageError(`Missing --cwd <dir>. Usage: ${usage}`);
				const { sessionFile, sessionDir } = await locateSessionFile(source, options.cwd);
				return {
					json: { sessionFile: sessionFile ?? null, sessionDir },
					stdout: sessionFile ? `${sessionFile}\n` : undefined,
					humanNotes: sessionFile
						? []
						: [
								chalk.red(
									`error: session ${source} not found; searched ${sessionDir} and all project directories.`,
								),
							],
					humanExitCode: sessionFile ? 0 : 1,
				};
			}
		}
	}

	/** A session path or id resolved to a file, with lookup failures reported as transfer errors. */
	async #resolveSession(source: string): Promise<string> {
		try {
			return await resolveSessionFileArg(source, process.cwd());
		} catch (error) {
			throw new SessionTransferError(error instanceof Error ? error.message : String(error), "missing-input");
		}
	}
}
