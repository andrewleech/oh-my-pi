import { describe, expect, it, spyOn } from "bun:test";
import { SessionManager } from "@oh-my-pi/pi-coding-agent/session/session-manager";
import { TempDir } from "@oh-my-pi/pi-utils";
function userMsg(text: string) {
	return { role: "user" as const, content: text, timestamp: Date.now() };
}

function assistantMsg(text: string) {
	return {
		role: "assistant" as const,
		content: [{ type: "text" as const, text }],
		api: "anthropic-messages" as const,
		provider: "anthropic",
		model: "test",
		usage: {
			input: 1,
			output: 1,
			cacheRead: 0,
			cacheWrite: 0,
			totalTokens: 2,
			cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
		},
		stopReason: "stop" as const,
		timestamp: Date.now(),
	};
}

/** Appends alternating user/assistant messages; returns their ids. */
function appendAlternating(session: SessionManager, ...texts: string[]): string[] {
	return texts.map((text, i) => session.appendMessage(i % 2 === 0 ? userMsg(text) : assistantMsg(text)));
}

describe("SessionManager append and tree traversal", () => {
	it("chains parentIds, advances the leaf, walks root-to-entry branches, and starts empty", () => {
		const session = SessionManager.inMemory();
		expect(session.getLeafId()).toBeNull();
		expect(session.getLeafEntry()).toBeUndefined();
		expect(session.getBranch()).toEqual([]);
		expect(session.getTree()).toEqual([]);
		expect(session.getEntry("nonexistent")).toBeUndefined();

		const id1 = session.appendMessage(userMsg("first"));
		const id2 = session.appendMessage(assistantMsg("second"));
		expect(session.getLeafEntry()?.id).toBe(id2);
		const id3 = session.appendThinkingLevelChange("high");
		expect(session.getLeafId()).toBe(id3);

		const entries = session.getEntries();
		expect(entries.map(e => [e.id, e.parentId])).toEqual([
			[id1, null],
			[id2, id1],
			[id3, id2],
		]);
		expect(session.getBranch().map(e => e.id)).toEqual([id1, id2, id3]);
		expect(session.getBranch(id2).map(e => e.id)).toEqual([id1, id2]);
		expect(session.getEntry(id1)).toMatchObject({ type: "message", message: { content: "first" } });
		expect(session.getEntry(id2)).toMatchObject({ type: "message", message: { content: [{ text: "second" }] } });
	});

	it("appendCompaction integrates into tree", () => {
		const session = SessionManager.inMemory();
		const [id1, id2] = appendAlternating(session, "1", "2");
		const compactionId = session.appendCompaction("summary", undefined, id1, 1000);
		const id3 = session.appendMessage(userMsg("3"));

		expect(session.getEntry(compactionId)).toMatchObject({
			type: "compaction",
			parentId: id2,
			firstKeptEntryId: id1,
		});
		expect(session.getEntry(compactionId)).toMatchObject({ summary: "summary", tokensBefore: 1000 });
		expect(session.getEntry(id3)!.parentId).toBe(compactionId);
	});

	it("returns deep branch paths without quadratic unshift work", () => {
		const session = SessionManager.inMemory();
		const ids = Array.from({ length: 1000 }, (_, i) => session.appendMessage(userMsg(`message-${i}`)));

		const unshift = spyOn(Array.prototype, "unshift");
		try {
			expect(session.getBranch().map(entry => entry.id)).toEqual(ids);
			expect(unshift).not.toHaveBeenCalled();
		} finally {
			unshift.mockRestore();
		}
	});

	it("builds the tree with siblings and nested branches; appends after branch() hang off the branch point", () => {
		const session = SessionManager.inMemory();
		// Main: 1 -> 2 -> 3 -> 4; branch 2 -> 5 -> 6; branch 5 -> 7; branch 2 -> 8
		const [id1, id2, id3, id4] = appendAlternating(session, "1", "2", "3", "4");
		session.branch(id2);
		expect(session.getLeafId()).toBe(id2);
		const [id5, id6] = appendAlternating(session, "5", "6");
		expect(session.getEntry(id5)!.parentId).toBe(id2);
		session.branch(id5);
		const id7 = session.appendMessage(userMsg("7"));
		session.branch(id2);
		const id8 = session.appendMessage(userMsg("8"));

		const tree = session.getTree();
		expect(tree.map(root => root.entry.id)).toEqual([id1]);
		const node2 = tree[0].children[0];
		expect(node2.entry.id).toBe(id2);
		expect(node2.children.map(c => c.entry.id).sort()).toEqual([id3, id5, id8].sort());
		const childIds = (id: string) => node2.children.find(c => c.entry.id === id)!.children.map(c => c.entry.id);
		expect(childIds(id3)).toEqual([id4]);
		expect(childIds(id5).sort()).toEqual([id6, id7].sort());
		expect(childIds(id8)).toEqual([]);
		// Context replays only the current (root-to-leaf) branch.
		const { messages } = session.buildSessionContext();
		expect(messages).toMatchObject([{ content: "1" }, { content: [{ text: "2" }] }, { content: "8" }]);
	});

	it("branchWithSummary inserts branch summary and advances leaf", () => {
		const session = SessionManager.inMemory();
		const [id1] = appendAlternating(session, "1", "2", "3");

		const summaryId = session.branchWithSummary(id1, "Summary of abandoned work");
		expect(session.getLeafId()).toBe(summaryId);
		expect(session.getEntries().find(e => e.type === "branch_summary")).toMatchObject({
			parentId: id1,
			summary: "Summary of abandoned work",
		});
	});

	it("leaf pointer advances after each append", () => {
		const session = SessionManager.inMemory();
		let leafChanges = 0;
		session.onLeafChanged = () => leafChanges++;

		expect(session.getLeafId()).toBeNull();
		const id1 = session.appendMessage(userMsg("1"));
		expect(session.getLeafId()).toBe(id1);
		const id2 = session.appendMessage(assistantMsg("2"));
		expect(session.getLeafId()).toBe(id2);
		const id3 = session.appendThinkingLevelChange("high");
		expect(session.getLeafId()).toBe(id3);
		expect(leafChanges).toBe(3);

		session.branch(id1);
		expect(leafChanges).toBe(4);
		session.appendMessageToBranch(userMsg("inactive"), null);
		expect(leafChanges).toBe(4);
		session.resetLeaf();
		expect(leafChanges).toBe(5);
	});

	it.each([
		["branch", (s: SessionManager) => s.branch("nonexistent")],
		["branchWithSummary", (s: SessionManager) => s.branchWithSummary("nonexistent", "summary")],
		["createBranchedSession", (s: SessionManager) => s.createBranchedSession("nonexistent")],
	])("%s throws for non-existent entry", (_name, act) => {
		const session = SessionManager.inMemory();
		session.appendMessage(userMsg("hello"));
		expect(() => act(session)).toThrow("Entry nonexistent not found");
	});
});

describe("createBranchedSession", () => {
	it("keeps only the root-to-leaf path, including across branches", () => {
		const session = SessionManager.inMemory();
		// 1 -> 2 -> 3 -> 4; branch 2 -> 5 -> 6
		const [id1, id2] = appendAlternating(session, "1", "2", "3", "4");
		session.branch(id2);
		const [id5, id6] = appendAlternating(session, "5", "6");

		expect(session.createBranchedSession(id6)).toBeUndefined();
		expect(session.getEntries().map(e => e.id)).toEqual([id1, id2, id5, id6]);
		session.createBranchedSession(id2);
		expect(session.getEntries().map(e => e.id)).toEqual([id1, id2]);
	});

	it("preserves the session title when creating a branch", async () => {
		const session = SessionManager.inMemory();
		const leafId = session.appendMessage(userMsg("hello"));
		await session.setSessionName("new-ds", "user");

		session.createBranchedSession(leafId);

		expect(session.getSessionName()).toBe("new-ds");
		expect(session.titleSource).toBe("user");
		expect(await session.setSessionName("automatic", "auto")).toBe(false);
		expect(session.getSessionName()).toBe("new-ds");
	});
});

function toolCallBatch(ids: string[]) {
	const base = assistantMsg("calling tools");
	return {
		...base,
		content: ids.map(id => ({ type: "toolCall" as const, id, name: "read", arguments: {} })),
		stopReason: "toolUse" as const,
	};
}

function toolResultMsg(toolCallId: string) {
	return {
		role: "toolResult" as const,
		toolCallId,
		toolName: "read",
		content: [{ type: "text" as const, text: "ok" }],
		isError: false,
		timestamp: Date.now(),
	};
}

describe("resolveForkLeaf", () => {
	it("returns the entry itself outside a tool-call batch", () => {
		const session = SessionManager.inMemory();
		const user = session.appendMessage(userMsg("question"));
		const reply = session.appendMessage(assistantMsg("answer"));
		expect(session.resolveForkLeaf(user)).toBe(user);
		expect(session.resolveForkLeaf(reply)).toBe(reply);
	});

	it("extends a cut at a tool-call assistant over its recorded results", () => {
		const session = SessionManager.inMemory();
		session.appendMessage(userMsg("question"));
		const batch = session.appendMessage(toolCallBatch(["a", "b"]));
		const resultA = session.appendMessage(toolResultMsg("a"));
		const resultB = session.appendMessage(toolResultMsg("b"));
		session.appendMessage(assistantMsg("done"));
		expect(session.resolveForkLeaf(batch)).toBe(resultB);
		expect(session.resolveForkLeaf(resultA)).toBe(resultB);
		expect(session.resolveForkLeaf(resultB)).toBe(resultB);
	});

	it("keeps a batch whose results were never recorded as is", () => {
		const session = SessionManager.inMemory();
		const batch = session.appendMessage(toolCallBatch(["a"]));
		expect(session.resolveForkLeaf(batch)).toBe(batch);
	});

	it("forks a persisted session through the batch's tool results", async () => {
		const tempDir = TempDir.createSync("@omp-fork-batch-");
		const source = SessionManager.create(tempDir.path(), tempDir.path());
		let forked: SessionManager | undefined;
		try {
			const user = source.appendMessage(userMsg("question"));
			const batch = source.appendMessage(toolCallBatch(["a", "b"]));
			const resultA = source.appendMessage(toolResultMsg("a"));
			const resultB = source.appendMessage(toolResultMsg("b"));
			source.appendMessage(assistantMsg("done"));
			const file = await source.createForkedBranchSessionFile(batch);
			forked = await SessionManager.open(file, undefined, undefined, { suppressBreadcrumb: true });
			expect(forked.getBranch().map(entry => entry.id)).toEqual([user, batch, resultA, resultB]);
		} finally {
			await forked?.close();
			await source.close();
			tempDir.removeSync();
		}
	});

	it("follows tool results on the active branch, not a newer sibling", async () => {
		const tempDir = TempDir.createSync("@omp-fork-active-batch-");
		const source = SessionManager.create(tempDir.path(), tempDir.path());
		let forked: SessionManager | undefined;
		try {
			const batch = source.appendMessage(toolCallBatch(["a"]));
			const activeResult = source.appendMessage(toolResultMsg("a"));
			source.branch(batch);
			source.appendMessage(toolResultMsg("a"));
			source.branch(activeResult);
			const file = await source.createForkedBranchSessionFile(batch);
			forked = await SessionManager.open(file, undefined, undefined, { suppressBreadcrumb: true });
			expect(forked.getBranch().map(entry => entry.id)).toEqual([batch, activeResult]);
		} finally {
			await forked?.close();
			await source.close();
			tempDir.removeSync();
		}
	});

	it("does not extend a cut through a custom user request", async () => {
		const tempDir = TempDir.createSync("@omp-fork-request-");
		const source = SessionManager.create(tempDir.path(), tempDir.path());
		let forked: SessionManager | undefined;
		try {
			const batch = source.appendMessage(toolCallBatch(["a"]));
			const request = source.appendCustomMessageEntry("collab-prompt", "request", true, { from: "guest" }, "user");
			source.appendMessage(toolResultMsg("a"));
			expect(source.resolveForkLeaf(batch)).toBe(batch);
			const file = await source.createForkedBranchSessionFile(request);
			forked = await SessionManager.open(file, undefined, undefined, { suppressBreadcrumb: true });
			expect(forked.getBranch().map(entry => entry.id)).toEqual([batch, request]);
		} finally {
			await forked?.close();
			await source.close();
			tempDir.removeSync();
		}
	});
});

describe("createForkedBranchSessionFile", () => {
	it("writes a selected branch without changing the source and copies artifacts", async () => {
		const tempDir = TempDir.createSync("@omp-branched-session-file-");
		const source = SessionManager.create(tempDir.path(), tempDir.path());
		let branched: SessionManager | undefined;
		try {
			const rootId = source.appendMessage(userMsg("root"));
			const selectedId = source.appendMessage(assistantMsg("selected"));
			const inactiveId = source.appendMessage(userMsg("inactive continuation"));
			source.branch(selectedId);
			const activeLeafId = source.appendMessage(userMsg("active leaf"));
			const artifactId = await source.saveArtifact("artifact body");
			if (!artifactId) throw new Error("Expected a persisted artifact");

			const sourceFile = source.getSessionFile();
			await expect(source.createForkedBranchSessionFile(inactiveId)).rejects.toThrow("not on the active branch");
			const destinationFile = await source.createForkedBranchSessionFile(selectedId, { copyArtifacts: true });

			expect(destinationFile).toBeDefined();
			expect(destinationFile).not.toBe(sourceFile);
			expect(source.getSessionFile()).toBe(sourceFile);
			expect(source.getLeafId()).toBe(activeLeafId);
			expect(source.getBranch().map(entry => entry.id)).toEqual([rootId, selectedId, activeLeafId]);
			expect(source.getEntries().map(entry => entry.id)).toEqual([rootId, selectedId, inactiveId, activeLeafId]);

			branched = await SessionManager.open(destinationFile, undefined, undefined, { suppressBreadcrumb: true });
			expect(branched.getBranch().map(entry => entry.id)).toEqual([rootId, selectedId]);
			expect(branched.getHeader()?.parentSession).toBe(sourceFile);
			const copiedArtifact = await branched.getArtifactPath(artifactId);
			expect(copiedArtifact).not.toBeNull();
			expect(await Bun.file(copiedArtifact!).text()).toBe("artifact body");
		} finally {
			await branched?.close();
			await source.close();
			tempDir.removeSync();
		}
	});

	it("rejects non-persistent sessions and unknown entries", async () => {
		const session = SessionManager.inMemory();
		const entryId = session.appendMessage(userMsg("in memory"));
		await expect(session.createForkedBranchSessionFile(entryId)).rejects.toThrow("non-persistent");
		await expect(session.createForkedBranchSessionFile("missing")).rejects.toThrow("Entry missing not found");
		await session.close();

		const tempDir = TempDir.createSync("@omp-branched-session-invalid-");
		const persistent = SessionManager.create(tempDir.path(), tempDir.path());
		try {
			persistent.appendMessage(userMsg("persisted"));
			await expect(persistent.createForkedBranchSessionFile("missing")).rejects.toThrow("Entry missing not found");
			expect(persistent.getSessionFile()).toBeDefined();
		} finally {
			await persistent.close();
			tempDir.removeSync();
		}
	});
});
