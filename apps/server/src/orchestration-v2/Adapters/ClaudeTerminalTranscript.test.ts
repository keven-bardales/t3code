import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";

import {
  fixtureTranscriptLines,
  readClaudeTerminalFixture,
} from "../testkit/claudeTerminalFixtures.ts";
import * as ClaudeTerminalTranscript from "./ClaudeTerminalTranscript.ts";

const decodeAll = (lines: ReadonlyArray<string>) =>
  ClaudeTerminalTranscript.decodeClaudeTranscriptLines(`${lines.join("\n")}\n`, "").entries;

describe("decodeClaudeTranscriptLines", () => {
  it.effect("keeps a partial last line for the next chunk", () =>
    Effect.gen(function* () {
      const lines = fixtureTranscriptLines(
        yield* readClaudeTerminalFixture("claude_terminal_basic"),
      );
      const prompt = lines.find((line) => JSON.parse(line).type === "user")!;
      const cut = Math.floor(prompt.length / 2);

      const first = ClaudeTerminalTranscript.decodeClaudeTranscriptLines(prompt.slice(0, cut), "");
      assert.deepEqual(first.entries, []);
      assert.equal(first.carry, prompt.slice(0, cut));

      const second = ClaudeTerminalTranscript.decodeClaudeTranscriptLines(
        `${prompt.slice(cut)}\n`,
        first.carry,
      );
      assert.equal(second.carry, "");
      assert.deepEqual(
        second.entries.map((entry) => [entry.type, entry.uuid]),
        [["user", JSON.parse(prompt).uuid]],
      );
    }),
  );

  it.effect("skips bookkeeping, meta and sidechain lines", () =>
    Effect.gen(function* () {
      const lines = fixtureTranscriptLines(
        yield* readClaudeTerminalFixture("claude_terminal_tool"),
      );
      const assistant = JSON.parse(lines.find((line) => JSON.parse(line).type === "assistant")!);
      const entries = decodeAll([
        ...lines,
        JSON.stringify({ ...assistant, uuid: "sidechain-1", isSidechain: true }),
        JSON.stringify({ ...assistant, uuid: "meta-1", isMeta: true }),
        JSON.stringify({ ...assistant, uuid: "summary-1", isCompactSummary: true }),
        "not json",
      ]);

      const types = new Set(entries.map((entry) => entry.type));
      for (const skipped of [
        "api-request",
        "api-request-blob",
        "api-request-shape",
        "file-history-snapshot",
        "attachment",
        "mode",
        "permission-mode",
        "last-prompt",
      ]) {
        assert.isFalse(types.has(skipped as never), skipped);
      }
      assert.deepEqual(
        entries.filter((entry) => ["sidechain-1", "meta-1", "summary-1"].includes(entry.uuid)),
        [],
      );
      assert.deepEqual(
        entries.map((entry) => (entry.type === "system" ? `system:${entry.subtype}` : entry.type)),
        ["user", "assistant", "assistant", "user", "assistant", "system:turn_duration"],
      );
    }),
  );
});

describe("mapTranscriptEntry", () => {
  it.effect("maps a tool turn to text, tool use, tool result and text with stable keys", () =>
    Effect.gen(function* () {
      const lines = fixtureTranscriptLines(
        yield* readClaudeTerminalFixture("claude_terminal_tool"),
      );
      const blocks = () =>
        decodeAll(lines).flatMap((entry) => ClaudeTerminalTranscript.mapTranscriptEntry(entry));

      const first = blocks();
      assert.deepEqual(
        first.map((block) => block.kind),
        ["user_text", "text", "tool_use", "tool_result", "text"],
      );
      const toolUse = first.find((block) => block.kind === "tool_use");
      const toolResult = first.find((block) => block.kind === "tool_result");
      assert.equal(toolUse?.toolUseId, "toolu_spike_msg_spike_1");
      assert.equal(toolResult?.toolUseId, "toolu_spike_msg_spike_1");
      assert.include(JSON.stringify(toolResult), "spike-tool-output");
      assert.deepEqual(
        blocks().map((block) => block.key),
        first.map((block) => block.key),
      );
      assert.equal(new Set(first.map((block) => block.key)).size, first.length);
    }),
  );

  it.effect("maps the interrupt marker and a denied tool result", () =>
    Effect.gen(function* () {
      const interrupt = fixtureTranscriptLines(
        yield* readClaudeTerminalFixture("claude_terminal_interrupt"),
      );
      const denied = fixtureTranscriptLines(
        yield* readClaudeTerminalFixture("claude_terminal_approval_deny"),
      );

      const interruptKinds = decodeAll(interrupt)
        .flatMap((entry) => ClaudeTerminalTranscript.mapTranscriptEntry(entry))
        .map((block) => block.kind);
      assert.deepEqual(interruptKinds, ["user_text", "text", "interrupt"]);

      const result = decodeAll(denied)
        .flatMap((entry) => ClaudeTerminalTranscript.mapTranscriptEntry(entry))
        .find((block) => block.kind === "tool_result");
      assert.isTrue(result?.isError);
    }),
  );
});

describe("tailClaudeTranscript", () => {
  const sessionId = "a5483aba-3682-44e7-b81f-5e8dfdc9fc15";

  const writeSession = Effect.fn("writeSession")(function* (configDir: string, text: string) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = path.join(configDir, "projects", "C--workspace");
    yield* fs.makeDirectory(dir, { recursive: true });
    const file = path.join(dir, `${sessionId}.jsonl`);
    yield* fs.writeFileString(file, text);
    return file;
  });

  it.effect("reads only appended lines after an offset and starts over when the file shrinks", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const lines = fixtureTranscriptLines(
        yield* readClaudeTerminalFixture("claude_terminal_basic"),
      );
      const entries = decodeAll(lines);
      const firstPrompt = lines.findIndex((line) => JSON.parse(line).type === "assistant");
      const configDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-tail-" });
      const file = yield* writeSession(configDir, `${lines.slice(0, firstPrompt).join("\n")}\n`);

      const tail = yield* ClaudeTerminalTranscript.tailClaudeTranscript({
        sessionId,
        configDir,
        startAt: "beginning",
      });
      const taken: Array<ClaudeTerminalTranscript.ClaudeTranscriptEntry> = [];
      const take = (count: number) =>
        tail.entries.pipe(
          Stream.take(count),
          Stream.runForEach((entry) => Effect.sync(() => taken.push(entry))),
        );

      yield* take(1);
      assert.deepEqual(
        taken.map((entry) => entry.uuid),
        [entries[0]!.uuid],
      );

      yield* fs.writeFileString(file, `${lines.slice(firstPrompt).join("\n")}\n`, { flag: "a" });
      yield* tail.poke;
      yield* take(entries.length - 1);
      assert.deepEqual(
        taken.map((entry) => entry.uuid),
        entries.map((entry) => entry.uuid),
      );

      const promptLine = lines.find((line) => JSON.parse(line).type === "user")!;
      yield* fs.writeFileString(file, `${promptLine}\n`);
      yield* tail.poke;
      const restarted = decodeAll([promptLine]);
      yield* take(restarted.length);
      assert.deepEqual(
        taken.slice(entries.length).map((entry) => entry.uuid),
        restarted.map((entry) => entry.uuid),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("reads a line longer than one read instead of dropping it", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const lines = fixtureTranscriptLines(
        yield* readClaudeTerminalFixture("claude_terminal_tool"),
      );
      const result = JSON.parse(
        lines.find((line) => JSON.stringify(JSON.parse(line)).includes("tool_result"))!,
      );
      const output = "y".repeat(3 * 1024 * 1024);
      const big = {
        ...result,
        uuid: "big-result",
        message: {
          ...result.message,
          content: [{ ...result.message.content[0], content: output }],
        },
      };
      const after = { ...result, uuid: "after-big" };
      const configDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-tail-big-" });
      yield* writeSession(
        configDir,
        `${JSON.stringify(big)}
${JSON.stringify(after)}
`,
      );

      const tail = yield* ClaudeTerminalTranscript.tailClaudeTranscript({
        sessionId,
        configDir,
        startAt: "beginning",
      });
      const read = yield* tail.entries.pipe(Stream.take(2), Stream.runCollect);

      assert.deepEqual(
        Array.from(read, (entry) => entry.uuid),
        ["big-result", "after-big"],
      );
      const [block] = ClaudeTerminalTranscript.mapTranscriptEntry(Array.from(read)[0]!);
      assert.include(JSON.stringify(block), output.slice(0, 1000));
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("starts at the current end of the file after a restart", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const lines = fixtureTranscriptLines(
        yield* readClaudeTerminalFixture("claude_terminal_basic"),
      );
      const split = lines.findLastIndex((line) => JSON.parse(line).type === "user");
      const configDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-tail-end-" });
      const file = yield* writeSession(configDir, `${lines.slice(0, split).join("\n")}\n`);

      const tail = yield* ClaudeTerminalTranscript.tailClaudeTranscript({
        sessionId,
        configDir,
        startAt: "end",
      });
      yield* fs.writeFileString(file, `${lines.slice(split).join("\n")}\n`, { flag: "a" });
      yield* tail.poke;
      const appended = decodeAll(lines.slice(split));
      const read = yield* tail.entries.pipe(Stream.take(appended.length), Stream.runCollect);

      assert.deepEqual(
        Array.from(read, (entry) => entry.uuid),
        appended.map((entry) => entry.uuid),
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  );
});
