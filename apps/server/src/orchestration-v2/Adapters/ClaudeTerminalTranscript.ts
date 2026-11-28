import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import { readContainedWorkflowFile, type WorkflowFileIdentity } from "../workflowFileRead.ts";
import {
  claudeNativeToolOutputFromToolResult,
  isClaudeToolResultError,
  type ClaudeNativeToolOutput,
  type ClaudeToolResultContentBlock,
} from "./claudeContentBlocks.ts";

// Transcript lines can exceed 100 KB; one read never takes more than this.
const CLAUDE_TRANSCRIPT_READ_BYTES = 2 * 1024 * 1024;
// A single line over the read size (a large tool result) is re-read with a larger one, up to this.
const CLAUDE_TRANSCRIPT_LINE_MAX_BYTES = 64 * 1024 * 1024;

const INTERRUPT_MARKERS: ReadonlyMap<string, boolean> = new Map([
  ["[Request interrupted by user]", false],
  ["[Request interrupted by user for tool use]", true],
]);

type TranscriptLine = Readonly<Record<string, unknown>>;

/** A conversation line of a `claude` session JSONL; bookkeeping lines are dropped on decode. */
export type ClaudeTranscriptEntry =
  | {
      readonly type: "user";
      readonly uuid: string;
      readonly promptId: string | undefined;
      readonly content: unknown;
      readonly line: TranscriptLine;
    }
  | {
      readonly type: "assistant";
      readonly uuid: string;
      readonly messageId: string | undefined;
      readonly content: ReadonlyArray<unknown>;
      readonly line: TranscriptLine;
    }
  | {
      readonly type: "system";
      /** `local_command` lines record a slash command the CLI ran without the model. */
      readonly subtype: "turn_duration" | "local_command";
      readonly uuid: string;
      readonly line: TranscriptLine;
    };

/** One content block of an entry, keyed by entry uuid and block index so replays are idempotent. */
export type ClaudeTranscriptBlock =
  | { readonly kind: "user_text"; readonly key: string; readonly text: string }
  | { readonly kind: "text"; readonly key: string; readonly text: string }
  | { readonly kind: "thinking"; readonly key: string; readonly text: string }
  | {
      readonly kind: "tool_use";
      readonly key: string;
      readonly toolUseId: string;
      readonly name: string;
      readonly input: unknown;
    }
  | {
      readonly kind: "tool_result";
      readonly key: string;
      readonly toolUseId: string;
      readonly isError: boolean;
      readonly output: ClaudeNativeToolOutput;
    }
  | { readonly kind: "interrupt"; readonly key: string; readonly forToolUse: boolean };

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const optionalString = (value: unknown) => (typeof value === "string" ? value : undefined);

function decodeEntry(raw: string): ClaudeTranscriptEntry | undefined {
  let line: unknown;
  try {
    line = JSON.parse(raw);
  } catch {
    return undefined;
  }
  if (!isRecord(line) || typeof line["uuid"] !== "string") return undefined;
  if (
    line["isSidechain"] === true ||
    line["isMeta"] === true ||
    line["isCompactSummary"] === true
  ) {
    return undefined;
  }
  const uuid = line["uuid"];
  const message = line["message"];
  switch (line["type"]) {
    case "user":
      return isRecord(message)
        ? {
            type: "user",
            uuid,
            promptId: optionalString(line["promptId"]),
            content: message["content"],
            line,
          }
        : undefined;
    case "assistant":
      return isRecord(message) && Array.isArray(message["content"])
        ? {
            type: "assistant",
            uuid,
            messageId: optionalString(message["id"]),
            content: message["content"],
            line,
          }
        : undefined;
    case "system":
      return line["subtype"] === "turn_duration" || line["subtype"] === "local_command"
        ? { type: "system", subtype: line["subtype"], uuid, line }
        : undefined;
    default:
      return undefined;
  }
}

/** Decodes complete lines of `carry + chunk`; an unterminated last line comes back as `carry`. */
export function decodeClaudeTranscriptLines(chunk: string, carry: string) {
  const lines = `${carry}${chunk}`.split("\n");
  const rest = lines.pop() ?? "";
  const entries = lines.flatMap((line) => {
    const entry = line.trim() === "" ? undefined : decodeEntry(line);
    return entry === undefined ? [] : [entry];
  });
  return { entries, carry: rest };
}

function mapUserBlock(block: unknown, key: string): ClaudeTranscriptBlock | undefined {
  if (!isRecord(block)) return undefined;
  if (block["type"] === "text" && typeof block["text"] === "string") {
    const forToolUse = INTERRUPT_MARKERS.get(block["text"]);
    return forToolUse === undefined
      ? { kind: "user_text", key, text: block["text"] }
      : { kind: "interrupt", key, forToolUse };
  }
  if (block["type"] === "tool_result" && typeof block["tool_use_id"] === "string") {
    // The JSONL row is the same tool_result block the SDK streams.
    const toolResult = block as unknown as ClaudeToolResultContentBlock;
    return {
      kind: "tool_result",
      key,
      toolUseId: block["tool_use_id"],
      isError: isClaudeToolResultError(toolResult),
      output: claudeNativeToolOutputFromToolResult(toolResult),
    };
  }
  return undefined;
}

function mapAssistantBlock(block: unknown, key: string): ClaudeTranscriptBlock | undefined {
  if (!isRecord(block)) return undefined;
  switch (block["type"]) {
    case "text":
      return typeof block["text"] === "string" && block["text"].length > 0
        ? { kind: "text", key, text: block["text"] }
        : undefined;
    case "thinking":
      return typeof block["thinking"] === "string" && block["thinking"].length > 0
        ? { kind: "thinking", key, text: block["thinking"] }
        : undefined;
    case "tool_use":
      return typeof block["id"] === "string" && typeof block["name"] === "string"
        ? {
            kind: "tool_use",
            key,
            toolUseId: block["id"],
            name: block["name"],
            input: block["input"],
          }
        : undefined;
    default:
      return undefined;
  }
}

export function mapTranscriptEntry(
  entry: ClaudeTranscriptEntry,
): ReadonlyArray<ClaudeTranscriptBlock> {
  const keyed = (
    blocks: ReadonlyArray<unknown>,
    map: (block: unknown, key: string) => ClaudeTranscriptBlock | undefined,
  ) =>
    blocks.flatMap((block, index) => {
      const mapped = map(block, `${entry.uuid}:${index}`);
      return mapped === undefined ? [] : [mapped];
    });
  switch (entry.type) {
    case "user":
      return typeof entry.content === "string"
        ? keyed([{ type: "text", text: entry.content }], mapUserBlock)
        : Array.isArray(entry.content)
          ? keyed(entry.content, mapUserBlock)
          : [];
    case "assistant":
      return keyed(entry.content, mapAssistantBlock);
    case "system":
      return [];
  }
}

export interface ClaudeTranscriptTail {
  /** Entries in file order; each one is delivered once across every consumer. */
  readonly entries: Stream.Stream<ClaudeTranscriptEntry>;
  /** Reads whatever was appended since the last read. Hooks call it, since JSONL lags them. */
  readonly poke: Effect.Effect<void>;
}

/**
 * Follows `<configDir>/projects/<project>/<sessionId>.jsonl`, woken by `fs.watch` and `poke`.
 * `"end"` skips what the file already holds, for a process resumed after a server restart.
 */
export const tailClaudeTranscript = Effect.fn("ClaudeTerminalTranscript.tail")(function* (input: {
  readonly sessionId: string;
  readonly configDir: string;
  readonly startAt: "beginning" | "end";
}): Effect.fn.Return<ClaudeTranscriptTail, never, FileSystem.FileSystem | Path.Path | Scope.Scope> {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const projectsDir = path.join(input.configDir, "projects");
  const queue = yield* Queue.unbounded<ClaudeTranscriptEntry>();
  yield* Effect.addFinalizer(() => Queue.shutdown(queue));
  const reading = yield* Semaphore.make(1);
  const watchScope = yield* Effect.scope;

  let file: string | undefined;
  let cursor: { offset: number; identity: WorkflowFileIdentity | null } = {
    offset: 0,
    identity: null,
  };

  const locate = Effect.gen(function* () {
    const entries = yield* fileSystem
      .readDirectory(projectsDir)
      .pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
    let newest: { readonly path: string; readonly mtime: number } | undefined;
    for (const project of entries) {
      const candidate = path.join(projectsDir, project, `${input.sessionId}.jsonl`);
      const info = yield* fileSystem.stat(candidate).pipe(Effect.option);
      if (Option.isNone(info) || info.value.type !== "File") continue;
      const mtime = Option.getOrUndefined(info.value.mtime)?.getTime() ?? 0;
      if (newest === undefined || mtime > newest.mtime) newest = { path: candidate, mtime };
    }
    return newest?.path;
  });

  const watch = (target: string) =>
    fileSystem.watch(target).pipe(
      Stream.runForEach(() => read),
      Effect.ignore,
      Effect.forkIn(watchScope),
    );

  const read: Effect.Effect<void> = reading.withPermits(1)(
    Effect.gen(function* () {
      if (file === undefined) {
        file = yield* locate;
        if (file === undefined) return;
        yield* watch(file);
      }
      let byteCap = CLAUDE_TRANSCRIPT_READ_BYTES;
      while (true) {
        const chunk = yield* readContainedWorkflowFile({
          path: file,
          extension: ".jsonl",
          byteCap,
          configDir: input.configDir,
          fromOffset: cursor,
        });
        // The reader skips a line longer than the cap so the cursor can move on.
        const skippedLine = chunk.contents === "" && chunk.endOffset > chunk.startOffset;
        if (skippedLine && byteCap < CLAUDE_TRANSCRIPT_LINE_MAX_BYTES) {
          byteCap = Math.min(byteCap * 4, CLAUDE_TRANSCRIPT_LINE_MAX_BYTES);
          continue;
        }
        if (skippedLine) {
          yield* Effect.logWarning("claude transcript line exceeds the read limit; skipped", {
            bytes: CLAUDE_TRANSCRIPT_LINE_MAX_BYTES,
          });
        }
        byteCap = CLAUDE_TRANSCRIPT_READ_BYTES;
        cursor = { offset: chunk.endOffset, identity: chunk.identity };
        yield* Queue.offerAll(queue, decodeClaudeTranscriptLines(chunk.contents, "").entries);
        if (!chunk.truncated) return;
      }
    }).pipe(
      Effect.catch((error) =>
        Effect.logDebug("claude transcript read failed", { reason: error.reason }),
      ),
    ),
  );

  if (input.startAt === "end") {
    file = yield* locate;
    if (file !== undefined) {
      const info = yield* fileSystem.stat(file).pipe(Effect.option);
      if (Option.isSome(info)) {
        cursor = {
          offset: Number(info.value.size),
          identity: {
            dev: Number(info.value.dev),
            ino: Number(Option.getOrElse(info.value.ino, () => 0n)),
          },
        };
      }
      yield* watch(file);
    }
  } else {
    yield* read;
  }

  return { entries: Stream.fromQueue(queue), poke: read };
});
