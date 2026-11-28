// Scripted ClaudeTerminalRuntime over claude_terminal_* replay fixtures: expect_outbound is a PTY
// write ({type:"pty.write"}); emit_inbound is a hook POST, a JSONL line or keys typed in the TUI,
// released in recorded order up to the next write. JSONL lags hooks (Stop precedes the last lines),
// and SessionStart came from a command hook: the CLI never sends it to an HTTP hook.
import type { ProviderReplayEntry, ProviderReplayTranscript } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import type { ClaudeHookEvent, ClaudePermissionDecision } from "./ClaudeTerminalHooks.ts";
import type { ClaudeTerminalInboundFrame as InboundFrame } from "../testkit/claudeTerminalFixtures.ts";
import { CLAUDE_TERMINAL_CLEAR_INPUT } from "./ClaudeTerminalAdapterV2.ts";
import * as ClaudeTerminalRuntime from "./ClaudeTerminalRuntime.ts";
import {
  type ClaudeTranscriptEntry,
  decodeClaudeTranscriptLines,
} from "./ClaudeTerminalTranscript.ts";

const transcriptLine = (line: Record<string, unknown>) => `${JSON.stringify(line)}\n`;

export {
  type ClaudeTerminalFixtureName,
  readClaudeTerminalFixture,
} from "../testkit/claudeTerminalFixtures.ts";

export interface ScriptedClaudeTerminalOptions {
  /** Stop releasing before the first inbound frame with this label until `resume`. */
  readonly holdAtLabel?: string;
  /** Overrides the dialog the fixture's `trusted` metadata implies. */
  readonly startupDialog?: ClaudeTerminalRuntime.ClaudeTerminalStartupDialog;
  /** Makes the first launch fail as if the PTY could not start. */
  readonly launchFails?: boolean;
}

export interface ScriptedClaudeTerminalProbe {
  readonly launches: ReadonlyArray<ClaudeTerminalRuntime.ClaudeTerminalLaunchInput>;
  /**
   * Prompt writes, a paste joined with the Enter typed after it; the input-clearing keys before
   * each paste go to `rawWrites` only.
   */
  readonly writes: ReadonlyArray<string>;
  /** Every PTY write in order, the clearing keys included. */
  readonly rawWrites: ReadonlyArray<string>;
  readonly transcriptRequests: ReadonlyArray<ClaudeTerminalRuntime.ClaudeTerminalTranscriptInput>;
  /** Writes that did not match the next expected `pty.write`. */
  readonly unexpectedWrites: ReadonlyArray<string>;
  readonly permissionReplies: ReadonlyArray<ClaudePermissionDecision>;
  /** Contents of every `--settings` file the adapter wrote, by launch. */
  readonly settingsFiles: ReadonlyArray<{ readonly path: string; readonly contents: string }>;
  /** Succeeds once the release loop stops at `holdAtLabel`. */
  readonly held: Effect.Effect<void>;
  readonly resume: Effect.Effect<void>;
  /** Delivers a hook event now, outside the recording (for example a cancelled request). */
  readonly injectHook: (event: ClaudeHookEvent) => Effect.Effect<void>;
  /** Appends a session JSONL line now, outside the recording. */
  readonly injectTranscript: (line: Record<string, unknown>) => Effect.Effect<void>;
  /** Ends the latest PTY as if the `claude` process exited. */
  readonly exit: (exitCode: number) => Effect.Effect<void>;
  /** Inbound and expected frames not yet consumed. */
  readonly remaining: Effect.Effect<ReadonlyArray<ProviderReplayEntry>>;
}

export const makeScriptedClaudeTerminalRuntime = Effect.fn("makeScriptedClaudeTerminalRuntime")(
  function* (transcript: ProviderReplayTranscript, options: ScriptedClaudeTerminalOptions = {}) {
    const startupDialog =
      options.startupDialog ?? (transcript.metadata?.["trusted"] === false ? "trust" : undefined);
    const nativeSessionId = String(transcript.metadata?.["nativeSessionId"] ?? "");
    const cursor = yield* Ref.make(0);
    const launches: Array<ClaudeTerminalRuntime.ClaudeTerminalLaunchInput> = [];
    const writes: Array<string> = [];
    const rawWrites: Array<string> = [];
    const transcriptRequests: Array<ClaudeTerminalRuntime.ClaudeTerminalTranscriptInput> = [];
    const unexpectedWrites: Array<string> = [];
    const permissionReplies: Array<ClaudePermissionDecision> = [];
    const settingsFiles: Array<{ readonly path: string; readonly contents: string }> = [];
    const hookEvents = yield* Queue.unbounded<ClaudeHookEvent>();
    const transcriptEntries = yield* Queue.unbounded<ClaudeTranscriptEntry>();
    const pendingPermissions = new Map<string, Deferred.Deferred<ClaudePermissionDecision>>();
    const held = yield* Deferred.make<void>();
    const resumed = yield* Deferred.make<void>();
    // One exit per launch: closing a process for a relaunch must not end the next one.
    let exited = yield* Deferred.make<{ readonly exitCode: number }>();
    const releasing = yield* Semaphore.make(1);
    let permissionCount = 0;
    let partial = "";
    let holdLabel = options.holdAtLabel;

    const emitInbound = Effect.fnUntraced(function* (frame: InboundFrame) {
      if (frame.type === "transcript") {
        const { entries } = decodeClaudeTranscriptLines(transcriptLine(frame.line), "");
        yield* Queue.offerAll(transcriptEntries, entries);
        return;
      }
      if (frame.type === "pty.user_input") return;
      const name = frame.event.hook_event_name;
      if (name !== "PermissionRequest") {
        yield* Queue.offer(hookEvents, { name, payload: frame.event });
        return;
      }
      const requestId = `permission-${++permissionCount}`;
      const answer = yield* Deferred.make<ClaudePermissionDecision>();
      pendingPermissions.set(requestId, answer);
      yield* Queue.offer(hookEvents, { name, payload: frame.event, requestId });
      // The CLI blocks the tool until the hook answers, so nothing later is released before it.
      permissionReplies.push(yield* Deferred.await(answer));
    });

    // Releases inbound frames from the cursor up to the next expected write or the hold label.
    const release = releasing.withPermits(1)(
      Effect.gen(function* () {
        while (true) {
          const index = yield* Ref.get(cursor);
          const entry = transcript.entries[index];
          if (entry === undefined || entry.type === "expect_outbound") return;
          if (entry.type === "runtime_exit") {
            yield* Ref.set(cursor, index + 1);
            yield* Deferred.succeed(exited, { exitCode: entry.status === "success" ? 0 : 1 });
            return;
          }
          if (holdLabel !== undefined && entry.label === holdLabel) {
            holdLabel = undefined;
            yield* Deferred.succeed(held, undefined);
            yield* Deferred.await(resumed);
          }
          yield* Ref.set(cursor, index + 1);
          yield* emitInbound(entry.frame as InboundFrame);
        }
      }),
    );

    const runtime: ClaudeTerminalRuntime.ClaudeTerminalRuntimeShape = {
      launch: (input) =>
        Effect.gen(function* () {
          const scope = yield* Effect.scope;
          const first = launches.length === 0;
          launches.push(input);
          if (first && options.launchFails === true) {
            return yield* new ClaudeTerminalRuntime.ClaudeTerminalLaunchError({
              detail: "Could not start the claude CLI.",
            });
          }
          const processExit = first
            ? exited
            : yield* Deferred.make<{ readonly exitCode: number }>();
          exited = processExit;
          // Only the first launch replays the recording; a relaunched process resumes idle.
          if (first) yield* Effect.forkIn(release, scope);
          else {
            yield* Queue.offer(hookEvents, {
              name: "SessionStart",
              payload: { hook_event_name: "SessionStart", source: "resume" },
            });
          }
          return {
            pid: 4200 + launches.length,
            write: (data: string) =>
              Effect.gen(function* () {
                rawWrites.push(data);
                if (data === CLAUDE_TERMINAL_CLEAR_INPUT) return;
                const index = yield* Ref.get(cursor);
                const entry = transcript.entries[index];
                const expected =
                  entry?.type === "expect_outbound"
                    ? (entry.frame as { data?: unknown }).data
                    : null;
                // The adapter types a paste and its Enter as two writes; the recording holds one.
                const typed = `${partial}${data}`;
                if (
                  typeof expected === "string" &&
                  typed !== expected &&
                  expected.startsWith(typed)
                ) {
                  partial = typed;
                  return;
                }
                partial = "";
                writes.push(typed);
                if (expected !== typed) {
                  unexpectedWrites.push(typed);
                  return;
                }
                yield* Ref.set(cursor, index + 1);
                yield* Effect.forkIn(release, scope);
              }),
            close: Deferred.succeed(processExit, { exitCode: 0 }).pipe(Effect.asVoid),
            exit: Deferred.await(processExit),
          };
        }),
      hooks: () =>
        Effect.succeed({
          token: "scripted-hook-token",
          endpoint: "http://127.0.0.1:0/api/provider-hooks/claude",
          events: Stream.fromQueue(hookEvents),
          respond: (requestId: string, decision: ClaudePermissionDecision) =>
            Effect.suspend(() => {
              const answer = pendingPermissions.get(requestId);
              pendingPermissions.delete(requestId);
              return answer ? Deferred.succeed(answer, decision).pipe(Effect.asVoid) : Effect.void;
            }),
        }),
      transcript: (input) =>
        Effect.sync(() => {
          transcriptRequests.push(input);
          return { entries: Stream.fromQueue(transcriptEntries), poke: Effect.void };
        }),
      writeSettings: (contents) =>
        Effect.sync(() => {
          const path = `/scripted/claude-settings-${settingsFiles.length + 1}.json`;
          settingsFiles.push({ path, contents });
          return path;
        }),
      startupDialog: () => Effect.succeed(startupDialog),
    };

    const probe: ScriptedClaudeTerminalProbe = {
      launches,
      writes,
      rawWrites,
      transcriptRequests,
      unexpectedWrites,
      permissionReplies,
      settingsFiles,
      held: Deferred.await(held),
      resume: Deferred.succeed(resumed, undefined).pipe(Effect.asVoid),
      injectHook: (event) => Queue.offer(hookEvents, event).pipe(Effect.asVoid),
      injectTranscript: (line) =>
        Queue.offerAll(
          transcriptEntries,
          decodeClaudeTranscriptLines(transcriptLine(line), "").entries,
        ).pipe(Effect.asVoid),
      exit: (exitCode) =>
        Effect.suspend(() => Deferred.succeed(exited, { exitCode })).pipe(Effect.asVoid),
      remaining: Ref.get(cursor).pipe(Effect.map((index) => transcript.entries.slice(index))),
    };

    return {
      nativeSessionId,
      probe,
      layer: Layer.succeed(ClaudeTerminalRuntime.ClaudeTerminalRuntime, runtime),
    };
  },
);
