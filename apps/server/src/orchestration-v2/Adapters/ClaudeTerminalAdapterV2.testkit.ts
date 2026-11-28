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
}

export interface ScriptedClaudeTerminalProbe {
  readonly launches: ReadonlyArray<ClaudeTerminalRuntime.ClaudeTerminalLaunchInput>;
  readonly writes: ReadonlyArray<string>;
  readonly transcriptRequests: ReadonlyArray<ClaudeTerminalRuntime.ClaudeTerminalTranscriptInput>;
  /** Writes that did not match the next expected `pty.write`. */
  readonly unexpectedWrites: ReadonlyArray<string>;
  readonly permissionReplies: ReadonlyArray<ClaudePermissionDecision>;
  /** Succeeds once the release loop stops at `holdAtLabel`. */
  readonly held: Effect.Effect<void>;
  readonly resume: Effect.Effect<void>;
  /** Ends the PTY as if the `claude` process exited. */
  readonly exit: (exitCode: number) => Effect.Effect<void>;
  /** Inbound and expected frames not yet consumed. */
  readonly remaining: Effect.Effect<ReadonlyArray<ProviderReplayEntry>>;
}

export const makeScriptedClaudeTerminalRuntime = Effect.fn("makeScriptedClaudeTerminalRuntime")(
  function* (transcript: ProviderReplayTranscript, options: ScriptedClaudeTerminalOptions = {}) {
    const trusted = transcript.metadata?.["trusted"] !== false;
    const nativeSessionId = String(transcript.metadata?.["nativeSessionId"] ?? "");
    const cursor = yield* Ref.make(0);
    const launches: Array<ClaudeTerminalRuntime.ClaudeTerminalLaunchInput> = [];
    const writes: Array<string> = [];
    const transcriptRequests: Array<ClaudeTerminalRuntime.ClaudeTerminalTranscriptInput> = [];
    const unexpectedWrites: Array<string> = [];
    const permissionReplies: Array<ClaudePermissionDecision> = [];
    const hookEvents = yield* Queue.unbounded<ClaudeHookEvent>();
    const transcriptEntries = yield* Queue.unbounded<ClaudeTranscriptEntry>();
    const pendingPermissions = new Map<string, Deferred.Deferred<ClaudePermissionDecision>>();
    const held = yield* Deferred.make<void>();
    const resumed = yield* Deferred.make<void>();
    const exited = yield* Deferred.make<{ readonly exitCode: number }>();
    const releasing = yield* Semaphore.make(1);
    let permissionCount = 0;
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
          // Only the first launch replays the recording; a resumed process starts idle.
          if (first) yield* Effect.forkIn(release, scope);
          return {
            pid: 4200 + launches.length,
            write: (data: string) =>
              Effect.gen(function* () {
                writes.push(data);
                const index = yield* Ref.get(cursor);
                const entry = transcript.entries[index];
                const expected =
                  entry?.type === "expect_outbound"
                    ? (entry.frame as { data?: unknown }).data
                    : null;
                if (expected !== data) {
                  unexpectedWrites.push(data);
                  return;
                }
                yield* Ref.set(cursor, index + 1);
                yield* Effect.forkIn(release, scope);
              }),
            close: Deferred.succeed(exited, { exitCode: 0 }).pipe(Effect.asVoid),
            exit: Deferred.await(exited),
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
      isWorkspaceTrusted: () => Effect.succeed(trusted),
    };

    const probe: ScriptedClaudeTerminalProbe = {
      launches,
      writes,
      transcriptRequests,
      unexpectedWrites,
      permissionReplies,
      held: Deferred.await(held),
      resume: Deferred.succeed(resumed, undefined).pipe(Effect.asVoid),
      exit: (exitCode) => Deferred.succeed(exited, { exitCode }).pipe(Effect.asVoid),
      remaining: Ref.get(cursor).pipe(Effect.map((index) => transcript.entries.slice(index))),
    };

    return {
      nativeSessionId,
      probe,
      layer: Layer.succeed(ClaudeTerminalRuntime.ClaudeTerminalRuntime, runtime),
    };
  },
);
