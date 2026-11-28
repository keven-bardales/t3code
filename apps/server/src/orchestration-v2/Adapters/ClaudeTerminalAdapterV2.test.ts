import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  ClaudeSettings,
  MessageId,
  type ModelSelection,
  NodeId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
  ProjectId,
  ProviderInstanceId,
  type ProviderReplayTranscript,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ClaudeTerminalAdapterV2 from "./ClaudeTerminalAdapterV2.ts";
import {
  type ClaudeTerminalFixtureName,
  makeScriptedClaudeTerminalRuntime,
  readClaudeTerminalFixture,
  type ScriptedClaudeTerminalOptions,
} from "./ClaudeTerminalAdapterV2.testkit.ts";

type Event = ProviderAdapter.ProviderAdapterV2Event;

const INSTANCE_ID = ProviderInstanceId.make("claudeAgent");
const TERMINAL_SETTINGS = Schema.decodeSync(ClaudeSettings)({ launchMode: "terminal" });
const MODEL_SELECTION = {
  instanceId: INSTANCE_ID,
  model: "claude-haiku-4-5",
} satisfies ModelSelection;
const WORKTREE = "/worktrees/project/feature";
const RUNTIME_POLICY = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
  runtimeMode: "approval-required",
  interactionMode: "default",
  cwd: WORKTREE,
});
const FORBIDDEN_FLAGS = ["--mcp-config", "--append-system-prompt", "--bare", "--setting-sources"];

const testLayer = Layer.mergeAll(
  IdAllocator.layer,
  ProviderContinuationRequests.layer,
  NodeServices.layer,
  NodeCrypto.layer,
);

function appThread(
  threadId: ThreadId,
  providerThread: OrchestrationV2ProviderThread,
  now: DateTime.Utc,
): OrchestrationV2AppThread {
  return {
    createdBy: "user",
    creationSource: "web",
    id: threadId,
    projectId: ProjectId.make(`project-${threadId}`),
    title: "Claude terminal test",
    providerInstanceId: INSTANCE_ID,
    modelSelection: MODEL_SELECTION,
    runtimeMode: "approval-required",
    interactionMode: "default",
    branch: "feature",
    worktreePath: WORKTREE,
    activeProviderThreadId: providerThread.id,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
}

const firstPtyWrite = (transcript: ProviderReplayTranscript, from = 0) =>
  transcript.entries
    .slice(from)
    .flatMap((entry) =>
      entry.type === "expect_outbound" ? [(entry.frame as { data: string }).data] : [],
    );

// Lets forked fibers reach their sleeps before the test clock moves.
const settle = Effect.forEach(Array.from({ length: 20 }), () => Effect.yieldNow, {
  discard: true,
});

/** Opens a terminal-mode session on a scripted PTY and gives the test a pull-based event log. */
const openScripted = Effect.fn("openScripted")(function* (
  fixture: ClaudeTerminalFixtureName,
  options: ScriptedClaudeTerminalOptions & {
    readonly environment?: Record<string, string>;
    readonly modelSelection?: ModelSelection;
    readonly adapter?: Partial<ClaudeTerminalAdapterV2.ClaudeTerminalAdapterV2Options>;
    /** The test runs on the live clock, so the Enter after each paste comes on its own. */
    readonly liveClock?: boolean;
  } = {},
) {
  const modelSelection = options.modelSelection ?? MODEL_SELECTION;
  const transcript = yield* readClaudeTerminalFixture(fixture);
  const scripted = yield* makeScriptedClaudeTerminalRuntime(transcript, options);
  const fileSystem = yield* FileSystem.FileSystem;
  const attachmentsDir = yield* fileSystem.makeTempDirectoryScoped({
    prefix: "t3-claude-terminal-attachments-",
  });
  const adapter = yield* ClaudeTerminalAdapterV2.makeClaudeTerminalAdapterV2({
    instanceId: INSTANCE_ID,
    settings: TERMINAL_SETTINGS,
    environment: options.environment ?? {},
    attachmentsDir,
    idAllocator: yield* IdAllocator.IdAllocatorV2,
    ...options.adapter,
  }).pipe(Effect.provide(scripted.layer));
  const threadId = ThreadId.make(`thread-${fixture}`);
  const runtime = yield* adapter.openSession({
    threadId,
    providerSessionId: ProviderSessionId.make(`provider-session-${fixture}`),
    modelSelection,
    runtimePolicy: RUNTIME_POLICY,
  });
  const queue = yield* Queue.unbounded<Event>();
  yield* runtime.events.pipe(
    Stream.runForEach((event) => Queue.offer(queue, event)),
    Effect.forkScoped,
  );
  const seen: Array<Event> = [];
  const until = (predicate: (event: Event) => boolean) =>
    Effect.gen(function* () {
      while (true) {
        const event = yield* Queue.take(queue);
        seen.push(event);
        if (predicate(event)) return event;
      }
    });
  const providerThread = yield* runtime.ensureThread({
    threadId,
    modelSelection,
    runtimePolicy: RUNTIME_POLICY,
  });
  let attempt = 0;
  const startTurn = (
    text: string,
    overrides: {
      readonly runtimePolicy?: ProviderAdapter.ProviderAdapterV2RuntimePolicy;
      readonly modelSelection?: ModelSelection;
      readonly continuation?: boolean;
    } = {},
  ) =>
    Effect.gen(function* () {
      attempt += 1;
      const now = yield* DateTime.now;
      const attemptId = RunAttemptId.make(`attempt-${fixture}-${attempt}`);
      yield* runtime.startTurn({
        appThread: appThread(threadId, providerThread, now),
        threadId,
        runId: RunId.make(`run-${fixture}-${attempt}`),
        runOrdinal: attempt,
        providerTurnOrdinal: attempt,
        attemptId,
        rootNodeId: NodeId.make(`node-${fixture}-${attempt}`),
        providerThread,
        message: {
          ...(overrides.continuation === true
            ? { createdBy: "agent" as const, creationSource: "provider" as const }
            : { createdBy: "user" as const, creationSource: "web" as const }),
          messageId: MessageId.make(`message-${fixture}-${attempt}`),
          text,
          attachments: [],
        },
        modelSelection: overrides.modelSelection ?? modelSelection,
        runtimePolicy: overrides.runtimePolicy ?? RUNTIME_POLICY,
      });
      // The adapter types Enter a moment after the paste.
      yield* settle;
      yield* options.liveClock === true
        ? Effect.sleep(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_SUBMIT_KEY_DELAY)
        : TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_SUBMIT_KEY_DELAY);
    });
  return {
    transcript,
    attachmentsDir,
    probe: scripted.probe,
    adapter,
    runtime,
    providerThread,
    threadId,
    startTurn,
    until,
    seen,
  };
});

const isTerminal = (event: Event) => event.type === "turn.terminal";
const turnItems = (events: ReadonlyArray<Event>) =>
  events.flatMap((event) => (event.type === "turn_item.updated" ? [event.turnItem] : []));

describe("ClaudeTerminalAdapterV2", () => {
  it.effect("launches the interactive CLI in the worktree with only terminal-session flags", () =>
    Effect.gen(function* () {
      const { probe, providerThread } = yield* openScripted("claude_terminal_basic", {
        environment: {
          PATH: "/usr/bin",
          CLAUDECODE: "1",
          CLAUDE_CODE_CHILD_SESSION: "1",
          CLAUDE_CODE_SESSION_ID: "outer-session",
          CLAUDE_CODE_ENTRYPOINT: "t3-code",
          CLAUDE_CODE_SSE_PORT: "51234",
          CLAUDE_CODE_MAX_OUTPUT_TOKENS: "64000",
          CLAUDE_CODE_SOME_FUTURE_SETTING: "1",
        },
      });

      assert.lengthOf(probe.launches, 1);
      const [launch] = probe.launches;
      assert.equal(launch?.cwd, WORKTREE);
      const args = launch?.args ?? [];
      const sessionFlag = args.indexOf("--session-id");
      assert.isAtLeast(sessionFlag, 0);
      assert.equal(args[sessionFlag + 1], providerThread.nativeThreadRef?.nativeId);
      assert.notInclude(args, "--resume");
      for (const flag of FORBIDDEN_FLAGS) assert.notInclude(args, flag);
      // Inline JSON in argv does not survive ConPTY quoting on Windows; the flag takes a file.
      const [settingsFile] = probe.settingsFiles;
      assert.equal(args[args.indexOf("--settings") + 1], settingsFile?.path);
      const settings = settingsFile?.contents ?? "";
      assert.include(settings, "/api/provider-hooks/claude");
      assert.notInclude(settings, "scripted-hook-token");
      assert.equal(launch?.env["T3_CLAUDE_HOOK_TOKEN"], "scripted-hook-token");
      assert.equal(launch?.env["PATH"], "/usr/bin");
      // A server started from inside Claude Code would otherwise turn off the child's transcript.
      for (const marker of [
        "CLAUDECODE",
        "CLAUDE_CODE_CHILD_SESSION",
        "CLAUDE_CODE_SESSION_ID",
        "CLAUDE_CODE_ENTRYPOINT",
        "CLAUDE_CODE_SSE_PORT",
      ]) {
        assert.notProperty(launch?.env ?? {}, marker);
      }
      assert.equal(launch?.env["CLAUDE_CODE_MAX_OUTPUT_TOKENS"], "64000");
      assert.equal(launch?.env["CLAUDE_CODE_SOME_FUTURE_SETTING"], "1");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect(
    "pastes each prompt as one bracketed paste and completes each turn from the transcript",
    () =>
      Effect.gen(function* () {
        const session = yield* openScripted("claude_terminal_basic");
        const [prompt1, prompt2] = (session.transcript.metadata?.["prompts"] ??
          []) as Array<string>;

        yield* session.startTurn(prompt1!);
        const first = yield* session.until(isTerminal);
        yield* session.startTurn(prompt2!);
        const second = yield* session.until(isTerminal);

        assert.deepEqual(session.probe.writes, firstPtyWrite(session.transcript));
        assert.deepEqual(session.probe.writes, [
          `\x1b[200~${prompt1}\x1b[201~\r`,
          `\x1b[200~${prompt2}\x1b[201~\r`,
        ]);
        assert.deepEqual(session.probe.unexpectedWrites, []);
        assert.equal(first.type === "turn.terminal" ? first.status : null, "completed");
        assert.equal(second.type === "turn.terminal" ? second.status : null, "completed");
        assert.isTrue(
          session.seen.some(
            (event) =>
              event.type === "provider_turn.updated" && event.providerTurn.status === "running",
          ),
        );
        const replies = turnItems(session.seen).filter((item) => item.type === "assistant_message");
        assert.equal(
          new Set(replies.filter((item) => item.status === "completed").map((item) => item.id))
            .size,
          2,
        );
        assert.isTrue(
          replies.every(
            (item) =>
              item.type !== "assistant_message" ||
              item.text === "Hello from the fake API: spike basic turn complete",
          ),
        );
      }).pipe(Effect.provide(testLayer)),
  );

  it.effect("opens a tool row on PreToolUse and closes the same row with the tool result", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_tool");
      yield* session.startTurn("SPIKE_TOOL please run a command");
      const terminal = yield* session.until(isTerminal);

      const commands = turnItems(session.seen).filter((item) => item.type === "command_execution");
      assert.isNotEmpty(commands);
      assert.equal(new Set(commands.map((item) => item.id)).size, 1);
      assert.equal(commands[0]?.status, "running");
      const last = commands.at(-1);
      assert.equal(last?.status, "completed");
      assert.equal(
        last?.type === "command_execution" ? last.input : null,
        "echo spike-tool-output",
      );
      assert.include(last?.type === "command_execution" ? last.output : "", "spike-tool-output");
      assert.equal(last?.nativeItemRef?.nativeId, "toolu_spike_msg_spike_1");
      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "completed");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect.each([
    { fixture: "claude_terminal_approval", decision: "accept", behavior: "allow" },
    { fixture: "claude_terminal_approval_deny", decision: "decline", behavior: "deny" },
  ] as const)(
    "answers the PermissionRequest hook with $behavior on $decision",
    ({ fixture, decision, behavior }) =>
      Effect.gen(function* () {
        const session = yield* openScripted(fixture);
        yield* session.startTurn("SPIKE_WRITE please write a file");
        const requested = yield* session.until(
          (event) =>
            event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending",
        );
        assert.equal(requested.type, "runtime_request.updated");
        if (requested.type !== "runtime_request.updated") return;
        assert.equal(requested.runtimeRequest.kind, "file-change");
        assert.deepEqual(session.probe.permissionReplies, []);

        yield* session.runtime.respondToRuntimeRequest({
          requestId: requested.runtimeRequest.id,
          decision,
        });
        const terminal = yield* session.until(isTerminal);

        assert.lengthOf(session.probe.permissionReplies, 1);
        assert.equal(session.probe.permissionReplies[0]?.behavior, behavior);
        const approvals = turnItems(session.seen).filter(
          (item) => item.type === "approval_request",
        );
        assert.isNotEmpty(approvals);
        const settled = session.seen.findLast(
          (event) =>
            event.type === "runtime_request.updated" &&
            event.runtimeRequest.id === requested.runtimeRequest.id,
        );
        assert.equal(
          settled?.type === "runtime_request.updated" ? settled.runtimeRequest.status : null,
          "resolved",
        );
        assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "completed");
      }).pipe(Effect.provide(testLayer)),
  );

  it.effect("sends Esc only after UserPromptSubmit and ends the turn interrupted", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_interrupt", {
        holdAtLabel: "hook:UserPromptSubmit",
      });
      yield* session.startTurn("SPIKE_SLOW write a lot");
      const started = yield* session.until((event) => event.type === "provider_turn.updated");
      yield* session.probe.held;
      if (started.type !== "provider_turn.updated") return;

      const interrupt = yield* session.runtime
        .interruptTurn({
          providerThread: session.providerThread,
          providerTurnId: started.providerTurn.id,
        })
        .pipe(Effect.forkScoped);
      assert.notInclude(session.probe.writes, "\x1b");

      yield* session.probe.resume;
      yield* Fiber.join(interrupt);
      const terminal = yield* session.until(isTerminal);

      assert.equal(session.probe.writes.at(-1), "\x1b");
      assert.deepEqual(session.probe.unexpectedWrites, []);
      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "interrupted");
      const latest = new Map(turnItems(session.seen).map((item) => [item.id, item]));
      assert.deepEqual(
        [...latest.values()].filter((item) => item.status === "running"),
        [],
      );
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect(
    "waits in the terminal for workspace trust, then offers a prompt typed in the TUI",
    () =>
      Effect.gen(function* () {
        const continuations = yield* ProviderContinuationRequests.ProviderContinuationRequests;
        const session = yield* openScripted("claude_terminal_terminal_prompt", {
          holdAtLabel: "hook:SessionStart",
        });
        yield* session.probe.held;
        const waiting = yield* session.until(
          (event) =>
            event.type === "provider_session.updated" &&
            event.providerSession.startupPhase === "terminal_input",
        );
        assert.equal(waiting.type, "provider_session.updated");

        yield* session.probe.resume;
        yield* session.until(
          (event) =>
            event.type === "provider_session.updated" &&
            event.providerSession.startupPhase === undefined,
        );
        const request = yield* continuations.take;

        assert.equal(request.threadId, session.threadId);
        assert.equal(request.driver, "claudeAgent");
        assert.equal(request.delivery ?? "adapter_buffered", "adapter_buffered");
        assert.deepEqual(session.probe.writes, []);

        yield* session.startTurn("", { continuation: true });
        const typed = yield* session.until(
          (event) => event.type === "message.updated" && event.message.role === "user",
        );
        assert.equal(
          typed.type === "message.updated" ? typed.message.text : null,
          "hello after trust",
        );
        assert.equal(typed.type === "message.updated" ? typed.message.createdBy : null, "user");
        const terminal = yield* session.until(isTerminal);
        assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "completed");
      }).pipe(Effect.provide(testLayer)),
  );

  it.effect("republishes the waiting phase and terminal through the runtime's session", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_terminal_prompt", {
        holdAtLabel: "hook:SessionStart",
      });
      yield* session.probe.held;
      yield* session.until(
        (event) =>
          event.type === "provider_session.updated" &&
          event.providerSession.interactiveTerminal !== undefined,
      );

      assert.equal(session.runtime.providerSession.startupPhase, "terminal_input");
      assert.deepEqual(session.runtime.providerSession.interactiveTerminal, {
        terminalId: "provider-claude",
      });
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("fails the open turn and stops the session when the claude process exits", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic", { holdAtLabel: "hook:Stop" });
      yield* session.startTurn("hello spike line one\nline two");
      yield* session.probe.held;

      yield* session.probe.exit(1);
      const terminal = yield* session.until(isTerminal);
      yield* session.until(
        (event) =>
          event.type === "provider_session.updated" && event.providerSession.status === "stopped",
      );

      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "failed");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("resumes an existing native session after a restart without replaying history", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic");
      yield* session.startTurn("hello spike line one\nline two");
      yield* session.until(isTerminal);
      const nativeId = session.providerThread.nativeThreadRef?.nativeId;

      yield* session.runtime.resumeThread({
        providerThread: session.providerThread,
        threadId: session.threadId,
        modelSelection: MODEL_SELECTION,
        runtimePolicy: RUNTIME_POLICY,
      });

      const resumed = session.probe.launches.at(-1)?.args ?? [];
      assert.isAbove(session.probe.launches.length, 1);
      assert.equal(resumed[resumed.indexOf("--resume") + 1], nativeId);
      assert.notInclude(resumed, "--session-id");
      for (const flag of FORBIDDEN_FLAGS) assert.notInclude(resumed, flag);
      assert.equal(session.probe.transcriptRequests.at(-1)?.startAt, "end");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect.each([
    {
      change: "permission mode",
      overrides: {
        runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          ...RUNTIME_POLICY,
          runtimeMode: "full-access",
        }),
      },
      flag: "--permission-mode",
      value: "bypassPermissions",
    },
    {
      change: "model",
      overrides: { modelSelection: { ...MODEL_SELECTION, model: "claude-sonnet-4-5" } },
      flag: "--model",
      value: "claude-sonnet-4-5",
    },
  ] as const)(
    "relaunches the same session with --resume when the $change changes between turns",
    ({ overrides, flag, value }) =>
      Effect.gen(function* () {
        const session = yield* openScripted("claude_terminal_basic");
        const [prompt1, prompt2] = (session.transcript.metadata?.["prompts"] ??
          []) as Array<string>;
        yield* session.startTurn(prompt1!);
        yield* session.until(isTerminal);
        const nativeId = session.providerThread.nativeThreadRef?.nativeId;

        yield* session.startTurn(prompt2!, overrides);
        const terminal = yield* session.until(isTerminal);

        assert.lengthOf(session.probe.launches, 2);
        const relaunched = session.probe.launches[1]?.args ?? [];
        assert.equal(relaunched[relaunched.indexOf("--resume") + 1], nativeId);
        assert.notInclude(relaunched, "--session-id");
        assert.equal(relaunched[relaunched.indexOf(flag) + 1], value);
        assert.equal(session.probe.writes.at(-1), `\x1b[200~${prompt2}\x1b[201~\r`);
        assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "completed");
      }).pipe(Effect.provide(testLayer)),
  );

  it.effect("keeps the process when a turn repeats the launch policy and model", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic");
      const [prompt1, prompt2] = (session.transcript.metadata?.["prompts"] ?? []) as Array<string>;
      yield* session.startTurn(prompt1!);
      yield* session.until(isTerminal);
      yield* session.startTurn(prompt2!);
      yield* session.until(isTerminal);

      assert.lengthOf(session.probe.launches, 1);
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("fails a turn that waits for workspace trust when claude exits instead", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_terminal_prompt", {
        holdAtLabel: "hook:SessionStart",
      });
      yield* session.probe.held;
      const turn = yield* session.startTurn("hello").pipe(Effect.flip, Effect.forkScoped);
      yield* session.until(
        (event) =>
          event.type === "provider_session.updated" &&
          event.providerSession.startupPhase === "terminal_input",
      );

      yield* settle;
      yield* session.probe.exit(1);
      const error = yield* Fiber.join(turn);

      assert.include(String(error.cause), "trust");
      assert.deepEqual(session.probe.writes, []);
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect(
    "clears the prompt and ends the turn interrupted when Stop comes before claude took it",
    () =>
      Effect.gen(function* () {
        const session = yield* openScripted("claude_terminal_basic", {
          holdAtLabel: "hook:UserPromptSubmit",
        });
        yield* session.startTurn("hello spike line one\nline two");
        const started = yield* session.until((event) => event.type === "provider_turn.updated");
        yield* session.probe.held;
        if (started.type !== "provider_turn.updated") return;

        const interrupt = yield* session.runtime
          .interruptTurn({
            providerThread: session.providerThread,
            providerTurnId: started.providerTurn.id,
          })
          .pipe(Effect.forkScoped);
        yield* settle;
        yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_INTERRUPT_SUBMIT_WAIT);
        yield* Fiber.join(interrupt);
        const terminal = yield* session.until(isTerminal);

        assert.equal(
          session.probe.rawWrites.at(-1),
          ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_CLEAR_INPUT,
        );
        assert.notInclude(session.probe.rawWrites, "\x1b");
        assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "interrupted");
      }).pipe(Effect.provide(testLayer)),
  );

  it.effect("fails a turn whose prompt claude never takes and points to the Terminal view", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic", {
        holdAtLabel: "hook:UserPromptSubmit",
      });
      yield* session.startTurn("hello spike line one\nline two");
      yield* session.probe.held;

      yield* settle;
      yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_SUBMIT_WAIT);
      const terminal = yield* session.until(isTerminal);

      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "failed");
      assert.include(
        terminal.type === "turn.terminal" ? (terminal.failure?.message ?? "") : "",
        "Terminal view",
      );
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("reports terminal-mode capabilities", () =>
    Effect.gen(function* () {
      const { adapter, runtime } = yield* openScripted("claude_terminal_basic");
      const capabilities = yield* adapter.getCapabilities();

      assert.isTrue(capabilities.turns.supportsInterrupt);
      assert.isTrue(capabilities.turns.supportsQueuedMessages);
      assert.isTrue(capabilities.tools.emitsToolStarted);
      assert.isTrue(capabilities.tools.emitsToolCompleted);
      assert.isTrue(capabilities.approvals.supportsCommandApproval);
      assert.isTrue(capabilities.approvals.supportsFileChangeApproval);
      assert.isFalse(capabilities.streaming.streamsAssistantText);
      assert.isFalse(capabilities.threads.canRollbackThread);
      assert.isFalse(capabilities.threads.canForkThread);
      assert.isFalse(capabilities.subagents.supportsSubagents);
      assert.isTrue(runtime.canResumeAfterRestart);
      assert.isTrue(runtime.backgroundTasksEndWithProcess);
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("announces the provider terminal only once its process has started", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic");
      const launching = yield* session.until((event) => event.type === "provider_session.updated");
      assert.isUndefined(
        launching.type === "provider_session.updated"
          ? launching.providerSession.interactiveTerminal
          : null,
      );
      const announced = yield* session.until(
        (event) =>
          event.type === "provider_session.updated" &&
          event.providerSession.interactiveTerminal !== undefined,
      );
      assert.deepEqual(
        announced.type === "provider_session.updated"
          ? announced.providerSession.interactiveTerminal
          : null,
        { terminalId: "provider-claude" },
      );
      assert.lengthOf(session.probe.launches, 1);

      const transcript = yield* readClaudeTerminalFixture("claude_terminal_basic");
      const failing = yield* makeScriptedClaudeTerminalRuntime(transcript, { launchFails: true });
      const adapter = yield* ClaudeTerminalAdapterV2.makeClaudeTerminalAdapterV2({
        instanceId: INSTANCE_ID,
        settings: TERMINAL_SETTINGS,
        environment: {},
        attachmentsDir: WORKTREE,
        idAllocator: yield* IdAllocator.IdAllocatorV2,
      }).pipe(Effect.provide(failing.layer));
      const threadId = ThreadId.make("thread-launch-fails");
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-launch-fails"),
        modelSelection: MODEL_SELECTION,
        runtimePolicy: RUNTIME_POLICY,
      });
      const events = yield* Queue.unbounded<Event>();
      yield* runtime.events.pipe(
        Stream.runForEach((event) => Queue.offer(events, event)),
        Effect.forkScoped,
      );
      yield* runtime
        .ensureThread({ threadId, modelSelection: MODEL_SELECTION, runtimePolicy: RUNTIME_POLICY })
        .pipe(Effect.flip);
      const sessions: Array<Event> = [];
      while (true) {
        const event = yield* Queue.take(events);
        if (event.type !== "provider_session.updated") continue;
        sessions.push(event);
        if (event.providerSession.status === "error") break;
      }
      assert.isTrue(
        sessions.every(
          (event) =>
            event.type === "provider_session.updated" &&
            event.providerSession.interactiveTerminal === undefined,
        ),
      );
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("passes the routed model id, --effort and the selection settings to the CLI", () =>
    Effect.gen(function* () {
      const routedCwds: Array<string | null> = [];
      const session = yield* openScripted("claude_terminal_basic", {
        modelSelection: {
          instanceId: INSTANCE_ID,
          model: "claude-opus-4-6",
          options: [{ id: "effort", value: "high" }],
        },
        adapter: {
          routeModelCatalog: (catalog, cwd) =>
            Effect.sync(() => {
              routedCwds.push(cwd);
              return catalog;
            }),
        },
      });

      const args = session.probe.launches[0]?.args ?? [];
      assert.equal(args[args.indexOf("--model") + 1], "claude-opus-4-6[1m]");
      assert.equal(args[args.indexOf("--effort") + 1], "high");
      assert.deepInclude(JSON.parse(session.probe.settingsFiles[0]?.contents ?? "{}"), {
        fastMode: false,
      });
      assert.deepEqual(routedCwds, [WORKTREE]);

      const plain = yield* openScripted("claude_terminal_tool");
      assert.notInclude(plain.probe.launches[0]?.args ?? [], "--effort");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("clears a half-typed TUI draft before each pasted prompt", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic");
      const [prompt1, prompt2] = (session.transcript.metadata?.["prompts"] ?? []) as Array<string>;
      yield* session.startTurn(prompt1!);
      yield* session.until(isTerminal);
      yield* session.startTurn(prompt2!);
      yield* session.until(isTerminal);

      assert.deepEqual(session.probe.rawWrites, [
        "\x05\x15",
        `\x1b[200~${prompt1}\x1b[201~`,
        "\r",
        "\x05\x15",
        `\x1b[200~${prompt2}\x1b[201~`,
        "\r",
      ]);
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("shows Notification hooks as notification rows in the turn", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic", { holdAtLabel: "hook:Stop" });
      yield* session.startTurn("hello spike line one\nline two");
      yield* session.probe.held;
      const promptId = "19b5acdc-9204-40ec-a706-57049a5cb047";
      yield* session.probe.injectHook({
        name: "Notification",
        payload: {
          hook_event_name: "Notification",
          prompt_id: promptId,
          notification_type: "elicitation_dialog",
          message: "Claude needs your input",
        },
      });
      yield* session.probe.injectHook({
        name: "Notification",
        payload: {
          hook_event_name: "Notification",
          prompt_id: promptId,
          notification_type: "auth_success",
          message: "Signed in to Claude",
        },
      });
      yield* session.probe.resume;
      yield* session.until(isTerminal);

      const notifications = turnItems(session.seen).filter((item) => item.type === "notification");
      assert.deepEqual(
        notifications.map((item) => (item.type === "notification" ? item.summary : null)),
        [ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_INPUT_NOTICE, "Signed in to Claude"],
      );
      assert.equal(new Set(notifications.map((item) => item.id)).size, 2);
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("ends a turn on a rate-limit StopFailure as a usage limit and re-reads limits", () =>
    Effect.gen(function* () {
      const limited = yield* Deferred.make<void>();
      const initialized = yield* Deferred.make<string>();
      const session = yield* openScripted("claude_terminal_basic", {
        holdAtLabel: "hook:Stop",
        adapter: {
          onUsageLimited: Deferred.succeed(limited, undefined).pipe(Effect.asVoid),
          onSessionInit: (cwd) => Deferred.succeed(initialized, cwd).pipe(Effect.asVoid),
        },
      });
      assert.equal(yield* Deferred.await(initialized), WORKTREE);
      yield* session.startTurn("hello spike line one\nline two");
      yield* session.probe.held;
      yield* session.probe.injectHook({
        name: "StopFailure",
        payload: {
          hook_event_name: "StopFailure",
          prompt_id: "19b5acdc-9204-40ec-a706-57049a5cb047",
          error: "rate_limit",
          error_details: "429 Too Many Requests",
          last_assistant_message: "API Error: Rate limit reached",
        },
      });
      const terminal = yield* session.until(isTerminal);
      yield* Deferred.await(limited);

      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "failed");
      const failure = terminal.type === "turn.terminal" ? terminal.failure : null;
      assert.equal(failure?.class, "usage_limit");
      assert.equal(failure?.message, "API Error: Rate limit reached");
      assert.equal(failure?.code, "rate_limit");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("waits in the terminal for the external CLAUDE.md imports dialog", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic", {
        holdAtLabel: "hook:SessionStart",
        startupDialog: "external_imports",
      });
      yield* session.probe.held;
      yield* session.until(
        (event) =>
          event.type === "provider_session.updated" &&
          event.providerSession.startupPhase === "terminal_input",
      );
      const turn = yield* session.startTurn("hello").pipe(Effect.flip, Effect.forkScoped);
      yield* settle;
      yield* TestClock.adjust(Duration.seconds(60));
      yield* settle;
      assert.deepEqual(session.probe.writes, []);

      yield* session.probe.exit(1);
      const error = yield* Fiber.join(turn);
      assert.include(String(error.cause), "CLAUDE.md imports");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect.each([{ decision: "acceptForSession" }, { decision: "acceptAlways" }] as const)(
    "sends the CLI's permission suggestions with $decision",
    ({ decision }) =>
      Effect.gen(function* () {
        const session = yield* openScripted("claude_terminal_approval");
        yield* session.startTurn("SPIKE_WRITE please write a file");
        const requested = yield* session.until(
          (event) =>
            event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending",
        );
        if (requested.type !== "runtime_request.updated") return;
        yield* session.runtime.respondToRuntimeRequest({
          requestId: requested.runtimeRequest.id,
          decision,
        });
        yield* session.until(isTerminal);

        assert.deepEqual(session.probe.permissionReplies, [
          {
            behavior: "allow",
            updatedPermissions: [{ type: "setMode", mode: "acceptEdits", destination: "session" }],
          },
        ]);
      }).pipe(Effect.provide(testLayer)),
  );

  it.effect("asks the CLI to stop when the user cancels an approval", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_approval_deny");
      yield* session.startTurn("SPIKE_WRITE please write a file");
      const requested = yield* session.until(
        (event) =>
          event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending",
      );
      if (requested.type !== "runtime_request.updated") return;
      yield* session.runtime.respondToRuntimeRequest({
        requestId: requested.runtimeRequest.id,
        decision: "cancel",
      });
      yield* session.until(isTerminal);

      assert.lengthOf(session.probe.permissionReplies, 1);
      assert.include(session.probe.permissionReplies[0], { behavior: "deny", interrupt: true });
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("denies a pending request when its turn ends and cancels its row", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_approval");
      yield* session.startTurn("SPIKE_WRITE please write a file");
      const requested = yield* session.until(
        (event) =>
          event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending",
      );
      if (requested.type !== "runtime_request.updated") return;
      const promptId = "be88eeb2-b1b0-4672-941a-531d426e6d4d";
      yield* session.probe.injectTranscript({
        type: "user",
        uuid: "injected-prompt",
        promptId,
        message: { role: "user", content: "SPIKE_WRITE please write a file" },
      });
      yield* session.probe.injectTranscript({
        type: "user",
        uuid: "injected-interrupt",
        promptId,
        message: {
          role: "user",
          content: [{ type: "text", text: "[Request interrupted by user for tool use]" }],
        },
      });
      const terminal = yield* session.until(isTerminal);

      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "interrupted");
      assert.equal(session.probe.permissionReplies[0]?.behavior, "deny");
      const reply = session.probe.permissionReplies[0];
      assert.include(reply?.behavior === "deny" ? (reply.message ?? "") : "", "turn ended");
      const settled = session.seen.findLast(
        (event) =>
          event.type === "runtime_request.updated" &&
          event.runtimeRequest.id === requested.runtimeRequest.id,
      );
      assert.equal(
        settled?.type === "runtime_request.updated" ? settled.runtimeRequest.status : null,
        "cancelled",
      );
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("cancels the request when the CLI stops waiting for its hook", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_approval");
      yield* session.startTurn("SPIKE_WRITE please write a file");
      const requested = yield* session.until(
        (event) =>
          event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending",
      );
      if (requested.type !== "runtime_request.updated") return;

      yield* session.probe.injectHook({
        name: "PermissionRequestCancelled",
        payload: { hook_event_name: "PermissionRequest" },
        requestId: "permission-1",
      });
      const cancelled = yield* session.until(
        (event) =>
          event.type === "runtime_request.updated" &&
          event.runtimeRequest.id === requested.runtimeRequest.id &&
          event.runtimeRequest.status !== "pending",
      );

      assert.equal(
        cancelled.type === "runtime_request.updated" ? cancelled.runtimeRequest.status : null,
        "cancelled",
      );
      assert.deepEqual(session.probe.permissionReplies, []);
    }).pipe(Effect.provide(testLayer)),
  );

  it.live(
    "keeps the active turn when the CLI writes a task notification with its own promptId",
    () =>
      Effect.gen(function* () {
        const session = yield* openScripted("claude_terminal_basic", {
          holdAtLabel: "transcript:assistant",
          liveClock: true,
        });
        yield* session.startTurn("hello spike line one\nline two");
        yield* session.probe.held;
        yield* session.probe.injectTranscript({
          type: "user",
          uuid: "task-notification-1",
          promptId: "task-prompt-1",
          origin: { kind: "task-notification" },
          message: { role: "user", content: "<task-notification>done</task-notification>" },
        });
        yield* session.probe.injectTranscript({
          type: "user",
          uuid: "task-notification-2",
          promptId: "task-prompt-2",
          message: { role: "user", content: "<task-notification>done</task-notification>" },
        });
        yield* session.probe.resume;
        const terminal = yield* session
          .until(isTerminal)
          .pipe(Effect.timeoutOption(Duration.seconds(5)));

        assert.equal(
          terminal._tag === "Some" && terminal.value.type === "turn.terminal"
            ? terminal.value.status
            : null,
          "completed",
        );
      }).pipe(Effect.provide(testLayer)),
  );

  it.effect("gives the attachments folder to the CLI in its settings, not as --add-dir", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic");

      const args = session.probe.launches[0]?.args ?? [];
      // `--add-dir` opens a dialog on every launch that eats the first prompt.
      assert.notInclude(args, "--add-dir");
      const settings = JSON.parse(session.probe.settingsFiles[0]?.contents ?? "{}");
      assert.deepEqual(settings.permissions?.additionalDirectories, [session.attachmentsDir]);
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("presses Enter again, a bounded number of times, until claude takes the prompt", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic", {
        holdAtLabel: "hook:UserPromptSubmit",
      });
      yield* session.startTurn("hello spike line one\nline two");
      yield* session.probe.held;
      const enters = () => session.probe.rawWrites.filter((data) => data === "\r").length;
      assert.equal(enters(), 1);

      yield* settle;
      yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_SUBMIT_RETRY_WAIT);
      yield* settle;
      assert.equal(enters(), 2);
      for (let step = 0; step < 6; step++) {
        yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_SUBMIT_RETRY_WAIT);
        yield* settle;
      }
      assert.equal(enters(), 1 + ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_SUBMIT_RETRIES);

      yield* session.probe.resume;
      const terminal = yield* session.until(isTerminal);
      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "completed");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect(
    "does not take a background task's prompt for an unsubmitted one, and Stop clears it",
    () =>
      Effect.gen(function* () {
        const session = yield* openScripted("claude_terminal_basic", {
          holdAtLabel: "hook:UserPromptSubmit",
        });
        yield* session.startTurn("hello spike line one\nline two");
        const started = yield* session.until((event) => event.type === "provider_turn.updated");
        yield* session.probe.held;
        if (started.type !== "provider_turn.updated") return;
        // Recorded from claude 2.1.332: a finished background command submits its own prompt.
        yield* session.probe.injectHook({
          name: "UserPromptSubmit",
          payload: {
            hook_event_name: "UserPromptSubmit",
            prompt_id: "task-prompt",
            prompt: "<task-notification>\n<task-id>bjdyohemd</task-id>\n<status>completed</status>",
          },
        });
        yield* session.probe.injectHook({
          name: "Stop",
          payload: {
            hook_event_name: "Stop",
            prompt_id: "task-prompt",
            last_assistant_message: "The sleep finished.",
          },
        });
        yield* settle;

        const interrupt = yield* session.runtime
          .interruptTurn({
            providerThread: session.providerThread,
            providerTurnId: started.providerTurn.id,
          })
          .pipe(Effect.forkScoped);
        yield* settle;
        yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_INTERRUPT_SUBMIT_WAIT);
        yield* Fiber.join(interrupt);
        const terminal = yield* session.until(isTerminal);

        assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "interrupted");
        assert.notInclude(session.probe.rawWrites, "\x1b");
        assert.equal(
          session.probe.rawWrites.at(-1),
          ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_CLEAR_INPUT,
        );
        assert.isFalse(
          turnItems(session.seen).some(
            (item) => item.type === "assistant_message" && item.text === "The sleep finished.",
          ),
        );
      }).pipe(Effect.provide(testLayer)),
  );

  it.effect("ends a submitted turn interrupted when claude never confirms the Esc", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic", { holdAtLabel: "hook:Stop" });
      yield* session.startTurn("hello spike line one\nline two");
      const started = yield* session.until((event) => event.type === "provider_turn.updated");
      yield* session.probe.held;
      if (started.type !== "provider_turn.updated") return;

      const interrupt = yield* session.runtime
        .interruptTurn({
          providerThread: session.providerThread,
          providerTurnId: started.providerTurn.id,
        })
        .pipe(Effect.forkScoped);
      yield* settle;
      yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_INTERRUPT_WAIT);
      yield* Fiber.join(interrupt);
      const terminal = yield* session.until(isTerminal);

      assert.include(session.probe.rawWrites, "\x1b");
      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "interrupted");
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("ends local slash commands with their output and still runs model commands", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_local_command");
      const replies = () =>
        turnItems(session.seen).flatMap((item) =>
          item.type === "assistant_message" ? [item.text] : [],
        );

      yield* session.startTurn("/context");
      const context = yield* session.until(isTerminal);
      assert.equal(context.type === "turn.terminal" ? context.status : null, "completed");
      assert.isTrue(replies().some((text) => text.includes("Context usage")));
      assert.isFalse(replies().some((text) => text.includes("\x1b[")));

      // /status opens a panel in the TUI and writes nothing anywhere.
      yield* session.startTurn("/status");
      yield* settle;
      yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_COMMAND_WAIT);
      const status = yield* session.until(isTerminal);
      assert.equal(status.type === "turn.terminal" ? status.status : null, "completed");
      assert.isTrue(
        turnItems(session.seen).some(
          (item) => item.type === "notification" && item.summary.includes("/status"),
        ),
      );

      const greetStart = yield* session.startTurn("/greet").pipe(Effect.forkScoped);
      yield* settle;
      yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_PANEL_CLOSE_DELAY);
      yield* Fiber.join(greetStart);
      const greet = yield* session.until(isTerminal);
      assert.equal(greet.type === "turn.terminal" ? greet.status : null, "completed");
      assert.isTrue(replies().some((text) => text.startsWith("Reply to:")));
      assert.deepEqual(session.probe.unexpectedWrites, []);
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("keeps each turn's notification row when a later turn shows the same command", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_local_command");
      yield* session.startTurn("/context");
      yield* session.until(isTerminal);

      for (let run = 0; run < 2; run++) {
        const start = yield* session.startTurn("/status").pipe(Effect.forkScoped);
        yield* settle;
        yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_PANEL_CLOSE_DELAY);
        yield* Fiber.join(start);
        yield* settle;
        yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_COMMAND_WAIT);
        yield* session.until(isTerminal);
      }

      const shown = turnItems(session.seen).filter(
        (item) => item.type === "notification" && item.summary.includes("/status"),
      );
      assert.equal(new Set(shown.map((item) => item.id)).size, 2);
      assert.equal(new Set(shown.map((item) => item.providerTurnId)).size, 2);
    }).pipe(Effect.provide(testLayer)),
  );

  it.effect("waits in the terminal when the CLI shows a dialog it could not foresee", () =>
    Effect.gen(function* () {
      const session = yield* openScripted("claude_terminal_basic", {
        holdAtLabel: "hook:SessionStart",
      });
      yield* session.probe.held;
      const turn = yield* session
        .startTurn("hello spike line one\nline two")
        .pipe(Effect.forkScoped);
      yield* settle;
      yield* TestClock.adjust(ClaudeTerminalAdapterV2.CLAUDE_TERMINAL_READY_NOTICE_WAIT);
      yield* session.until(
        (event) =>
          event.type === "provider_session.updated" &&
          event.providerSession.startupPhase === "terminal_input",
      );
      yield* settle;
      yield* TestClock.adjust(Duration.minutes(5));
      yield* settle;
      assert.deepEqual(session.probe.writes, []);

      yield* session.probe.resume;
      yield* Fiber.join(turn);
      const terminal = yield* session.until(isTerminal);
      assert.equal(terminal.type === "turn.terminal" ? terminal.status : null, "completed");
    }).pipe(Effect.provide(testLayer)),
  );
});
