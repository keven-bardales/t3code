import {
  type ClaudeSettings,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2TurnItem,
  type OrchestrationV2TurnItemStatus,
  type ProviderApprovalDecision,
  ProviderDriverKind,
  type ProviderInstanceId,
  type RuntimeRequestId,
  TERMINAL_BRACKETED_PASTE_END,
  TERMINAL_BRACKETED_PASTE_START,
} from "@t3tools/contracts";
import {
  ProviderAdapterDriverCreateError,
  type ProviderAdapterDriverCreateInput,
} from "@t3tools/provider-core/server/adapterDriver";
import { providerMessageTextWithAttachmentPaths } from "@t3tools/provider-core/server/attachmentPrompt";
import {
  makeProviderFailure,
  makeProviderFailureTurnItem,
} from "@t3tools/provider-core/server/failure";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import type { PermissionUpdate } from "@anthropic-ai/claude-agent-sdk";
import { tokenizeCliArgs } from "@t3tools/shared/cliArgs";
import { applyClaudePromptEffortPrefix } from "@t3tools/shared/model";
import * as HostProcess from "@t3tools/shared/HostProcess";
import type * as Cause from "effect/Cause";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import { resolveAttachmentPath } from "../../attachmentStore.ts";
import { compileClaudeModelSelection } from "../../claudeModelOptions.ts";
import * as ServerConfig from "../../config.ts";
import {
  makeClaudeEnvironment,
  mergeClaudeProcessEnvironment,
} from "../../provider/Drivers/ClaudeHome.ts";
import { resolveClaudeSdkExecutablePath } from "../../provider/Drivers/ClaudeExecutable.ts";
import {
  BUNDLED_CLAUDE_MODEL_CATALOG,
  type ClaudeModelCatalog,
  scopeClaudeModelCatalog,
} from "../../provider/ClaudeModelCatalog.ts";
import { ClaudeProviderCapabilitiesV2, toSessionPermissionUpdates } from "./ClaudeAdapterV2.ts";
import {
  type ClaudeNativeToolInput,
  type ClaudeNativeToolOutput,
  NO_CLAUDE_NATIVE_TOOL_OUTPUT,
  classifyClaudeNativeTool,
  claudeCommandOutputText,
  claudeFileChangeText,
  claudeNativeToolInputValue,
  claudeNativeToolOutputText,
  claudeNativeToolOutputValue,
  commandInputFromClaudeTool,
  fileNameFromClaudeTool,
  permissionModeForClaudeRuntimePolicy,
  providerRequestKindFromClaudeTool,
  summarizeClaudeToolRequest,
  webSearchResultsFromClaudeOutput,
} from "./claudeContentBlocks.ts";
import {
  buildClaudeHookSettings,
  CLAUDE_HOOK_TOKEN_ENV,
  type ClaudeHookEvent,
} from "./ClaudeTerminalHooks.ts";
import * as ClaudeTerminalRuntime from "./ClaudeTerminalRuntime.ts";
import { type ClaudeTranscriptEntry, mapTranscriptEntry } from "./ClaudeTerminalTranscript.ts";

const CLAUDE_PROVIDER = ProviderDriverKind.make("claudeAgent");
/** How long a start may go without SessionStart before T3 says the TUI waits for the person. */
export const CLAUDE_TERMINAL_READY_NOTICE_WAIT = Duration.seconds(10);
/** How long Stop waits for the CLI to confirm an Esc before it ends the turn itself. */
export const CLAUDE_TERMINAL_INTERRUPT_WAIT = Duration.seconds(10);
/** How long a pasted prompt may sit in the TUI before the turn fails. */
export const CLAUDE_TERMINAL_SUBMIT_WAIT = Duration.seconds(30);
/** How long Stop waits for the CLI to take a prompt before it ends the turn itself. */
export const CLAUDE_TERMINAL_INTERRUPT_SUBMIT_WAIT = Duration.seconds(2);
// The TUI can drop an Enter that arrives in the same read as a paste.
export const CLAUDE_TERMINAL_SUBMIT_KEY_DELAY = Duration.millis(100);
export const CLAUDE_TERMINAL_PANEL_CLOSE_DELAY = Duration.millis(400);
/** How long each Enter waits for UserPromptSubmit before it is pressed again. */
export const CLAUDE_TERMINAL_SUBMIT_RETRY_WAIT = Duration.seconds(2);
export const CLAUDE_TERMINAL_SUBMIT_RETRIES = 3;
/** How long a slash command may show nothing before T3 ends its turn and points to the TUI. */
export const CLAUDE_TERMINAL_COMMAND_WAIT = Duration.seconds(5);
const SLASH_COMMAND = /^\/([A-Za-z0-9][\w:.-]*)(?:\s|$)/;
const LOCAL_COMMAND_OUTPUT =
  /^\s*<local-command-(?:stdout|stderr)>([\s\S]*?)(?:<\/local-command-(?:stdout|stderr)>\s*)?$/;
const ANSI_SEQUENCE = /\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)/g;
// Stop can reach the hook before the last JSONL lines; fs.watch on Windows may miss that write.
const STOP_TAIL_RETRIES = [100, 300, 1000, 2000, 4000].map((millis) => Duration.millis(millis));
/** Ctrl+E then Ctrl+U: clears a draft typed in the TUI so a pasted prompt is not appended to it. */
export const CLAUDE_TERMINAL_CLEAR_INPUT = "\x05\x15";
export const CLAUDE_TERMINAL_INPUT_NOTICE = "Claude is waiting for input in the terminal.";
// Notifications that mean the TUI shows something only the Terminal view can answer.
const TERMINAL_INPUT_NOTIFICATIONS: ReadonlySet<string> = new Set([
  "permission_prompt",
  "elicitation_dialog",
  "agent_needs_input",
]);
// User lines the CLI writes for itself; they carry their own promptId but start no turn.
const NON_PROMPT_TEXT =
  /^\s*<(?:task-notification|command-name|command-message|command-args|local-command-stdout|local-command-stderr|local-command-caveat|system-reminder|bash-input|bash-stdout|bash-stderr|user-memory-input)>/;
const DECLINE_MESSAGE = "The user declined this in T3 Code.";
const TURN_ENDED_MESSAGE = "The turn ended in T3 Code before this was answered.";
const NOT_SUBMITTED_MESSAGE =
  "Claude did not take the prompt. Open the Terminal view to see what it is waiting for.";

const ClaudeTerminalProviderCapabilitiesV2 = {
  ...ClaudeProviderCapabilitiesV2,
  sessions: { ...ClaudeProviderCapabilitiesV2.sessions, supportsModelSwitchInSession: false },
  threads: {
    ...ClaudeProviderCapabilitiesV2.threads,
    canRollbackThread: false,
    canForkThread: false,
    canForkFromTurn: false,
    canForkWhileSourceRunning: false,
  },
  turns: {
    ...ClaudeProviderCapabilitiesV2.turns,
    supportsNativeResume: false,
    supportsActiveSteering: false,
    terminalStatusQuality: "weak",
  },
  streaming: {
    streamsAssistantText: false,
    streamsReasoning: false,
    streamsToolOutput: false,
    streamsPlanText: false,
    emitsMessageCompleted: true,
  },
  tools: {
    ...ClaudeProviderCapabilitiesV2.tools,
    supportsDynamicToolCallbacks: false,
    supportsBackgroundWait: false,
  },
  planning: {
    emitsPlanUpdated: false,
    emitsTodoList: false,
    emitsProposedPlan: false,
    supportsStructuredQuestions: false,
    planDeltasHaveItemIds: false,
  },
  subagents: {
    supportsSubagents: false,
    exposesSubagentThreadIds: false,
    emitsSubagentLifecycle: false,
    canWaitForSubagents: false,
    canCloseSubagents: false,
    canForkSubagentThread: false,
  },
  context: {
    ...ClaudeProviderCapabilitiesV2.context,
    acceptsSystemContext: false,
    acceptsDeveloperContext: false,
    canGenerateSummaries: false,
  },
  checkpointing: {
    ...ClaudeProviderCapabilitiesV2.checkpointing,
    supportsNestedCheckpointScopes: false,
    providerCanRollbackConversation: false,
    providerRollbackReturnsSnapshot: false,
  },
} satisfies OrchestrationV2ProviderCapabilities;

export interface ClaudeTerminalAdapterV2Options {
  readonly instanceId: ProviderInstanceId;
  readonly settings: ClaudeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly attachmentsDir: string;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly modelCatalog?: Effect.Effect<ClaudeModelCatalog>;
  /** The SDK adapter's model routing, so `--model` names an id Claude Code's backend accepts. */
  readonly routeModelCatalog?: (
    catalog: ClaudeModelCatalog,
    cwd: string | null,
  ) => Effect.Effect<ClaudeModelCatalog>;
  /** Called with the launch cwd on each process's first SessionStart. */
  readonly onSessionInit?: (cwd: string) => Effect.Effect<void>;
  /** Called when a turn stops on a usage limit; hooks carry no limit windows, so it re-reads them. */
  readonly onUsageLimited?: Effect.Effect<void>;
}

// A Claude Code session that launched T3 exports these; a child that inherits them acts as part
// of that session and stops writing its own transcript.
const PARENT_SESSION_VARIABLES = new Set([
  "CLAUDECODE",
  "CLAUDE_CODE_ENTRYPOINT",
  "CLAUDE_CODE_CHILD_SESSION",
  "CLAUDE_CODE_SSE_PORT",
  "CLAUDE_CODE_SESSION_ID",
  "CLAUDE_CODE_HOST_SESSION_ID",
  "CLAUDE_CODE_SESSION_ATTENDED",
  "CLAUDE_CODE_MESSAGING_SOCKET",
  "CLAUDE_CODE_MESSAGING_TOKEN",
  "CLAUDE_CODE_EXECPATH",
  "CLAUDE_CODE_DESKTOP_APP_VERSION",
  "CLAUDE_PID",
  "CLAUDE_AGENT_SDK_VERSION",
]);

function claudeTerminalEnvironment(environment: NodeJS.ProcessEnv): Record<string, string> {
  const result: Record<string, string> = {};
  for (const [name, value] of Object.entries(environment)) {
    if (value !== undefined && !PARENT_SESSION_VARIABLES.has(name)) result[name] = value;
  }
  return result;
}

const nativeRef = (nativeId: string, strength: "strong" | "weak" = "strong") => ({
  driver: CLAUDE_PROVIDER,
  nativeId,
  strength,
});

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const stringField = (payload: Record<string, unknown>, key: string) =>
  typeof payload[key] === "string" ? payload[key] : undefined;

const jsonArgument = (value: unknown) => JSON.stringify(value) ?? "";

const USAGE_LIMIT_PATTERN = /rate.?limit|usage.?limit/i;

const toolInput = (value: unknown): ClaudeNativeToolInput =>
  isRecord(value) ? { type: "record", value } : { type: "non_record", value };

interface ToolState {
  readonly toolUseId: string;
  name: string;
  input: unknown;
  status: OrchestrationV2TurnItemStatus;
  output: ClaudeNativeToolOutput;
}

interface ActiveTurn {
  readonly input: ProviderAdapter.ProviderAdapterV2TurnInput;
  providerTurn: OrchestrationV2ProviderTurn;
  promptId: string | undefined;
  /** The slash command this turn typed, which may run without the model. */
  readonly command: string | undefined;
  readonly submitted: Deferred.Deferred<void>;
  readonly done: Deferred.Deferred<void>;
  readonly ordinals: Map<string, number>;
  readonly started: Map<string, DateTime.Utc>;
  readonly tools: Map<string, ToolState>;
  nextOrdinal: number;
  lastPreToolUse: string | undefined;
  stopMessage: string | undefined;
  lastText: string | undefined;
  notifications: number;
}

/** A prompt typed in the TUI before T3 Code started a run for it. */
interface Wake {
  readonly promptId: string;
  readonly prompt: string | undefined;
  readonly hooks: Array<ClaudeHookEvent>;
}

interface PendingRequest {
  readonly hookRequestId: string;
  readonly toolName: string;
  readonly suggestions: ReadonlyArray<PermissionUpdate>;
  request: OrchestrationV2RuntimeRequest;
  node: OrchestrationV2ExecutionNode;
  item: Extract<OrchestrationV2TurnItem, { readonly type: "approval_request" }>;
  readonly turn: ActiveTurn;
}

interface Launch {
  readonly generation: number;
  readonly scope: Scope.Closeable;
  readonly process: ClaudeTerminalRuntime.ClaudeTerminalProcess;
  readonly poke: Effect.Effect<void>;
  readonly respond: ClaudeTerminalRuntime.ClaudeTerminalHookSession["respond"];
  readonly dialog: ClaudeTerminalRuntime.ClaudeTerminalStartupDialog | undefined;
  /** SessionStart already reached this process. */
  initialized: boolean;
  /** Settles on SessionStart; fails when this process exits or is replaced first. */
  readonly ready: Deferred.Deferred<void, string>;
  readonly nativeId: string;
  readonly threadId: string;
  readonly settings: LaunchSettings;
  /** Whether the CLI has a conversation on disk to `--resume`. */
  hasConversation: boolean;
  /** A slash command left a panel open that the next paste would land in. */
  panelOpen: boolean;
}

/** What a running process was started with; a turn that asks for other values relaunches it. */
interface LaunchSettings {
  readonly permissionMode: string;
  readonly model: string;
  readonly effort: string | undefined;
  readonly promptEffort: string | undefined;
  /** Claude Code settings the selection sets, as the `--settings` keys the SDK applies live. */
  readonly settings: Readonly<Record<string, unknown>>;
  readonly cwd: string;
}

const sameLaunchSettings = (left: LaunchSettings, right: LaunchSettings) =>
  left.permissionMode === right.permissionMode &&
  left.model === right.model &&
  left.effort === right.effort &&
  JSON.stringify(left.settings) === JSON.stringify(right.settings) &&
  left.cwd === right.cwd;

const isPermissionUpdate = (value: unknown): value is PermissionUpdate =>
  isRecord(value) && typeof value["type"] === "string";

const textOf = (content: unknown): string | undefined => {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return undefined;
  const first = content.find((block) => isRecord(block) && block["type"] === "text");
  return isRecord(first) && typeof first["text"] === "string" ? first["text"] : undefined;
};

/** A user line that starts a new prompt, not a notice the CLI wrote mid-turn with its own id. */
const isPromptEntry = (entry: ClaudeTranscriptEntry) => {
  if (entry.type !== "user" || entry.promptId === undefined) return false;
  if (!mapTranscriptEntry(entry).some((block) => block.kind === "user_text")) return false;
  const origin = entry.line["origin"];
  // A typed slash command is recorded as `<command-name>` text with a human origin.
  if (isRecord(origin) && typeof origin["kind"] === "string") return origin["kind"] === "human";
  const text = textOf(entry.content);
  return text !== undefined && !NON_PROMPT_TEXT.test(text);
};

const isSystemPromptText = (text: string | undefined) =>
  text !== undefined && NON_PROMPT_TEXT.test(text);

const localCommandOutput = (entry: ClaudeTranscriptEntry) => {
  const content = entry.line["content"];
  if (typeof content !== "string") return undefined;
  const match = LOCAL_COMMAND_OUTPUT.exec(content);
  return match === null ? undefined : (match[1] ?? "").replace(ANSI_SEQUENCE, "").trim();
};

export const makeClaudeTerminalAdapterV2 = Effect.fn("makeClaudeTerminalAdapterV2")(function* (
  options: ClaudeTerminalAdapterV2Options,
) {
  const runtimeSeam = yield* ClaudeTerminalRuntime.ClaudeTerminalRuntime;
  const continuationRequests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  const random = yield* SecureRandom.SecureRandom;
  const path = yield* Path.Path;
  const homeDirectory = yield* HostProcess.HomeDirectory;
  const idAllocator = options.idAllocator;
  const loadModelCatalog = (
    options.modelCatalog ?? Effect.succeed(BUNDLED_CLAUDE_MODEL_CATALOG)
  ).pipe(Effect.map((catalog) => scopeClaudeModelCatalog(catalog, options.settings.customModels)));
  const routeModelCatalog = options.routeModelCatalog ?? Effect.succeed;

  const homePath = options.settings.homePath.trim();
  const configDir =
    homePath.length > 0
      ? path.resolve(expandHomePath(homePath, homeDirectory))
      : path.resolve(
          options.environment.CLAUDE_CONFIG_DIR?.trim() || path.join(homeDirectory, ".claude"),
        );
  const claudeJsonPath =
    homePath.length > 0 || options.environment.CLAUDE_CONFIG_DIR?.trim()
      ? path.join(configDir, ".claude.json")
      : path.join(homeDirectory, ".claude.json");
  const baseEnvironment = {
    ...claudeTerminalEnvironment(options.environment),
    ...(homePath.length > 0 ? { CLAUDE_CONFIG_DIR: configDir } : {}),
  };
  const executable = yield* resolveClaudeSdkExecutablePath(
    expandHomePath(options.settings.binaryPath, homeDirectory),
    options.environment,
  );
  // An npm install without the native binary resolves to its cli.js, which needs a JS runtime. A
  // single executable runs only T3 Code itself, so that case uses the node on PATH.
  const command = executable.endsWith(".js")
    ? {
        command: (yield* HostProcess.IsExecutable) ? "node" : yield* HostProcess.ExecutablePath,
        prefix: [executable],
      }
    : { command: executable, prefix: [] };

  const protocolError = (detail: string, cause?: unknown) =>
    new ProviderAdapter.ProviderAdapterProtocolError({
      driver: CLAUDE_PROVIDER,
      detail,
      ...(cause === undefined ? {} : { cause }),
    });

  return ProviderAdapter.ProviderAdapterV2.of({
    instanceId: options.instanceId,
    driver: CLAUDE_PROVIDER,
    getCapabilities: Effect.fn("ClaudeTerminalAdapterV2.getCapabilities")(function () {
      return Effect.succeed(ClaudeTerminalProviderCapabilitiesV2);
    }),
    planSelectionTransition: Effect.fn("ClaudeTerminalAdapterV2.planSelectionTransition")(
      function () {
        return Effect.succeed(turnScopedSelectionTransition());
      },
    ),
    openSession: Effect.fn("ClaudeTerminalAdapterV2.openSession")(function* (
      input: ProviderAdapter.ProviderAdapterV2OpenSessionInput,
    ) {
      if (!options.settings.enabled) return yield* protocolError("Claude is disabled");
      const scope = yield* Effect.scope;
      const cwd = input.runtimePolicy.cwd ?? homeDirectory;
      const now = yield* DateTime.now;
      let session: OrchestrationV2ProviderSession = {
        id: input.providerSessionId,
        driver: CLAUDE_PROVIDER,
        providerInstanceId: options.instanceId,
        status: "starting",
        cwd,
        model: input.modelSelection.model,
        capabilities: ClaudeTerminalProviderCapabilitiesV2,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      };
      const events = yield* Queue.unbounded<
        ProviderAdapter.ProviderAdapterV2Event,
        ProviderAdapter.ProviderAdapterV2Error | Cause.Done
      >();
      const permit = yield* Semaphore.make(1);
      let thread: OrchestrationV2ProviderThread | undefined;
      let launch: Launch | undefined;
      let generation = 0;
      let active: ActiveTurn | undefined;
      let wake: Wake | undefined;
      let stopped = false;
      let segment: string | undefined;
      const segments = new Map<string, Array<ClaudeTranscriptEntry>>();
      const pending = new Map<RuntimeRequestId, PendingRequest>();

      const emit = (event: ProviderAdapter.ProviderAdapterV2Event) =>
        Queue.offer(events, event).pipe(Effect.asVoid);

      const updateSession = Effect.fnUntraced(function* (
        status: OrchestrationV2ProviderSession["status"],
        patch: { readonly startupPhase?: string | undefined; readonly lastError?: string } = {},
      ) {
        const { startupPhase: previousPhase, ...current } = session;
        const startupPhase = "startupPhase" in patch ? patch.startupPhase : previousPhase;
        const lastError = patch.lastError ?? (status === "error" ? session.lastError : null);
        if (
          session.status === status &&
          previousPhase === startupPhase &&
          session.lastError === lastError
        ) {
          return;
        }
        session = {
          ...current,
          status,
          ...(startupPhase === undefined ? {} : { startupPhase }),
          lastError,
          updatedAt: yield* DateTime.now,
        };
        yield* emit({
          type: "provider_session.updated",
          driver: CLAUDE_PROVIDER,
          providerSession: session,
        });
      });

      // A client that attaches before the PTY exists would be refused, so the id waits for it.
      const announceTerminal = Effect.fnUntraced(function* () {
        if (session.interactiveTerminal !== undefined) return;
        session = {
          ...session,
          interactiveTerminal: { terminalId: ClaudeTerminalRuntime.CLAUDE_PROVIDER_TERMINAL_ID },
          updatedAt: yield* DateTime.now,
        };
        yield* emit({
          type: "provider_session.updated",
          driver: CLAUDE_PROVIDER,
          providerSession: session,
        });
      });

      const updateThread = Effect.fnUntraced(function* (
        patch: Partial<OrchestrationV2ProviderThread>,
      ) {
        if (!thread) return;
        thread = { ...thread, ...patch, updatedAt: yield* DateTime.now };
        yield* emit({
          type: "provider_thread.updated",
          driver: CLAUDE_PROVIDER,
          providerThread: thread,
        });
      });

      const baseItem = (turn: ActiveTurn, key: string, time: DateTime.Utc) => {
        if (!turn.ordinals.has(key)) turn.ordinals.set(key, turn.nextOrdinal++);
        if (!turn.started.has(key)) turn.started.set(key, time);
        const identity = `${options.instanceId}:${turn.input.providerThread.id}:${key}`;
        return {
          id: idAllocator.derive.turnItemFromProviderItem({
            driver: CLAUDE_PROVIDER,
            nativeItemId: identity,
          }),
          nodeId: idAllocator.derive.nodeFromProviderItem({
            driver: CLAUDE_PROVIDER,
            nativeItemId: identity,
          }),
          threadId: turn.input.threadId,
          runId: turn.input.runId,
          providerThreadId: turn.input.providerThread.id,
          providerTurnId: turn.providerTurn.id,
          parentItemId: null,
          ordinal: turn.ordinals.get(key)!,
          startedAt: turn.started.get(key)!,
          updatedAt: time,
        };
      };

      const publishItem = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        kind: OrchestrationV2ExecutionNode["kind"],
        turnItem: OrchestrationV2TurnItem,
      ) {
        yield* emit({
          type: "node.updated",
          driver: CLAUDE_PROVIDER,
          node: {
            id: turnItem.nodeId ?? turn.input.rootNodeId,
            threadId: turnItem.threadId,
            runId: turnItem.runId,
            parentNodeId: turn.input.rootNodeId,
            rootNodeId: turn.input.rootNodeId,
            kind,
            status: turnItem.status,
            countsForRun: false,
            providerThreadId: turn.input.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            nativeItemRef: turnItem.nativeItemRef,
            runtimeRequestId: turnItem.type === "approval_request" ? turnItem.requestId : null,
            checkpointScopeId: null,
            startedAt: turnItem.startedAt,
            completedAt: turnItem.completedAt,
          },
        });
        yield* emit({ type: "turn_item.updated", driver: CLAUDE_PROVIDER, turnItem });
      });

      const publishText = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        key: string,
        text: string,
        kind: "assistant_message" | "reasoning",
      ) {
        const time = yield* DateTime.now;
        const base = {
          ...baseItem(turn, key, time),
          nativeItemRef: nativeRef(key),
          status: "completed" as const,
          title: null,
          completedAt: time,
        };
        if (kind === "reasoning") {
          yield* publishItem(turn, "reasoning", {
            ...base,
            type: "reasoning",
            text,
            streaming: false,
          });
          return;
        }
        const messageId = idAllocator.derive.messageFromProviderItem({
          driver: CLAUDE_PROVIDER,
          nativeItemId: `${options.instanceId}:${turn.input.providerThread.id}:${key}`,
        });
        yield* emit({
          type: "message.updated",
          driver: CLAUDE_PROVIDER,
          message: {
            id: messageId,
            threadId: turn.input.threadId,
            runId: turn.input.runId,
            nodeId: base.nodeId,
            role: "assistant",
            text,
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "provider",
            createdAt: base.startedAt,
            updatedAt: time,
          },
        });
        yield* publishItem(turn, "assistant_message", {
          ...base,
          type: "assistant_message",
          messageId,
          text,
          streaming: false,
        });
      });

      const publishTool = Effect.fnUntraced(function* (turn: ActiveTurn, tool: ToolState) {
        const time = yield* DateTime.now;
        const classification = classifyClaudeNativeTool(tool.name);
        const nativeInput = toolInput(tool.input);
        const settled = tool.status !== "running" && tool.status !== "waiting";
        const base = {
          ...baseItem(turn, `tool:${tool.toolUseId}`, time),
          nativeItemRef: nativeRef(tool.toolUseId),
          status: tool.status,
          title: summarizeClaudeToolRequest(tool.name, nativeInput),
          completedAt: settled ? time : null,
        };
        let turnItem: OrchestrationV2TurnItem;
        switch (classification.itemType) {
          case "command_execution": {
            const output = claudeCommandOutputText(tool.output);
            turnItem = {
              ...base,
              type: "command_execution",
              input: commandInputFromClaudeTool(tool.name, nativeInput),
              ...(output.length === 0 ? {} : { output }),
            };
            break;
          }
          case "file_change": {
            const diffStr = claudeFileChangeText(tool.output);
            turnItem = {
              ...base,
              type: "file_change",
              fileName: fileNameFromClaudeTool(tool.name, nativeInput),
              ...(diffStr.length === 0 ? {} : { diffStr }),
            };
            break;
          }
          case "web_search": {
            const results = webSearchResultsFromClaudeOutput(tool.output);
            turnItem = {
              ...base,
              type: "web_search",
              ...(results.length === 0 ? {} : { results: [...results] }),
            };
            break;
          }
          case "dynamic_tool": {
            const output =
              claudeNativeToolOutputValue(tool.output) ??
              (claudeNativeToolOutputText(tool.output) || undefined);
            turnItem = {
              ...base,
              type: "dynamic_tool",
              toolName: tool.name,
              input: claudeNativeToolInputValue(nativeInput),
              ...(output === undefined ? {} : { output }),
            };
            break;
          }
        }
        yield* publishItem(turn, "tool_call", turnItem);
      });

      const upsertTool = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        toolUseId: string,
        patch: Partial<Omit<ToolState, "toolUseId">>,
      ) {
        const existing = turn.tools.get(toolUseId);
        const tool: ToolState = existing ?? {
          toolUseId,
          name: patch.name ?? "tool",
          input: patch.input,
          status: "running",
          output: NO_CLAUDE_NATIVE_TOOL_OUTPUT,
        };
        if (existing && existing.status !== "running" && patch.status === undefined) return;
        Object.assign(tool, patch);
        turn.tools.set(toolUseId, tool);
        yield* publishTool(turn, tool);
      });

      const publishRequest = Effect.fnUntraced(function* (entry: PendingRequest) {
        yield* emit({ type: "node.updated", driver: CLAUDE_PROVIDER, node: entry.node });
        yield* emit({ type: "turn_item.updated", driver: CLAUDE_PROVIDER, turnItem: entry.item });
        yield* emit({
          type: "runtime_request.updated",
          driver: CLAUDE_PROVIDER,
          threadId: entry.turn.input.threadId,
          runtimeRequest: entry.request,
        });
      });

      const settleRequest = Effect.fnUntraced(function* (
        entry: PendingRequest,
        status: "resolved" | "cancelled",
        decision?: ProviderApprovalDecision,
      ) {
        if (!pending.delete(entry.request.id)) return;
        const time = yield* DateTime.now;
        const itemStatus = status === "resolved" ? "completed" : "cancelled";
        entry.request = {
          ...entry.request,
          status,
          resolvedAt: time,
          ...(decision === undefined ? {} : { decision }),
        };
        entry.node = { ...entry.node, status: itemStatus, completedAt: time };
        entry.item = { ...entry.item, status: itemStatus, completedAt: time, updatedAt: time };
        yield* publishRequest(entry);
        if (active && pending.size === 0) yield* updateSession("running");
      });

      const openRequest = Effect.fnUntraced(function* (turn: ActiveTurn, event: ClaudeHookEvent) {
        if (event.requestId === undefined) return;
        const toolName = stringField(event.payload, "tool_name") ?? "tool";
        const nativeInput = toolInput(event.payload["tool_input"]);
        const toolUseId = turn.lastPreToolUse;
        const requestId = yield* idAllocator.allocate
          .runtimeRequest({
            driver: CLAUDE_PROVIDER,
            providerTurnId: turn.providerTurn.id,
            nativeRequestId: event.requestId,
          })
          .pipe(Effect.mapError((cause) => protocolError("Cannot allocate Claude request", cause)));
        const time = yield* DateTime.now;
        const nodeId = idAllocator.derive.approvalNode({ requestId });
        const kind = providerRequestKindFromClaudeTool(toolName);
        const ref = nativeRef(toolUseId ?? event.requestId);
        const suggestions = event.payload["permission_suggestions"];
        const entry: PendingRequest = {
          hookRequestId: event.requestId,
          toolName,
          suggestions: Array.isArray(suggestions) ? suggestions.filter(isPermissionUpdate) : [],
          turn,
          request: {
            id: requestId,
            nodeId,
            providerTurnId: turn.providerTurn.id,
            nativeRequestRef: ref,
            kind,
            status: "pending",
            responseCapability: { type: "live", providerSessionId: input.providerSessionId },
            createdAt: time,
            resolvedAt: null,
          },
          node: {
            id: nodeId,
            threadId: turn.input.threadId,
            runId: turn.input.runId,
            parentNodeId: turn.input.rootNodeId,
            rootNodeId: turn.input.rootNodeId,
            kind: "approval_request",
            status: "waiting",
            countsForRun: false,
            providerThreadId: turn.input.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            nativeItemRef: ref,
            runtimeRequestId: requestId,
            checkpointScopeId: null,
            startedAt: time,
            completedAt: null,
          },
          item: {
            ...baseItem(turn, `request:${event.requestId}`, time),
            id: idAllocator.derive.approvalTurnItem({ requestId }),
            nodeId,
            nativeItemRef: ref,
            status: "waiting",
            title: null,
            completedAt: null,
            type: "approval_request",
            requestId,
            requestKind: kind,
            prompt: summarizeClaudeToolRequest(toolName, nativeInput),
          },
        };
        pending.set(requestId, entry);
        yield* publishRequest(entry);
        yield* updateSession("waiting");
      });

      const finish = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        status: "completed" | "interrupted" | "failed",
        failureMessage?: string,
        failureClass?: "usage_limit" | "provider_error" | "transport_error",
        failureCode?: string,
      ) {
        if (active !== turn) return;
        active = undefined;
        if (turn.promptId !== undefined) segments.delete(turn.promptId);
        const completedAt = yield* DateTime.now;
        for (const tool of turn.tools.values()) {
          if (tool.status !== "running") continue;
          tool.status = status === "completed" ? "completed" : status;
          yield* publishTool(turn, tool);
        }
        for (const entry of pending.values()) {
          if (entry.turn !== turn) continue;
          // The CLI would otherwise hold the tool until the hook times out.
          if (launch) {
            yield* launch.respond(entry.hookRequestId, {
              behavior: "deny",
              message: TURN_ENDED_MESSAGE,
            });
          }
          yield* settleRequest(entry, "cancelled");
        }
        turn.providerTurn = { ...turn.providerTurn, status, completedAt };
        yield* emit({
          type: "provider_turn.updated",
          driver: CLAUDE_PROVIDER,
          threadId: turn.input.threadId,
          providerTurn: turn.providerTurn,
        });
        yield* updateThread({ status: "idle" });
        yield* updateSession("ready");
        if (status === "failed") {
          const failure = makeProviderFailure({
            message: failureMessage ?? "Claude turn failed.",
            class: failureClass ?? "provider_error",
            ...(failureCode === undefined ? {} : { code: failureCode }),
            ...(failureClass === "usage_limit" ? { retryable: true } : {}),
          });
          const ordinal = turn.nextOrdinal++;
          yield* emit({
            type: "turn_item.updated",
            driver: CLAUDE_PROVIDER,
            turnItem: makeProviderFailureTurnItem({
              driver: CLAUDE_PROVIDER,
              threadId: turn.input.threadId,
              runId: turn.input.runId,
              nodeId: turn.input.rootNodeId,
              providerThreadId: turn.input.providerThread.id,
              providerTurnId: turn.providerTurn.id,
              itemOrdinal: ordinal,
              failure,
              occurredAt: completedAt,
            }),
          });
          yield* emit({
            type: "turn.terminal",
            driver: CLAUDE_PROVIDER,
            providerThreadId: turn.providerTurn.providerThreadId,
            providerTurnId: turn.providerTurn.id,
            runOrdinal: turn.input.runOrdinal,
            status,
            failure,
            failureItemOrdinal: ordinal,
            threadDisposition: "reusable",
          });
        } else {
          yield* emit({
            type: "turn.terminal",
            driver: CLAUDE_PROVIDER,
            providerThreadId: turn.providerTurn.providerThreadId,
            providerTurnId: turn.providerTurn.id,
            runOrdinal: turn.input.runOrdinal,
            status,
            failure: null,
            threadDisposition: "reusable",
          });
        }
        yield* Deferred.succeed(turn.submitted, undefined);
        yield* Deferred.succeed(turn.done, undefined);
      });

      const applyEntry = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        entry: ClaudeTranscriptEntry,
      ) {
        if (entry.type === "system") {
          return entry.subtype === "turn_duration" ? yield* finish(turn, "completed") : undefined;
        }
        for (const block of mapTranscriptEntry(entry)) {
          if (active !== turn) return;
          switch (block.kind) {
            case "user_text":
              break;
            case "text":
              yield* publishText(turn, block.key, block.text, "assistant_message");
              turn.lastText = block.text;
              break;
            case "thinking":
              yield* publishText(turn, block.key, block.text, "reasoning");
              break;
            case "tool_use":
              yield* upsertTool(turn, block.toolUseId, { name: block.name, input: block.input });
              break;
            case "tool_result":
              yield* upsertTool(turn, block.toolUseId, {
                status: block.isError ? "failed" : "completed",
                output: block.output,
              });
              break;
            case "interrupt":
              return yield* finish(turn, "interrupted");
          }
        }
        // Stop reaches the hook before the JSONL catches up; its last message marks the end.
        if (turn.stopMessage !== undefined && turn.stopMessage === turn.lastText) {
          yield* finish(turn, "completed");
        }
      });

      const flushSegment = Effect.fnUntraced(function* (turn: ActiveTurn) {
        if (turn.promptId === undefined) return;
        const entries = segments.get(turn.promptId);
        if (!entries) return;
        for (let entry = entries.shift(); entry !== undefined; entry = entries.shift()) {
          yield* applyEntry(turn, entry);
          if (active !== turn) return;
        }
      });

      // A command the CLI runs itself fires no hook and writes its output as a system line.
      const onLocalCommand = Effect.fnUntraced(function* (entry: ClaudeTranscriptEntry) {
        const turn = active;
        if (!turn || turn.command === undefined || turn.promptId !== undefined) return;
        const output = localCommandOutput(entry);
        if (output === undefined) return;
        if (output.length > 0) {
          yield* publishText(turn, `local:${entry.uuid}`, output, "assistant_message");
        }
        yield* finish(turn, "completed");
      });

      const onTranscript = Effect.fnUntraced(function* (entry: ClaudeTranscriptEntry) {
        if (entry.type === "system" && entry.subtype === "local_command") {
          return yield* onLocalCommand(entry);
        }
        if (entry.type === "user" && entry.promptId !== undefined && isPromptEntry(entry)) {
          segment = entry.promptId;
          for (const key of segments.keys()) {
            if (key !== segment && key !== active?.promptId && key !== wake?.promptId) {
              segments.delete(key);
            }
          }
        }
        if (segment === undefined) return;
        const entries = segments.get(segment) ?? [];
        entries.push(entry);
        segments.set(segment, entries);
        if (active?.promptId === segment) yield* flushSegment(active);
      });

      const publishNotification = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        payload: Record<string, unknown>,
      ) {
        const kind = stringField(payload, "notification_type") ?? "";
        const waitsInTerminal = TERMINAL_INPUT_NOTIFICATIONS.has(kind);
        const ownRequest = [...pending.values()].some((entry) => entry.turn === turn);
        // T3 already shows the approval this notification is about.
        if (kind === "permission_prompt" && ownRequest) return;
        const summary = waitsInTerminal
          ? CLAUDE_TERMINAL_INPUT_NOTICE
          : (stringField(payload, "message")?.trim() ?? "");
        if (summary.length === 0) return;
        const time = yield* DateTime.now;
        turn.notifications += 1;
        const key = `notification:${turn.providerTurn.id}:${turn.notifications}`;
        yield* emit({
          type: "turn_item.updated",
          driver: CLAUDE_PROVIDER,
          turnItem: {
            ...baseItem(turn, key, time),
            nodeId: turn.input.rootNodeId,
            nativeItemRef: nativeRef(key, "weak"),
            status: "completed",
            title: stringField(payload, "title") ?? null,
            completedAt: time,
            type: "notification",
            source: { kind: "system" },
            outcome: "updated",
            summary,
          },
        });
      });

      const applyHook = Effect.fnUntraced(function* (turn: ActiveTurn, event: ClaudeHookEvent) {
        const payload = event.payload;
        switch (event.name) {
          case "Notification":
            return yield* publishNotification(turn, payload);
          case "PreToolUse": {
            const toolUseId = stringField(payload, "tool_use_id");
            if (toolUseId === undefined) return;
            turn.lastPreToolUse = toolUseId;
            yield* upsertTool(turn, toolUseId, {
              name: stringField(payload, "tool_name") ?? "tool",
              input: payload["tool_input"],
            });
            return;
          }
          case "PermissionRequest":
            return yield* openRequest(turn, event);
          case "PermissionRequestCancelled": {
            const entry = [...pending.values()].find(
              (candidate) => candidate.hookRequestId === event.requestId,
            );
            if (entry) yield* settleRequest(entry, "cancelled");
            return;
          }
          case "Stop": {
            turn.stopMessage = stringField(payload, "last_assistant_message");
            if (turn.stopMessage !== undefined && turn.stopMessage === turn.lastText) {
              return yield* finish(turn, "completed");
            }
            const current = launch;
            if (!current) return;
            yield* Effect.forEach(
              STOP_TAIL_RETRIES,
              (delay) =>
                Effect.sleep(delay).pipe(
                  Effect.andThen(
                    Effect.suspend(() => (active === turn ? current.poke : Effect.void)),
                  ),
                ),
              { discard: true },
            ).pipe(Effect.forkIn(current.scope));
            return;
          }
          case "StopFailure": {
            const error = stringField(payload, "error");
            const detail =
              stringField(payload, "last_assistant_message") ??
              stringField(payload, "error_details") ??
              error;
            const limited =
              error === "rate_limit" ||
              (error === undefined && USAGE_LIMIT_PATTERN.test(jsonArgument(payload)));
            if (limited && options.onUsageLimited && launch) {
              yield* options.onUsageLimited.pipe(Effect.forkIn(launch.scope));
            }
            return yield* finish(
              turn,
              "failed",
              detail,
              limited ? "usage_limit" : "provider_error",
              error,
            );
          }
        }
      });

      const onHook = Effect.fnUntraced(function* (event: ClaudeHookEvent) {
        const promptId = stringField(event.payload, "prompt_id");
        // Any hook means the CLI is past its startup dialogs, even if SessionStart never came.
        if (launch) yield* Deferred.succeed(launch.ready, undefined);
        switch (event.name) {
          case "SessionStart": {
            const current = launch;
            if (current) yield* Deferred.succeed(current.ready, undefined);
            yield* updateSession(active ? "running" : "ready", { startupPhase: undefined });
            if (current && !current.initialized) {
              current.initialized = true;
              if (options.onSessionInit) {
                yield* options
                  .onSessionInit(current.settings.cwd)
                  .pipe(Effect.forkIn(current.scope));
              }
            }
            return;
          }
          case "UserPromptSubmit": {
            if (promptId === undefined) return;
            if (launch) launch.hasConversation = true;
            const prompt = stringField(event.payload, "prompt");
            // A background task's notification submits itself while a pasted prompt still waits.
            if (active && active.promptId === undefined && !isSystemPromptText(prompt)) {
              active.promptId = promptId;
              yield* Deferred.succeed(active.submitted, undefined);
              return yield* flushSegment(active);
            }
            if (active || wake || !thread?.appThreadId) return;
            const held: Wake = { promptId, prompt, hooks: [] };
            wake = held;
            yield* updateSession("running");
            yield* continuationRequests.offer({
              threadId: thread.appThreadId,
              providerThreadId: thread.id,
              driver: CLAUDE_PROVIDER,
              // The run shows the typed prompt as its user message; see publishTypedPrompt.
              detail: null,
              delivery: "adapter_buffered",
              dispatchIfCurrent: (dispatch) =>
                Effect.suspend(() =>
                  wake === held ? Effect.asSome(dispatch) : Effect.succeedNone,
                ),
              clearIfCurrent: () =>
                Effect.sync(() => {
                  if (wake === held) wake = undefined;
                }),
            });
            return;
          }
          case "PostToolUse":
          case "PostToolUseFailure":
            return;
        }
        const owner =
          active && (promptId === undefined || active.promptId === promptId) ? active : undefined;
        if (owner) return yield* applyHook(owner, event);
        if (wake && (promptId === undefined || wake.promptId === promptId)) wake.hooks.push(event);
      });

      const onExit = Effect.fnUntraced(function* (owner: number, exitCode: number) {
        if (owner !== generation || stopped) return;
        stopped = true;
        const ended = launch;
        launch = undefined;
        if (ended) yield* Deferred.fail(ended.ready, `exited with code ${exitCode}`);
        const message = `The claude process exited with code ${exitCode}.`;
        if (active) yield* finish(active, "failed", message, "transport_error");
        for (const entry of pending.values()) yield* settleRequest(entry, "cancelled");
        yield* updateThread({ status: "idle" });
        yield* updateSession("stopped", { lastError: message, startupPhase: undefined });
        yield* Queue.end(events);
      });

      const launchSettingsFor = Effect.fnUntraced(function* (
        selection: ProviderAdapter.ProviderAdapterV2OpenSessionInput["modelSelection"],
        runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy,
      ) {
        const cwd = runtimePolicy.cwd ?? homeDirectory;
        const catalog = yield* routeModelCatalog(yield* loadModelCatalog, cwd);
        const compiled = compileClaudeModelSelection(selection, catalog);
        // A custom model named like an alias would otherwise be expanded by Claude Code.
        const aliasEnv =
          compiled.pinnedAlias === undefined
            ? undefined
            : {
                [`ANTHROPIC_DEFAULT_${compiled.pinnedAlias.toUpperCase()}_MODEL`]:
                  compiled.pinnedAlias,
              };
        return {
          permissionMode: permissionModeForClaudeRuntimePolicy(runtimePolicy),
          model: compiled.apiModelId.trim(),
          effort: compiled.effort,
          promptEffort: compiled.promptEffort,
          settings: { ...compiled.settings, ...(aliasEnv === undefined ? {} : { env: aliasEnv }) },
          cwd,
        } satisfies LaunchSettings;
      });

      const stopProcess = Effect.fnUntraced(function* () {
        const current = launch;
        if (!current) return;
        generation++;
        launch = undefined;
        yield* Deferred.fail(current.ready, "was restarted");
        yield* current.process.close;
        yield* Scope.close(current.scope, Exit.void);
      });

      const startProcess = Effect.fnUntraced(function* (
        nativeId: string,
        mode: "new" | "resume",
        selection: ProviderAdapter.ProviderAdapterV2OpenSessionInput["modelSelection"],
        runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy,
        threadId: string,
      ) {
        yield* stopProcess();
        const owner = ++generation;
        stopped = false;
        const ready = yield* Deferred.make<void, string>();
        const settings = yield* launchSettingsFor(selection, runtimePolicy);
        const cwd = settings.cwd;
        session = { ...session, cwd, model: selection.model };
        const launchScope = yield* Scope.fork(scope);
        const inLaunch = <A, E>(effect: Effect.Effect<A, E, Scope.Scope>) =>
          effect.pipe(Effect.provideService(Scope.Scope, launchScope));
        const failLaunch = (cause: ClaudeTerminalRuntime.ClaudeTerminalLaunchError) =>
          Scope.close(launchScope, Exit.void).pipe(
            Effect.andThen(
              updateSession("error", { startupPhase: undefined, lastError: cause.detail }),
            ),
            Effect.andThen(Effect.fail(protocolError(cause.detail, cause))),
          );
        const hooks = yield* inLaunch(runtimeSeam.hooks(`${options.instanceId}:${nativeId}`)).pipe(
          Effect.catch(failLaunch),
        );
        // `--add-dir` asks to trust each folder on every launch; settings add them without asking.
        const extraDirs = [options.attachmentsDir, ...(runtimePolicy.workspace?.extraRoots ?? [])];
        const settingsPath = yield* inLaunch(
          runtimeSeam.writeSettings(
            jsonArgument({
              ...settings.settings,
              ...buildClaudeHookSettings(hooks.endpoint, hooks.sessionStartBridge),
              permissions: { additionalDirectories: extraDirs },
            }),
          ),
        ).pipe(Effect.catch(failLaunch));
        const args = [
          ...command.prefix,
          mode === "new" ? "--session-id" : "--resume",
          nativeId,
          "--settings",
          settingsPath,
          "--permission-mode",
          settings.permissionMode,
          ...(settings.model.length > 0 ? ["--model", settings.model] : []),
          ...(settings.effort === undefined ? [] : ["--effort", settings.effort]),
          ...tokenizeCliArgs(options.settings.launchArgs),
        ];
        const dialog = yield* runtimeSeam.startupDialog({ cwd, claudeJsonPath });
        yield* updateSession("starting", {
          startupPhase: dialog === undefined ? "launch" : "terminal_input",
        });
        const transcript = yield* inLaunch(
          runtimeSeam.transcript({
            sessionId: nativeId,
            configDir,
            startAt: mode === "new" ? "beginning" : "end",
          }),
        );
        const claude = yield* inLaunch(
          runtimeSeam.launch({
            threadId,
            cwd,
            command: command.command,
            args,
            env: { ...baseEnvironment, [CLAUDE_HOOK_TOKEN_ENV]: hooks.token },
          }),
        ).pipe(Effect.catch(failLaunch));
        yield* announceTerminal();
        launch = {
          generation: owner,
          scope: launchScope,
          process: claude,
          poke: transcript.poke,
          respond: hooks.respond,
          dialog,
          initialized: false,
          ready,
          nativeId,
          threadId,
          settings,
          hasConversation: mode === "resume",
          panelOpen: false,
        };
        const guarded = <A>(effect: Effect.Effect<A>) =>
          permit.withPermits(1)(
            Effect.suspend(() => (owner === generation ? effect.pipe(Effect.asVoid) : Effect.void)),
          );
        const report = <E>(effect: Effect.Effect<void, E>) =>
          effect.pipe(
            Effect.catch((error) => Effect.logWarning("claude terminal event failed", { error })),
          );
        yield* hooks.events.pipe(
          Stream.runForEach((event) =>
            transcript.poke.pipe(Effect.andThen(guarded(report(onHook(event))))),
          ),
          Effect.forkIn(launchScope),
        );
        yield* transcript.entries.pipe(
          Stream.runForEach((entry) => guarded(report(onTranscript(entry)))),
          Effect.forkIn(launchScope),
        );
        yield* claude.exit.pipe(
          Effect.flatMap(({ exitCode }) => permit.withPermits(1)(report(onExit(owner, exitCode)))),
          Effect.forkIn(launchScope),
        );
      });

      yield* Effect.addFinalizer(() =>
        permit
          .withPermits(1)(stopProcess())
          .pipe(Effect.andThen(Queue.end(events)), Effect.ignore),
      );

      const attach = Effect.fnUntraced(function* (args: {
        readonly threadId: ProviderAdapter.ProviderAdapterV2EnsureThreadInput["threadId"];
        readonly modelSelection: ProviderAdapter.ProviderAdapterV2EnsureThreadInput["modelSelection"];
        readonly runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy;
        readonly existing?: OrchestrationV2ProviderThread;
        readonly forceNew?: boolean;
        readonly relaunch?: boolean;
      }) {
        const existingId = args.forceNew ? undefined : args.existing?.nativeThreadRef?.nativeId;
        if (
          thread &&
          launch &&
          !args.relaunch &&
          (!existingId || thread.nativeThreadRef?.nativeId === existingId)
        ) {
          return thread;
        }
        const nativeId = existingId ?? (yield* random.uuidV4());
        const createdAt = yield* DateTime.now;
        thread =
          args.existing && existingId
            ? {
                ...args.existing,
                providerSessionId: input.providerSessionId,
                status: "idle",
                updatedAt: createdAt,
              }
            : {
                id: idAllocator.derive.providerThread({
                  driver: CLAUDE_PROVIDER,
                  providerInstanceId: options.instanceId,
                  nativeThreadId: nativeId,
                }),
                driver: CLAUDE_PROVIDER,
                providerInstanceId: options.instanceId,
                providerSessionId: input.providerSessionId,
                appThreadId: args.threadId,
                ownerNodeId: null,
                nativeThreadRef: nativeRef(nativeId),
                nativeConversationHeadRef: null,
                status: "idle",
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                forkedFrom: null,
                createdAt,
                updatedAt: createdAt,
              };
        yield* emit({
          type: "provider_thread.updated",
          driver: CLAUDE_PROVIDER,
          providerThread: thread,
        });
        yield* startProcess(
          nativeId,
          existingId ? "resume" : "new",
          args.modelSelection,
          args.runtimePolicy,
          args.threadId,
        );
        return thread;
      });

      const prompt = Effect.fnUntraced(function* (
        message: ProviderAdapter.ProviderAdapterV2TurnMessage,
        promptEffort: string | undefined,
      ) {
        const withAttachments = yield* providerMessageTextWithAttachmentPaths({
          text: message.text,
          attachments: message.attachments,
          resolveAttachmentPath: (attachment) =>
            resolveAttachmentPath({ attachmentsDir: options.attachmentsDir, attachment }),
        });
        const text =
          promptEffort === undefined
            ? withAttachments
            : applyClaudePromptEffortPrefix(withAttachments, promptEffort);
        return `${TERMINAL_BRACKETED_PASTE_START}${text}${TERMINAL_BRACKETED_PASTE_END}`;
      });

      const relaunchForTurn = Effect.fnUntraced(function* (
        turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
      ) {
        const current = launch;
        if (!current || active || wake) return;
        if (
          sameLaunchSettings(
            current.settings,
            yield* launchSettingsFor(turnInput.modelSelection, turnInput.runtimePolicy),
          )
        ) {
          return;
        }
        yield* startProcess(
          current.nativeId,
          current.hasConversation ? "resume" : "new",
          turnInput.modelSelection,
          turnInput.runtimePolicy,
          current.threadId,
        );
      });

      const publishTypedPrompt = Effect.fnUntraced(function* (turn: ActiveTurn, text: string) {
        const time = yield* DateTime.now;
        const key = `prompt:${turn.promptId}`;
        const base = baseItem(turn, key, time);
        const messageId = idAllocator.derive.messageFromProviderItem({
          driver: CLAUDE_PROVIDER,
          nativeItemId: `${options.instanceId}:${turn.input.providerThread.id}:${key}`,
        });
        yield* emit({
          type: "message.updated",
          driver: CLAUDE_PROVIDER,
          message: {
            id: messageId,
            threadId: turn.input.threadId,
            runId: turn.input.runId,
            nodeId: turn.input.rootNodeId,
            role: "user",
            text,
            attachments: [],
            streaming: false,
            // The person typed it in the Terminal view.
            createdBy: "user",
            creationSource: "provider",
            createdAt: time,
            updatedAt: time,
          },
        });
        yield* emit({
          type: "turn_item.updated",
          driver: CLAUDE_PROVIDER,
          turnItem: {
            ...base,
            createdBy: "user",
            creationSource: "provider",
            nodeId: turn.input.rootNodeId,
            nativeItemRef: nativeRef(key, "weak"),
            status: "completed",
            title: null,
            completedAt: time,
            type: "user_message",
            messageId,
            inputIntent: "turn_start",
            text,
            attachments: [],
          },
        });
      });

      const watchSubmit = Effect.fnUntraced(function* (turn: ActiveTurn) {
        const submitted = yield* Deferred.await(turn.submitted).pipe(
          Effect.timeoutOption(CLAUDE_TERMINAL_SUBMIT_WAIT),
        );
        if (submitted._tag === "Some") return;
        yield* permit.withPermits(1)(
          Effect.suspend(() =>
            active === turn && turn.promptId === undefined
              ? finish(turn, "failed", NOT_SUBMITTED_MESSAGE)
              : Effect.void,
          ),
        );
      });

      const awaitTaken = (turn: ActiveTurn, wait: Duration.Duration) =>
        Effect.raceFirst(Deferred.await(turn.submitted), Deferred.await(turn.done)).pipe(
          Effect.timeoutOption(wait),
          Effect.map((taken) => taken._tag === "Some"),
        );

      const waitingForSubmit = (turn: ActiveTurn, current: Launch) =>
        active === turn && turn.promptId === undefined && launch === current;

      // Enter goes apart from the paste and again while the TUI has not taken the prompt; an
      // extra Enter on an empty composer does nothing. A slash command may open a panel instead,
      // where Enter would act, so its turn ends after a wait and points to the Terminal view.
      const submit = Effect.fnUntraced(function* (turn: ActiveTurn, current: Launch) {
        yield* Effect.sleep(CLAUDE_TERMINAL_SUBMIT_KEY_DELAY);
        if (!waitingForSubmit(turn, current)) return;
        yield* current.process.write("\r");
        if (turn.command !== undefined) {
          if (yield* awaitTaken(turn, CLAUDE_TERMINAL_COMMAND_WAIT)) return;
          yield* current.poke;
          return yield* permit.withPermits(1)(
            Effect.suspend(() => {
              if (!waitingForSubmit(turn, current)) return Effect.void;
              current.panelOpen = true;
              return publishNotification(turn, {
                message: `Claude showed /${turn.command} in the Terminal view.`,
              }).pipe(Effect.andThen(finish(turn, "completed")));
            }),
          );
        }
        for (let attempt = 0; attempt < CLAUDE_TERMINAL_SUBMIT_RETRIES; attempt++) {
          if (yield* awaitTaken(turn, CLAUDE_TERMINAL_SUBMIT_RETRY_WAIT)) return;
          yield* permit.withPermits(1)(
            Effect.suspend(() =>
              waitingForSubmit(turn, current) ? current.process.write("\r") : Effect.void,
            ),
          );
        }
      });

      const startTurn = Effect.fnUntraced(function* (
        turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
      ) {
        const continuation =
          turnInput.message.createdBy === "agent" &&
          turnInput.message.creationSource === "provider";
        if (!continuation) {
          yield* permit.withPermits(1)(relaunchForTurn(turnInput));
          const current = launch;
          if (current) {
            const waiting = Deferred.await(current.ready).pipe(
              Effect.mapError((reason) =>
                protocolError(
                  current.dialog === "trust"
                    ? `The claude process ${reason} while it waited for you to trust this folder. Open the Terminal view and choose to trust it.`
                    : current.dialog === "external_imports"
                      ? `The claude process ${reason} while it asked about CLAUDE.md imports from outside this folder. Open the Terminal view and answer it.`
                      : `The claude process ${reason} before it was ready.`,
                ),
              ),
            );
            // A dialog T3 could not foresee waits for the person too; a paste would land in it
            // and Enter would pick its default, which can be "No, exit".
            if (current.dialog === undefined) {
              const ready = yield* waiting.pipe(
                Effect.timeoutOption(CLAUDE_TERMINAL_READY_NOTICE_WAIT),
              );
              if (ready._tag === "None") {
                yield* permit.withPermits(1)(
                  Effect.suspend(() =>
                    launch === current && !current.initialized
                      ? updateSession("starting", { startupPhase: "terminal_input" })
                      : Effect.void,
                  ),
                );
                yield* waiting;
              }
            } else {
              yield* waiting;
            }
          }
        }
        return yield* permit.withPermits(1)(
          Effect.gen(function* () {
            const current = launch;
            if (!current || !thread)
              return yield* protocolError("The claude process is not running");
            if (active || (wake && !continuation)) {
              return yield* new ProviderAdapter.ProviderAdapterProtocolError({
                driver: CLAUDE_PROVIDER,
                detail: "Claude already has an active turn; queue through the orchestrator",
                reason: "previous_turn_active",
              });
            }
            const adopted = continuation ? wake : undefined;
            if (adopted) wake = undefined;
            const startedAt = yield* DateTime.now;
            const nativeTurnId = adopted?.promptId ?? turnInput.message.messageId;
            const turn: ActiveTurn = {
              input: turnInput,
              providerTurn: {
                id: idAllocator.derive.providerTurn({
                  driver: CLAUDE_PROVIDER,
                  nativeTurnId: `${options.instanceId}:${thread.nativeThreadRef?.nativeId}:${nativeTurnId}`,
                }),
                providerThreadId: turnInput.providerThread.id,
                nodeId: turnInput.rootNodeId,
                runAttemptId: turnInput.attemptId,
                nativeTurnRef: nativeRef(nativeTurnId, "weak"),
                ordinal: turnInput.providerTurnOrdinal,
                status: "running",
                startedAt,
                completedAt: null,
              },
              promptId: adopted?.promptId,
              command:
                adopted === undefined && turnInput.message.attachments.length === 0
                  ? SLASH_COMMAND.exec(turnInput.message.text.trim())?.[1]
                  : undefined,
              submitted: yield* Deferred.make<void>(),
              done: yield* Deferred.make<void>(),
              ordinals: new Map(),
              started: new Map(),
              tools: new Map(),
              nextOrdinal: turnInput.providerTurnOrdinal * 100 + 1,
              lastPreToolUse: undefined,
              stopMessage: undefined,
              lastText: undefined,
              notifications: 0,
            };
            active = turn;
            yield* emit({
              type: "provider_turn.updated",
              driver: CLAUDE_PROVIDER,
              threadId: turnInput.threadId,
              providerTurn: turn.providerTurn,
            });
            yield* updateThread({
              status: "active",
              firstRunOrdinal: thread.firstRunOrdinal ?? turnInput.runOrdinal,
              lastRunOrdinal: turnInput.runOrdinal,
            });
            yield* updateSession("running");
            if (continuation && !adopted) return yield* finish(turn, "completed");
            if (adopted) {
              yield* Deferred.succeed(turn.submitted, undefined);
              if (
                adopted.prompt !== undefined &&
                adopted.prompt.trim().length > 0 &&
                !isSystemPromptText(adopted.prompt)
              ) {
                yield* publishTypedPrompt(turn, adopted.prompt);
              }
              for (const event of adopted.hooks) {
                if (active !== turn) break;
                yield* applyHook(turn, event);
              }
              return yield* flushSegment(turn);
            }
            // An effort keyword in front of a slash command would make it plain text.
            const pasted = yield* prompt(
              turnInput.message,
              turn.command === undefined ? current.settings.promptEffort : undefined,
            );
            if (current.panelOpen) {
              current.panelOpen = false;
              // The TUI tells a lone Esc from an escape sequence only after a pause.
              yield* current.process.write("\x1b");
              yield* Effect.sleep(CLAUDE_TERMINAL_PANEL_CLOSE_DELAY);
            }
            yield* current.process.write(CLAUDE_TERMINAL_CLEAR_INPUT);
            yield* current.process.write(pasted);
            yield* submit(turn, current).pipe(Effect.forkIn(current.scope));
            yield* watchSubmit(turn).pipe(Effect.forkIn(current.scope));
          }),
        );
      });

      const interruptTurn = Effect.fnUntraced(function* (
        args: ProviderAdapter.ProviderAdapterV2InterruptInput,
      ) {
        const turn = active;
        if (!turn || turn.providerTurn.id !== args.providerTurnId) return;
        const taken = yield* awaitTaken(turn, CLAUDE_TERMINAL_INTERRUPT_SUBMIT_WAIT);
        if (yield* Deferred.isDone(turn.done)) return;
        const current = launch;
        if (!current) return;
        // The prompt still sits in the composer, where Esc would act on whatever else the TUI
        // runs; nothing will report this turn's end, so it ends here.
        if (!taken) {
          const cleared = yield* permit.withPermits(1)(
            Effect.suspend(() =>
              active === turn && turn.promptId === undefined
                ? current.process
                    .write(CLAUDE_TERMINAL_CLEAR_INPUT)
                    .pipe(Effect.andThen(finish(turn, "interrupted")), Effect.as(true))
                : Effect.succeed(false),
            ),
          );
          if (cleared || (yield* Deferred.isDone(turn.done))) return;
        }
        yield* current.process.write("\x1b");
        // The JSONL interrupt line ends the turn; a missed file event must not hang Stop.
        const confirmed = yield* Deferred.await(turn.done).pipe(
          Effect.raceFirst(
            Effect.forever(Effect.sleep(Duration.seconds(1)).pipe(Effect.andThen(current.poke))),
          ),
          Effect.timeoutOption(CLAUDE_TERMINAL_INTERRUPT_WAIT),
        );
        if (confirmed._tag === "None") {
          yield* permit.withPermits(1)(finish(turn, "interrupted"));
        }
      });

      const respond = Effect.fnUntraced(function* (
        args: ProviderAdapter.ProviderAdapterV2RuntimeRequestResponseInput,
      ) {
        const entry = pending.get(args.requestId);
        const current = launch;
        if (!entry || !current)
          return yield* protocolError("This Claude request is no longer pending");
        const decision = args.decision ?? "decline";
        const allow =
          decision === "accept" || decision === "acceptForSession" || decision === "acceptAlways";
        const updatedPermissions =
          decision === "acceptForSession"
            ? toSessionPermissionUpdates(entry.toolName, entry.suggestions)
            : decision === "acceptAlways"
              ? entry.suggestions.length > 0
                ? entry.suggestions
                : [
                    {
                      type: "addRules" as const,
                      rules: [{ toolName: entry.toolName }],
                      behavior: "allow" as const,
                      destination: "localSettings" as const,
                    },
                  ]
              : undefined;
        yield* current.respond(
          entry.hookRequestId,
          allow
            ? {
                behavior: "allow",
                ...(updatedPermissions === undefined ? {} : { updatedPermissions }),
              }
            : {
                behavior: "deny",
                message: args.feedback ?? DECLINE_MESSAGE,
                ...(decision === "cancel" ? { interrupt: true } : {}),
              },
        );
        yield* settleRequest(entry, "resolved", decision);
      });

      const runtime: ProviderAdapter.ProviderAdapterV2SessionRuntime = {
        instanceId: options.instanceId,
        driver: CLAUDE_PROVIDER,
        providerSessionId: input.providerSessionId,
        // Turn start republishes this record, so it must carry the startup dialog and terminal.
        get providerSession() {
          return session;
        },
        canResumeAfterRestart: true,
        backgroundTasksEndWithProcess: true,
        events: Stream.fromQueue(events),
        hasPendingBackgroundWork: Effect.sync(() => wake !== undefined),
        ensureThread: (args) =>
          permit
            .withPermits(1)(
              attach({
                threadId: args.threadId,
                modelSelection: args.modelSelection,
                runtimePolicy: args.runtimePolicy,
                ...(args.existingProviderThread === undefined
                  ? {}
                  : { existing: args.existingProviderThread }),
                ...(args.forceNewNativeThread === true ? { forceNew: true } : {}),
              }),
            )
            .pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterEnsureThreadError({
                    driver: CLAUDE_PROVIDER,
                    threadId: args.threadId,
                    cause,
                  }),
              ),
            ),
        resumeThread: (args) =>
          permit
            .withPermits(1)(
              attach({
                threadId: args.threadId ?? args.providerThread.appThreadId ?? input.threadId,
                modelSelection: args.modelSelection ?? input.modelSelection,
                runtimePolicy: args.runtimePolicy ?? input.runtimePolicy,
                existing: args.providerThread,
                relaunch: true,
              }),
            )
            .pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterResumeThreadError({
                    driver: CLAUDE_PROVIDER,
                    providerSessionId: input.providerSessionId,
                    providerThreadId: args.providerThread.id,
                    cause,
                  }),
              ),
            ),
        startTurn: (args) =>
          startTurn(args).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: CLAUDE_PROVIDER,
                  threadId: args.threadId,
                  providerThreadId: args.providerThread.id,
                  runId: args.runId,
                  cause,
                }),
            ),
          ),
        steerTurn: (args) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterSteerRunUnsupportedError({
              driver: CLAUDE_PROVIDER,
              providerThreadId: args.providerThread.id,
            }),
          ),
        interruptTurn,
        unloadThread: () => permit.withPermits(1)(stopProcess()),
        respondToRuntimeRequest: (args) =>
          permit
            .withPermits(1)(respond(args))
            .pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                    driver: CLAUDE_PROVIDER,
                    requestId: args.requestId,
                    cause,
                  }),
              ),
            ),
        readThreadSnapshot: (args) =>
          Effect.sync(() => ({
            providerThread: thread ?? args.providerThread,
            messages: [],
            runtimeRequests: [...pending.values()].map((entry) => entry.request),
          })),
        rollbackThread: (args) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterRollbackThreadError({
              driver: CLAUDE_PROVIDER,
              providerThreadId: args.providerThread.id,
              checkpointId: args.target.checkpointId,
              cause: "Claude terminal mode does not support conversation rollback.",
            }),
          ),
        forkThread: (args) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterForkThreadError({
              driver: CLAUDE_PROVIDER,
              providerThreadId: args.sourceProviderThread.id,
              cause: "Claude terminal mode does not support forks.",
            }),
          ),
      };
      return runtime;
    }),
  });
});

export type ClaudeTerminalAdapterV2DriverEnv =
  | IdAllocator.IdAllocatorV2
  | Path.Path
  | SecureRandom.SecureRandom
  | ServerConfig.ServerConfig;

export type ClaudeTerminalAdapterV2DriverOptions = Pick<
  ClaudeTerminalAdapterV2Options,
  "modelCatalog" | "routeModelCatalog" | "onSessionInit" | "onUsageLimited"
>;

export const createClaudeTerminalAdapterV2 = Effect.fn("ClaudeTerminalAdapterV2Driver.create")(
  function* (
    input: ProviderAdapterDriverCreateInput<ClaudeSettings>,
    driverOptions: ClaudeTerminalAdapterV2DriverOptions,
  ) {
    const { instanceId, environment, enabled, config } = input;
    const serverConfig = yield* ServerConfig.ServerConfig;
    const baseEnvironment = yield* mergeClaudeProcessEnvironment(
      config,
      environment,
      yield* HostProcess.Environment,
    );
    const claudeEnvironment = yield* makeClaudeEnvironment(config, baseEnvironment);
    return yield* makeClaudeTerminalAdapterV2({
      ...driverOptions,
      instanceId,
      settings: { ...config, enabled },
      environment: claudeEnvironment,
      attachmentsDir: serverConfig.attachmentsDir,
      idAllocator: yield* IdAllocator.IdAllocatorV2,
    });
  },
  (effect, input, _driverOptions) =>
    effect.pipe(
      Effect.mapError(
        (cause) =>
          new ProviderAdapterDriverCreateError({
            driver: CLAUDE_PROVIDER,
            instanceId: input.instanceId,
            detail: "Failed to create Claude terminal adapter.",
            cause,
          }),
      ),
    ),
);
