import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  ClaudeSettings,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as PtyAdapter from "@t3tools/shared/PtyAdapter";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter } from "effect/http";

import * as ProcessRunner from "../../processRunner.ts";
import * as TerminalManager from "../../terminal/Manager.ts";
import * as NodePtyAdapter from "../../terminal/NodePtyAdapter.ts";
import * as ClaudeTerminalAdapterV2 from "./ClaudeTerminalAdapterV2.ts";
import * as ClaudeTerminalHooks from "./ClaudeTerminalHooks.ts";
import * as ClaudeTerminalRuntime from "./ClaudeTerminalRuntime.ts";

const decodeClaudeSettings = Schema.decodeSync(ClaudeSettings);

// Stands in for the interactive CLI: reads one bracketed paste, then writes the session JSONL
// and POSTs the hooks the way claude 2.1.332 does (Stop before the last JSONL lines). SessionStart
// goes through the command-hook bridge, as the real CLI never sends it to an HTTP hook.
const FAKE_CLAUDE_SOURCE = String.raw`
import { execSync } from "node:child_process";
import { appendFileSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
const args = process.argv.slice(2);
const sessionId = args[args.indexOf("--session-id") + 1];
const settings = JSON.parse(args[args.indexOf("--settings") + 1]);
const dir = join(process.env.CLAUDE_CONFIG_DIR, "projects", "fake-project");
mkdirSync(dir, { recursive: true });
const file = join(dir, sessionId + ".jsonl");
const hook = async (name, body) => {
  const target = settings.hooks[name]?.[0]?.hooks?.[0];
  if (!target) return;
  await fetch(target.url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: "Bearer " + process.env.T3_CLAUDE_HOOK_TOKEN,
    },
    body: JSON.stringify({ session_id: sessionId, cwd: process.cwd(), hook_event_name: name, ...body }),
  });
};
const start = settings.hooks.SessionStart?.[0]?.hooks?.[0];
if (start) execSync(start.command, { input: JSON.stringify({ session_id: sessionId, cwd: process.cwd(), hook_event_name: "SessionStart", source: "startup" }) });
const line = (entry) => appendFileSync(file, JSON.stringify({ sessionId, ...entry }) + "\n");
let buffer = "";
process.stdin.setRawMode?.(true);
process.stdout.write("fake claude ready\r\n");
process.stdin.on("data", async (chunk) => {
  buffer += chunk.toString();
  const match = /\x1b\[200~([\s\S]*)\x1b\[201~\r/.exec(buffer);
  if (!match) return;
  buffer = "";
  const prompt = match[1];
  await hook("UserPromptSubmit", { prompt });
  const user = randomUUID();
  line({ type: "user", uuid: user, parentUuid: null, isSidechain: false, message: { role: "user", content: prompt } });
  await hook("Stop", { last_assistant_message: "live fake reply", stop_hook_active: false });
  const reply = randomUUID();
  line({ type: "assistant", uuid: reply, parentUuid: user, isSidechain: false, message: { id: "msg_live", role: "assistant", content: [{ type: "text", text: "live fake reply" }] } });
  line({ type: "system", subtype: "turn_duration", uuid: randomUUID(), parentUuid: reply, isSidechain: false, durationMs: 5 });
});
`;

it.live.skipIf(HostProcess.Platform.defaultValue() === "win32")(
  "runs one turn through a real PTY, the hook route and the session JSONL",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-terminal-live-" });
      const configDir = path.join(root, "claude-home");
      const workspace = path.join(root, "workspace");
      yield* fs.makeDirectory(configDir, { recursive: true });
      yield* fs.makeDirectory(workspace, { recursive: true });
      yield* fs.writeFileString(
        path.join(configDir, ".claude.json"),
        JSON.stringify({ projects: { [workspace]: { hasTrustDialogAccepted: true } } }),
      );
      const binaryPath = writeFakeCli({
        directory: path.join(root, "bin"),
        name: "claude",
        source: FAKE_CLAUDE_SOURCE,
      });
      const manager = yield* TerminalManager.makeWithOptions({
        logsDir: path.join(root, "logs"),
        historyLineLimit: 200,
        ptyAdapter: yield* Effect.service(PtyAdapter.PtyAdapter).pipe(
          Effect.provide(NodePtyAdapter.layer),
        ),
      }).pipe(Effect.provideService(SpawnExecutableResolution, (command) => command));
      const runtimeLayer = ClaudeTerminalRuntime.layer.pipe(
        Layer.provide(Layer.succeed(TerminalManager.TerminalManager, manager)),
        Layer.provideMerge(
          HttpRouter.serve(ClaudeTerminalHooks.routeLayer, { disableListenLog: true }).pipe(
            Layer.provideMerge(ClaudeTerminalHooks.layer),
            Layer.provideMerge(NodeHttpServer.layerTest),
          ),
        ),
      );
      const instanceId = ProviderInstanceId.make("claudeAgent");
      const modelSelection = { instanceId, model: "claude-haiku-4-5" };
      const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: workspace,
      });
      const adapter = yield* ClaudeTerminalAdapterV2.makeClaudeTerminalAdapterV2({
        instanceId,
        settings: decodeClaudeSettings({
          launchMode: "terminal",
          binaryPath,
          homePath: configDir,
        }),
        environment: { PATH: (yield* HostProcess.Environment)["PATH"] ?? "" },
        attachmentsDir: path.join(root, "attachments"),
        idAllocator: yield* IdAllocator.IdAllocatorV2,
      }).pipe(Effect.provide(runtimeLayer));
      const threadId = ThreadId.make("thread-claude-terminal-live");
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-claude-terminal-live"),
        modelSelection,
        runtimePolicy,
      });
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      const now = yield* DateTime.now;
      const events = yield* runtime.events.pipe(
        Stream.takeUntil((event) => event.type === "turn.terminal"),
        Stream.runCollect,
        Effect.forkScoped,
      );
      yield* runtime.startTurn({
        appThread: {
          createdBy: "user",
          creationSource: "web",
          id: threadId,
          projectId: ProjectId.make("project-claude-terminal-live"),
          title: "live",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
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
        },
        threadId,
        runId: RunId.make("run-claude-terminal-live"),
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: RunAttemptId.make("attempt-claude-terminal-live"),
        rootNodeId: NodeId.make("node-claude-terminal-live"),
        providerThread,
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("message-claude-terminal-live"),
          text: "hello from the live test",
          attachments: [],
        },
        modelSelection,
        runtimePolicy,
      });

      const collected = Array.from(yield* Fiber.join(events));
      const terminal = collected.at(-1);
      assert.equal(terminal?.type === "turn.terminal" ? terminal.status : null, "completed");
      assert.isTrue(
        collected.some(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "assistant_message" &&
            event.turnItem.text === "live fake reply",
        ),
      );
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer,
          NodeServices.layer,
          NodeCrypto.layer,
          ProcessRunner.layer.pipe(Layer.provide(NodeServices.layer)),
        ),
      ),
    ),
);
