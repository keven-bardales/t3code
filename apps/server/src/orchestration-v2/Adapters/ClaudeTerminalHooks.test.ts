// @effect-diagnostics-next-line nodeBuiltinImport:off -- runs the bridge script the way the CLI runs a command hook.
import * as NodeChildProcess from "node:child_process";
import * as NodeURL from "node:url";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServer } from "effect/http";

import { claudeHookBridgeCommand } from "../../cli/claudeHookBridge.ts";
import * as ClaudeTerminalHooks from "./ClaudeTerminalHooks.ts";
import { fixtureHookEvents, readClaudeTerminalFixture } from "../testkit/claudeTerminalFixtures.ts";

const ROUTE = "/api/provider-hooks/claude";
const BIN_ENTRY = NodeURL.fileURLToPath(new URL("../../bin.ts", import.meta.url));
const BRIDGE_LAUNCH = {
  executablePath: process.execPath,
  isExecutable: false,
  entryPath: BIN_ENTRY,
};

const serveHooks = Effect.gen(function* () {
  const services = yield* Layer.build(
    HttpRouter.serve(ClaudeTerminalHooks.routeLayer, { disableListenLog: true }).pipe(
      Layer.provideMerge(ClaudeTerminalHooks.layer),
      Layer.provideMerge(NodeHttpServer.layerTest),
      Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    ),
  );
  const origin = HttpServer.formatAddress(Context.get(services, HttpServer.HttpServer).address);
  const hooks = Context.get(services, ClaudeTerminalHooks.ClaudeTerminalHooks);
  const post = (body: unknown, authorization?: string) =>
    Effect.promise(async () => {
      // @effect-diagnostics-next-line globalFetchInEffect:off -- posts the way the CLI does, outside Effect.
      const response = await fetch(`${origin}${ROUTE}`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...(authorization === undefined ? {} : { authorization }),
        },
        body: JSON.stringify(body),
      });
      return { status: response.status, text: await response.text() };
    });
  return { hooks, post };
});

const firstEvent = (events: Stream.Stream<ClaudeTerminalHooks.ClaudeHookEvent>) =>
  events.pipe(Stream.take(1), Stream.runCollect, Effect.forkScoped);

describe("ClaudeTerminalHooks", () => {
  it.live("rejects a missing or unknown bearer and queues a valid hook", () =>
    Effect.gen(function* () {
      const tool = yield* readClaudeTerminalFixture("claude_terminal_tool");
      const [preToolUse] = fixtureHookEvents(tool, "PreToolUse");
      const { hooks, post } = yield* serveHooks;
      const session = yield* hooks.issue("thread-1:provider-session-1");
      const next = yield* firstEvent(session.events);

      assert.equal((yield* post(preToolUse!.event)).status, 404);
      assert.equal((yield* post(preToolUse!.event, "Bearer not-a-token")).status, 404);
      assert.equal((yield* post(preToolUse!.event, `Bearer ${session.token}`)).status, 200);

      const [event] = yield* Fiber.join(next);
      assert.equal(event?.name, "PreToolUse");
      assert.deepEqual(event?.payload, preToolUse!.event);
      assert.isUndefined(event?.requestId);
    }),
  );

  it.live("answers an unknown hook event with an empty 200 and queues nothing", () =>
    Effect.gen(function* () {
      const basic = yield* readClaudeTerminalFixture("claude_terminal_basic");
      const [stop] = fixtureHookEvents(basic, "Stop");
      const { hooks, post } = yield* serveHooks;
      const session = yield* hooks.issue("thread-1:provider-session-1");
      const next = yield* firstEvent(session.events);
      const auth = `Bearer ${session.token}`;

      const unknown = yield* post({ ...stop!.event, hook_event_name: "SubagentStop" }, auth);
      assert.deepEqual(unknown, { status: 200, text: "" });
      assert.equal((yield* post(stop!.event, auth)).status, 200);

      const [event] = yield* Fiber.join(next);
      assert.equal(event?.name, "Stop");
    }),
  );

  it.live("holds a PermissionRequest until respond and returns the CLI decision shape", () =>
    Effect.gen(function* () {
      const deny = yield* readClaudeTerminalFixture("claude_terminal_approval_deny");
      const allow = yield* readClaudeTerminalFixture("claude_terminal_approval");
      const [denied] = fixtureHookEvents(deny, "PermissionRequest");
      const [allowed] = fixtureHookEvents(allow, "PermissionRequest");
      const { hooks, post } = yield* serveHooks;
      const session = yield* hooks.issue("thread-1:provider-session-1");
      const auth = `Bearer ${session.token}`;

      const nextAllow = yield* firstEvent(session.events);
      const allowResponse = yield* post(allowed!.event, auth).pipe(Effect.forkScoped);
      const [allowEvent] = yield* Fiber.join(nextAllow);
      assert.equal(allowEvent?.name, "PermissionRequest");
      assert.isString(allowEvent?.requestId);
      yield* session.respond(allowEvent!.requestId!, { behavior: "allow" });
      const allowReply = yield* Fiber.join(allowResponse);
      assert.equal(allowReply.status, 200);
      assert.deepEqual(JSON.parse(allowReply.text), allowed!.reply);

      const nextDeny = yield* firstEvent(session.events);
      const denyResponse = yield* post(denied!.event, auth).pipe(Effect.forkScoped);
      const [denyEvent] = yield* Fiber.join(nextDeny);
      yield* session.respond(denyEvent!.requestId!, {
        behavior: "deny",
        message: "Denied from T3 spike",
      });
      assert.deepEqual(JSON.parse((yield* Fiber.join(denyResponse)).text), denied!.reply);
    }),
  );

  it.live("stops accepting a session's token once its scope closes", () =>
    Effect.gen(function* () {
      const basic = yield* readClaudeTerminalFixture("claude_terminal_basic");
      const [stop] = fixtureHookEvents(basic, "Stop");
      const { hooks, post } = yield* serveHooks;
      const scope = yield* Scope.make();
      const session = yield* hooks.issue("thread-1:provider-session-1").pipe(Scope.provide(scope));
      const auth = `Bearer ${session.token}`;
      assert.equal((yield* post(stop!.event, auth)).status, 200);

      yield* Scope.close(scope, Exit.void);

      assert.equal((yield* post(stop!.event, auth)).status, 404);
    }),
  );

  it("builds --settings hooks that read the token from the environment", () => {
    const endpoint = "http://127.0.0.1:3773/api/provider-hooks/claude";
    const settings = ClaudeTerminalHooks.buildClaudeHookSettings(endpoint);
    const json = JSON.stringify(settings);

    assert.notInclude(json, "scripted-hook-token");
    assert.notInclude(json, "onFailure");
    for (const name of [
      "UserPromptSubmit",
      "PreToolUse",
      "PostToolUse",
      "PostToolUseFailure",
      "Stop",
      "StopFailure",
      "Notification",
      "PermissionRequest",
    ]) {
      const [group] = settings.hooks[name] ?? [];
      const [hook] = group?.hooks ?? [];
      assert.deepInclude(
        hook,
        {
          type: "http",
          url: endpoint,
          headers: { Authorization: "Bearer $T3_CLAUDE_HOOK_TOKEN" },
          allowedEnvVars: ["T3_CLAUDE_HOOK_TOKEN"],
        },
        name,
      );
    }
    assert.equal(settings.hooks["PermissionRequest"]?.[0]?.hooks[0]?.timeout, 600);
  });

  it.live("runs SessionStart through the command bridge without the token in the settings", () =>
    Effect.gen(function* () {
      const { hooks } = yield* serveHooks;
      const session = yield* hooks.issue("thread-1:provider-session-1");
      const settings = ClaudeTerminalHooks.buildClaudeHookSettings(session.endpoint, {
        command: claudeHookBridgeCommand(BRIDGE_LAUNCH),
      });
      const [hook] = settings.hooks["SessionStart"]?.[0]?.hooks ?? [];

      assert.equal(hook?.["type"], "command");
      assert.equal(
        hook?.["command"],
        `ELECTRON_RUN_AS_NODE=1 "${process.execPath.replaceAll("\\", "/")}" "${BIN_ENTRY.replaceAll("\\", "/")}" "__claude-hook-bridge" "${session.endpoint}"`,
      );
      assert.notInclude(JSON.stringify(settings), session.token);
    }),
  );

  it.live("forwards a command hook's stdin to the endpoint with the token from the env", () =>
    Effect.gen(function* () {
      const basic = yield* readClaudeTerminalFixture("claude_terminal_basic");
      const [start] = fixtureHookEvents(basic, "SessionStart");
      const { hooks } = yield* serveHooks;
      const session = yield* hooks.issue("thread-1:provider-session-1");
      const next = yield* firstEvent(session.events);

      const exitCode = yield* Effect.promise(
        () =>
          new Promise<number | null>((resolve) => {
            const [command, ...args] = claudeHookBridgeCommand(BRIDGE_LAUNCH);
            const child = NodeChildProcess.spawn(command!, [...args, session.endpoint], {
              env: { ...process.env, T3_CLAUDE_HOOK_TOKEN: session.token },
              stdio: ["pipe", "ignore", "ignore"],
            });
            child.on("exit", resolve);
            child.stdin.end(JSON.stringify(start!.event));
          }),
      );

      assert.equal(exitCode, 0);
      const [event] = yield* Fiber.join(next);
      assert.equal(event?.name, "SessionStart");
      assert.deepEqual(event?.payload, start!.event);
    }),
  );
});
