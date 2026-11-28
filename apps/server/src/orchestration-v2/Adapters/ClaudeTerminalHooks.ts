import * as ByteSize from "effect/ByteSize";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { HttpIncomingMessage, HttpRouter, HttpServer, HttpServerRequest } from "effect/http";
import { HttpServerResponse } from "effect/http";
import * as NetAddress from "effect/net/NetAddress";

import { CLAUDE_HOOK_TOKEN_ENV } from "../../cli/claudeHookBridge.ts";

const CLAUDE_HOOK_ROUTE = "/api/provider-hooks/claude";
export { CLAUDE_HOOK_TOKEN_ENV };

// PreToolUse and PermissionRequest carry the tool input, which outgrows the 1 MiB API default.
const CLAUDE_HOOK_MAX_BODY_BYTES = 8 * 1024 * 1024;

const HTTP_HOOK_EVENTS = [
  "UserPromptSubmit",
  "PreToolUse",
  "Stop",
  "StopFailure",
  "Notification",
  "PermissionRequest",
] as const;

/** Hooks that only wake the transcript tail; their URL names the event and the body goes unread. */
const WAKE_HOOK_EVENTS: ReadonlySet<string> = new Set(["PostToolUse", "PostToolUseFailure"]);
const WAKE_QUERY_PARAM = "wake";

const KNOWN_HOOK_EVENTS: ReadonlySet<string> = new Set([
  "SessionStart",
  ...HTTP_HOOK_EVENTS,
  ...WAKE_HOOK_EVENTS,
]);

/**
 * One hook the CLI posted. `PermissionRequest` carries a `requestId` to answer with `respond`;
 * `PermissionRequestCancelled` (server-made) reports that the CLI stopped waiting for one.
 */
export interface ClaudeHookEvent {
  readonly name: string;
  readonly payload: Record<string, unknown>;
  readonly requestId?: string;
}

export type ClaudePermissionDecision =
  | {
      readonly behavior: "allow";
      /** Permission update entries, the same shape as the hook's `permission_suggestions`. */
      readonly updatedPermissions?: ReadonlyArray<Record<string, unknown>>;
    }
  | { readonly behavior: "deny"; readonly message?: string; readonly interrupt?: boolean };

export class ClaudeHookEndpointUnavailableError extends Schema.TaggedError<ClaudeHookEndpointUnavailableError>()(
  "ClaudeHookEndpointUnavailableError",
  { address: Schema.String },
) {
  override get message(): string {
    return `Claude terminal mode needs the server on a TCP port; it listens on ${this.address}.`;
  }
}

export interface ClaudeHookSession {
  readonly token: string;
  readonly endpoint: string;
  readonly events: Stream.Stream<ClaudeHookEvent>;
  readonly respond: (requestId: string, decision: ClaudePermissionDecision) => Effect.Effect<void>;
}

interface HookChannel {
  readonly sessionKey: string;
  readonly events: Queue.Queue<ClaudeHookEvent>;
  readonly pending: Map<string, Deferred.Deferred<ClaudePermissionDecision | undefined>>;
}

export class ClaudeTerminalHooks extends Context.Service<
  ClaudeTerminalHooks,
  {
    /** Issues a bearer token for one `claude` process; it stops working when the scope closes. */
    readonly issue: (
      sessionKey: string,
    ) => Effect.Effect<ClaudeHookSession, ClaudeHookEndpointUnavailableError, Scope.Scope>;
    readonly deliver: (
      token: string,
      payload: unknown,
    ) => Effect.Effect<{ readonly authorized: boolean; readonly reply?: unknown }>;
    readonly authorize: (token: string) => Effect.Effect<boolean>;
  }
>()("t3/orchestration-v2/Adapters/ClaudeTerminalHooks") {}

const bytesToHex = (bytes: Uint8Array): string =>
  Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");

const endpointHost = (address: NetAddress.IpAddress): string =>
  NetAddress.isUnspecified(address)
    ? "127.0.0.1"
    : NetAddress.formatUrlHostString(NetAddress.formatIp(address));

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const permissionReply = (decision: ClaudePermissionDecision) => ({
  hookSpecificOutput: {
    hookEventName: "PermissionRequest",
    decision:
      decision.behavior === "allow"
        ? {
            behavior: "allow",
            ...(decision.updatedPermissions === undefined
              ? {}
              : { updatedPermissions: decision.updatedPermissions }),
          }
        : {
            behavior: "deny",
            ...(decision.message === undefined ? {} : { message: decision.message }),
          },
  },
});

const quotePowerShell = (value: string) => `'${value.replaceAll("'", "''")}'`;
const quotePosix = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;

/** How the CLI runs the SessionStart bridge: a POSIX shell, or PowerShell on Windows. */
export interface ClaudeSessionStartBridge {
  readonly command: ReadonlyArray<string>;
  readonly platform: NodeJS.Platform;
}

// The desktop runs this executable as Electron; Claude's own env must not carry the flag. On
// Windows the CLI picks Git Bash or PowerShell by what is installed, so the hook names PowerShell.
const sessionStartHook = (bridge: ClaudeSessionStartBridge, endpoint: string) => {
  const argv = [...bridge.command, endpoint, "SessionStart"];
  return bridge.platform === "win32"
    ? {
        type: "command",
        shell: "powershell",
        command: `$env:ELECTRON_RUN_AS_NODE='1'; & ${argv.map(quotePowerShell).join(" ")}`,
        timeout: 10,
      }
    : {
        type: "command",
        command: `ELECTRON_RUN_AS_NODE=1 ${argv.map(quotePosix).join(" ")}`,
        timeout: 10,
      };
};

/** `--settings` hooks: HTTP for everything the CLI posts, a command bridge for SessionStart. */
export const buildClaudeHookSettings = (
  endpoint: string,
  sessionStart?: ClaudeSessionStartBridge,
) => {
  const hooks: Record<
    string,
    Array<{ readonly hooks: ReadonlyArray<Record<string, unknown>> }>
  > = {};
  for (const name of WAKE_HOOK_EVENTS) {
    hooks[name] = [
      {
        hooks: [
          {
            type: "http",
            url: `${endpoint}?${WAKE_QUERY_PARAM}=${name}`,
            headers: { Authorization: `Bearer $${CLAUDE_HOOK_TOKEN_ENV}` },
            allowedEnvVars: [CLAUDE_HOOK_TOKEN_ENV],
          },
        ],
      },
    ];
  }
  for (const name of HTTP_HOOK_EVENTS) {
    hooks[name] = [
      {
        hooks: [
          {
            type: "http",
            url: endpoint,
            headers: { Authorization: `Bearer $${CLAUDE_HOOK_TOKEN_ENV}` },
            allowedEnvVars: [CLAUDE_HOOK_TOKEN_ENV],
            ...(name === "PermissionRequest" ? { timeout: 600 } : {}),
          },
        ],
      },
    ];
  }
  if (sessionStart !== undefined) {
    hooks["SessionStart"] = [{ hooks: [sessionStartHook(sessionStart, endpoint)] }];
  }
  return { hooks };
};

const make = Effect.gen(function* () {
  const random = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const httpServer = yield* HttpServer.HttpServer;
  const channels = new Map<string, HookChannel>();

  const address = httpServer.address;
  const endpoint = NetAddress.isInetAddress(address)
    ? `http://${endpointHost(address.address)}:${address.port}${CLAUDE_HOOK_ROUTE}`
    : undefined;

  const hashToken = (token: string) =>
    digest
      .digest(Digest.sha256, new TextEncoder().encode(token))
      .pipe(Effect.map(bytesToHex), Effect.orDie);

  const issue = Effect.fn("ClaudeTerminalHooks.issue")(function* (sessionKey: string) {
    if (endpoint === undefined) {
      return yield* new ClaudeHookEndpointUnavailableError({
        address: NetAddress.formatSocketAddress(address),
      });
    }
    const token = yield* random
      .randomBytes(32)
      .pipe(Effect.map((bytes) => Buffer.from(bytes).toString("base64url")));
    const tokenHash = yield* hashToken(token);
    const channel: HookChannel = {
      sessionKey,
      events: yield* Queue.unbounded<ClaudeHookEvent>(),
      pending: new Map(),
    };
    channels.set(tokenHash, channel);
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        channels.delete(tokenHash);
        const pending = [...channel.pending.values()];
        channel.pending.clear();
        yield* Effect.forEach(pending, (answer) => Deferred.succeed(answer, undefined), {
          discard: true,
        });
        yield* Queue.shutdown(channel.events);
      }),
    );
    const respond = (requestId: string, decision: ClaudePermissionDecision) =>
      Effect.suspend(() => {
        const answer = channel.pending.get(requestId);
        channel.pending.delete(requestId);
        return answer === undefined ? Effect.void : Deferred.succeed(answer, decision);
      }).pipe(Effect.asVoid);
    return {
      token,
      endpoint,
      events: Stream.fromQueue(channel.events),
      respond,
    } satisfies ClaudeHookSession;
  });

  const authorize = Effect.fn("ClaudeTerminalHooks.authorize")(function* (token: string) {
    return channels.has(yield* hashToken(token));
  });

  const awaitPermission = Effect.fnUntraced(function* (
    channel: HookChannel,
    payload: Record<string, unknown>,
  ) {
    const requestId = yield* random.uuidV4();
    const answer = yield* Deferred.make<ClaudePermissionDecision | undefined>();
    channel.pending.set(requestId, answer);
    yield* Queue.offer(channel.events, { name: "PermissionRequest", payload, requestId });
    return yield* Deferred.await(answer).pipe(
      // The CLI gave up on the hook (the user answered in the TUI, or it timed out).
      Effect.onInterrupt(() =>
        Effect.suspend(() =>
          channel.pending.delete(requestId)
            ? Queue.offer(channel.events, {
                name: "PermissionRequestCancelled",
                payload,
                requestId,
              }).pipe(Effect.asVoid)
            : Effect.void,
        ),
      ),
    );
  });

  const deliver = Effect.fn("ClaudeTerminalHooks.deliver")(function* (
    token: string,
    payload: unknown,
  ) {
    const channel = channels.get(yield* hashToken(token));
    if (channel === undefined) return { authorized: false };
    const name = isRecord(payload) ? payload["hook_event_name"] : undefined;
    if (!isRecord(payload) || typeof name !== "string" || !KNOWN_HOOK_EVENTS.has(name)) {
      return { authorized: true };
    }
    yield* Effect.annotateCurrentSpan({ "claude.hook_event": name });
    if (name !== "PermissionRequest") {
      yield* Queue.offer(channel.events, { name, payload });
      return { authorized: true };
    }
    const decision = yield* awaitPermission(channel, payload);
    return decision === undefined
      ? { authorized: true }
      : { authorized: true, reply: permissionReply(decision) };
  });

  return ClaudeTerminalHooks.of({ issue, deliver, authorize });
});

export const layer = Layer.effect(ClaudeTerminalHooks, make);

const bearerToken = (authorization: string | undefined): string | undefined => {
  const match = /^Bearer\s+(\S+)$/i.exec(authorization?.trim() ?? "");
  return match?.[1];
};

const handler = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const hooks = yield* ClaudeTerminalHooks;
  const token = bearerToken(request.headers.authorization);
  if (token === undefined || !(yield* hooks.authorize(token))) {
    return HttpServerResponse.empty({ status: 404 });
  }
  const wake = new URL(request.url, "http://hook").searchParams.get(WAKE_QUERY_PARAM);
  if (wake !== null && WAKE_HOOK_EVENTS.has(wake)) {
    // PostToolUse carries the whole tool response; the tail only needs to know it happened.
    yield* hooks.deliver(token, { hook_event_name: wake });
    return HttpServerResponse.empty({ status: 200 });
  }
  const payload = yield* request.json.pipe(
    Effect.provideService(
      HttpIncomingMessage.MaxBodySize,
      ByteSize.bytes(CLAUDE_HOOK_MAX_BODY_BYTES),
    ),
    Effect.option,
  );
  if (payload._tag === "None") return HttpServerResponse.empty({ status: 400 });
  const result = yield* hooks.deliver(token, payload.value);
  if (!result.authorized) return HttpServerResponse.empty({ status: 404 });
  return result.reply === undefined
    ? HttpServerResponse.empty({ status: 200 })
    : HttpServerResponse.jsonUnsafe(result.reply);
});

export const routeLayer = HttpRouter.add("POST", CLAUDE_HOOK_ROUTE, handler);
