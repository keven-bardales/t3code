import { chunkTerminalWrite } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import * as TerminalManager from "../../terminal/Manager.ts";
import * as ClaudeTerminalHooks from "./ClaudeTerminalHooks.ts";
import { tailClaudeTranscript, type ClaudeTranscriptTail } from "./ClaudeTerminalTranscript.ts";

export const CLAUDE_PROVIDER_TERMINAL_ID = "provider-claude";

export interface ClaudeTerminalLaunchInput {
  readonly threadId: string;
  readonly cwd: string;
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly env: Record<string, string>;
}

export interface ClaudeTerminalProcess {
  readonly pid: number;
  /** Bytes typed into the TUI, as a user at the keyboard would. */
  readonly write: (data: string) => Effect.Effect<void>;
  readonly close: Effect.Effect<void>;
  readonly exit: Effect.Effect<{ readonly exitCode: number }>;
}

export interface ClaudeTerminalTranscriptInput {
  readonly sessionId: string;
  readonly configDir: string;
  readonly startAt: "beginning" | "end";
}

export interface ClaudeTerminalHookSession extends ClaudeTerminalHooks.ClaudeHookSession {
  /** Present when SessionStart can reach the endpoint through the command-hook bridge. */
  readonly sessionStartBridge?: {
    readonly nodePath: string;
    readonly bridgeScriptPath: string;
  };
}

export class ClaudeTerminalLaunchError extends Schema.TaggedError<ClaudeTerminalLaunchError>()(
  "ClaudeTerminalLaunchError",
  { detail: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.detail;
  }
}

export interface ClaudeTerminalRuntimeShape {
  readonly launch: (
    input: ClaudeTerminalLaunchInput,
  ) => Effect.Effect<ClaudeTerminalProcess, ClaudeTerminalLaunchError, Scope.Scope>;
  readonly hooks: (
    sessionKey: string,
  ) => Effect.Effect<ClaudeTerminalHookSession, never, Scope.Scope>;
  readonly transcript: (
    input: ClaudeTerminalTranscriptInput,
  ) => Effect.Effect<ClaudeTranscriptTail, never, Scope.Scope>;
  /** Whether the CLI will skip its "trust this folder" dialog for `cwd`. */
  readonly isWorkspaceTrusted: (input: {
    readonly cwd: string;
    readonly claudeJsonPath: string;
  }) => Effect.Effect<boolean>;
}

const unavailable = (): ClaudeTerminalRuntimeShape => {
  const missing = new ClaudeTerminalLaunchError({
    detail: "Claude terminal mode is not available in this server.",
  });
  return {
    launch: () => Effect.fail(missing),
    hooks: () => Effect.die(missing),
    transcript: () => Effect.die(missing),
    isWorkspaceTrusted: () => Effect.succeed(true),
  };
};

/** The PTY, hook and transcript seam of terminal launch mode; tests replace it with fixtures. */
export class ClaudeTerminalRuntime extends Context.Reference<ClaudeTerminalRuntimeShape>(
  "t3/orchestration-v2/Adapters/ClaudeTerminalRuntime",
  { defaultValue: unavailable },
) {}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const parseJson = (raw: string): unknown => {
  try {
    return JSON.parse(raw);
  } catch {
    return undefined;
  }
};

const trustAccepted = (claudeJson: string, cwd: string) => {
  const parsed = parseJson(claudeJson);
  const projects = isRecord(parsed) ? parsed["projects"] : undefined;
  if (!isRecord(projects)) return false;
  // The CLI keys projects by cwd with forward slashes, also on Windows.
  return [cwd, cwd.replaceAll("\\", "/")].some((key) => {
    const project = projects[key];
    return isRecord(project) && project["hasTrustDialogAccepted"] === true;
  });
};

export const layer = Layer.effect(
  ClaudeTerminalRuntime,
  Effect.gen(function* () {
    const terminals = yield* TerminalManager.TerminalManager;
    const hooks = yield* ClaudeTerminalHooks.ClaudeTerminalHooks;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;

    const launch = Effect.fn("ClaudeTerminalRuntime.launch")(function* (
      input: ClaudeTerminalLaunchInput,
    ) {
      const exited = yield* Deferred.make<{ readonly exitCode: number }>();
      const stop = yield* terminals.subscribe((event) =>
        event.threadId === input.threadId &&
        event.terminalId === CLAUDE_PROVIDER_TERMINAL_ID &&
        (event.type === "exited" || event.type === "closed")
          ? Deferred.succeed(exited, {
              exitCode: event.type === "exited" ? (event.exitCode ?? 1) : 0,
            }).pipe(Effect.asVoid)
          : Effect.void,
      );
      yield* Effect.addFinalizer(() => Effect.sync(stop));
      const opened = yield* terminals
        .openProgram({
          threadId: input.threadId,
          terminalId: CLAUDE_PROVIDER_TERMINAL_ID,
          cwd: input.cwd,
          env: input.env,
          command: input.command,
          args: input.args,
          label: "Claude",
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new ClaudeTerminalLaunchError({ detail: "Could not start the claude CLI.", cause }),
          ),
        );
      const write = (data: string) =>
        Effect.forEach(
          chunkTerminalWrite(data),
          (chunk) =>
            terminals.write({
              threadId: input.threadId,
              terminalId: CLAUDE_PROVIDER_TERMINAL_ID,
              data: chunk,
            }),
          { discard: true },
        ).pipe(Effect.ignore({ log: true }));
      return {
        pid: opened.pid ?? 0,
        write,
        close: terminals.closeProgram(input.threadId, CLAUDE_PROVIDER_TERMINAL_ID),
        exit: Deferred.await(exited),
      } satisfies ClaudeTerminalProcess;
    });

    const issueHooks = Effect.fn("ClaudeTerminalRuntime.hooks")(function* (sessionKey: string) {
      const session = yield* hooks.issue(sessionKey);
      return {
        ...session,
        sessionStartBridge: {
          nodePath: process.execPath,
          bridgeScriptPath: hooks.bridgeScriptPath,
        },
      } satisfies ClaudeTerminalHookSession;
    });

    const transcript = (input: ClaudeTerminalTranscriptInput) =>
      tailClaudeTranscript(input).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
      );

    const isWorkspaceTrusted = Effect.fn("ClaudeTerminalRuntime.isWorkspaceTrusted")(
      function* (input: { readonly cwd: string; readonly claudeJsonPath: string }) {
        const raw = yield* fileSystem
          .readFileString(input.claudeJsonPath)
          .pipe(Effect.orElseSucceed(() => ""));
        return trustAccepted(raw, input.cwd);
      },
    );

    return {
      launch,
      hooks: issueHooks,
      transcript,
      isWorkspaceTrusted,
    } satisfies ClaudeTerminalRuntimeShape;
  }),
);
