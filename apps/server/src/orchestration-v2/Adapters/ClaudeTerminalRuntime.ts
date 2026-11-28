import { chunkTerminalWrite } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as HostProcess from "@t3tools/shared/HostProcess";

import { claudeHookBridgeCommand } from "../../cli/claudeHookBridge.ts";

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
  readonly sessionStartBridge?: ClaudeTerminalHooks.ClaudeSessionStartBridge;
}

/** A dialog the CLI shows before its first prompt, which only the Terminal view can answer. */
export type ClaudeTerminalStartupDialog = "trust" | "external_imports";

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
  ) => Effect.Effect<ClaudeTerminalHookSession, ClaudeTerminalLaunchError, Scope.Scope>;
  readonly transcript: (
    input: ClaudeTerminalTranscriptInput,
  ) => Effect.Effect<ClaudeTranscriptTail, never, Scope.Scope>;
  /** Writes `--settings` JSON to a file that lives as long as the scope; returns its path. */
  readonly writeSettings: (
    contents: string,
  ) => Effect.Effect<string, ClaudeTerminalLaunchError, Scope.Scope>;
  /** The dialog the CLI will open in `cwd` before it takes a prompt, if any. */
  readonly startupDialog: (input: {
    readonly cwd: string;
    readonly claudeJsonPath: string;
  }) => Effect.Effect<ClaudeTerminalStartupDialog | undefined>;
}

const unavailable = (): ClaudeTerminalRuntimeShape => {
  const missing = new ClaudeTerminalLaunchError({
    detail: "Claude terminal mode is not available in this server.",
  });
  return {
    launch: () => Effect.fail(missing),
    hooks: () => Effect.fail(missing),
    transcript: () => Effect.die(missing),
    writeSettings: () => Effect.fail(missing),
    startupDialog: () => Effect.undefined,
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

const projectEntry = (claudeJson: string, cwd: string) => {
  const parsed = parseJson(claudeJson);
  const projects = isRecord(parsed) ? parsed["projects"] : undefined;
  if (!isRecord(projects)) return undefined;
  // The CLI keys projects by cwd with forward slashes, also on Windows.
  for (const key of [cwd, cwd.replaceAll("\\", "/")]) {
    const project = projects[key];
    if (isRecord(project)) return project;
  }
  return undefined;
};

const PROJECT_MEMORY_FILES = ["CLAUDE.md", "CLAUDE.local.md", ".claude/CLAUDE.md"];
// `@path` imports outside code spans; the CLI ignores them inside code.
const IMPORT_PATTERN = /(?:^|\s)@([^\s`]+)/g;
const CODE_PATTERN = /```[\s\S]*?```|`[^`\n]*`/g;

/** Import targets of a memory file, unresolved, in the order they appear. */
export const claudeMemoryImports = (text: string): ReadonlyArray<string> =>
  Array.from(text.replace(CODE_PATTERN, " ").matchAll(IMPORT_PATTERN), (match) => match[1] ?? "");

/**
 * The dialog the CLI opens in `cwd` before its first prompt: folder trust, then (once per project)
 * approval of CLAUDE.md imports from outside the project.
 */
export const readClaudeStartupDialog = Effect.fn("ClaudeTerminalRuntime.readStartupDialog")(
  function* (input: {
    readonly cwd: string;
    readonly claudeJsonPath: string;
    readonly homeDirectory: string;
    /** Highest directory searched for memory files; defaults to the filesystem root. */
    readonly searchRoot?: string;
  }) {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const read = (file: string) =>
      fileSystem.readFileString(file).pipe(Effect.orElseSucceed(() => ""));
    const claudeJson = yield* read(input.claudeJsonPath);
    // The CLI trusts a git worktree whose main checkout it trusts, but not other subfolders.
    const gitLink = /^gitdir:\s*(.+?)\s*$/m.exec(yield* read(path.join(input.cwd, ".git")));
    const worktreeGitDir =
      gitLink?.[1] === undefined ? undefined : path.resolve(input.cwd, gitLink[1]);
    const mainCheckout =
      worktreeGitDir !== undefined &&
      path.basename(path.dirname(worktreeGitDir)) === "worktrees" &&
      path.basename(path.dirname(path.dirname(worktreeGitDir))) === ".git"
        ? path.dirname(path.dirname(path.dirname(worktreeGitDir)))
        : undefined;
    const project = [input.cwd, ...(mainCheckout === undefined ? [] : [mainCheckout])]
      .map((cwd) => projectEntry(claudeJson, cwd))
      .find((entry) => entry?.["hasTrustDialogAccepted"] === true);
    if (project === undefined) return "trust" as const;
    if (
      project["hasClaudeMdExternalIncludesApproved"] === true ||
      project["hasClaudeMdExternalIncludesWarningShown"] === true
    ) {
      return undefined;
    }
    // The CLI loads memory files from the cwd and every ancestor; user memory is not a project file.
    const userMemory = new Set(
      [
        path.join(input.homeDirectory, ".claude", "CLAUDE.md"),
        // With CLAUDE_CONFIG_DIR set, .claude.json lives in the config dir next to user memory.
        ...(path.resolve(path.dirname(input.claudeJsonPath)) === path.resolve(input.homeDirectory)
          ? []
          : [path.join(path.dirname(input.claudeJsonPath), "CLAUDE.md")]),
      ].map((file) => path.resolve(file)),
    );
    const directories: Array<string> = [];
    for (let dir = path.resolve(input.cwd); ; dir = path.dirname(dir)) {
      directories.push(dir);
      if (path.dirname(dir) === dir || dir === input.searchRoot) break;
    }
    const memoryFiles = directories
      .flatMap((dir) => PROJECT_MEMORY_FILES.map((name) => path.join(dir, name)))
      .filter((file) => !userMemory.has(path.resolve(file)));
    for (const file of memoryFiles) {
      for (const target of claudeMemoryImports(yield* read(file))) {
        const resolved = target.startsWith("~")
          ? path.join(input.homeDirectory, target.slice(1))
          : path.resolve(path.dirname(file), target);
        const relative = path.relative(input.cwd, resolved);
        if (relative.startsWith("..") || path.isAbsolute(relative)) {
          return "external_imports" as const;
        }
      }
    }
    return undefined;
  },
);

export const layer = Layer.effect(
  ClaudeTerminalRuntime,
  Effect.gen(function* () {
    const terminals = yield* TerminalManager.TerminalManager;
    const hooks = yield* ClaudeTerminalHooks.ClaudeTerminalHooks;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    // In a bundle import.meta.url is bin.mjs; development runs this source module.
    const bridgeEntry = yield* path
      .fromFileUrl(
        new URL(import.meta.url.endsWith(".ts") ? "../../bin.ts" : "./bin.mjs", import.meta.url),
      )
      .pipe(Effect.orDie);
    const bridge: ClaudeTerminalHooks.ClaudeSessionStartBridge = {
      command: claudeHookBridgeCommand({
        executablePath: yield* HostProcess.ExecutablePath,
        isExecutable: yield* HostProcess.IsExecutable,
        entryPath: bridgeEntry,
      }),
      platform: yield* HostProcess.Platform,
    };
    const homeDirectory = yield* HostProcess.HomeDirectory;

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
      const session = yield* hooks
        .issue(sessionKey)
        .pipe(
          Effect.mapError(
            (cause) => new ClaudeTerminalLaunchError({ detail: cause.message, cause }),
          ),
        );
      return { ...session, sessionStartBridge: bridge } satisfies ClaudeTerminalHookSession;
    });

    const transcript = (input: ClaudeTerminalTranscriptInput) =>
      tailClaudeTranscript(input).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
      );

    const writeSettings = Effect.fn("ClaudeTerminalRuntime.writeSettings")(
      function* (contents: string) {
        const directory = yield* fileSystem.makeTempDirectoryScoped({
          prefix: "t3-claude-settings-",
        });
        const file = path.join(directory, "settings.json");
        yield* fileSystem.writeFileString(file, contents);
        return file;
      },
      Effect.mapError(
        (cause) =>
          new ClaudeTerminalLaunchError({
            detail: "Could not write the claude settings file.",
            cause,
          }),
      ),
    );

    const startupDialog = (input: { readonly cwd: string; readonly claudeJsonPath: string }) =>
      readClaudeStartupDialog({ ...input, homeDirectory }).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
      );

    return {
      launch,
      hooks: issueHooks,
      transcript,
      writeSettings,
      startupDialog,
    } satisfies ClaudeTerminalRuntimeShape;
  }),
);
