import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import * as ClaudeTerminalRuntime from "./ClaudeTerminalRuntime.ts";

const setup = Effect.fn("setup")(function* (input: {
  readonly project: Record<string, unknown> | undefined;
  readonly memory?: Record<string, string>;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-dialog-" });
  const cwd = path.join(root, "work space");
  const homeDirectory = path.join(root, "home");
  yield* fs.makeDirectory(path.join(cwd, ".claude"), { recursive: true });
  for (const [name, text] of Object.entries(input.memory ?? {})) {
    yield* fs.writeFileString(path.join(cwd, name), text);
  }
  const claudeJsonPath = path.join(root, ".claude.json");
  const projects =
    input.project === undefined ? {} : { [cwd.replaceAll("\\", "/")]: input.project };
  yield* fs.writeFileString(claudeJsonPath, JSON.stringify({ projects }));
  return ClaudeTerminalRuntime.readClaudeStartupDialog({
    cwd,
    claudeJsonPath,
    homeDirectory,
    searchRoot: root,
  });
});

const TRUSTED = { hasTrustDialogAccepted: true };

describe("readClaudeStartupDialog", () => {
  it.effect("asks for trust in a folder the CLI has not trusted", () =>
    Effect.gen(function* () {
      assert.equal(yield* yield* setup({ project: undefined }), "trust");
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("trusts a git worktree whose main checkout the CLI trusts", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-worktree-" });
      const repo = path.join(root, "repo");
      const worktree = path.join(root, "worktrees", "feature");
      const gitDir = path.join(repo, ".git", "worktrees", "feature");
      yield* fs.makeDirectory(gitDir, { recursive: true });
      yield* fs.makeDirectory(worktree, { recursive: true });
      yield* fs.writeFileString(path.join(worktree, ".git"), `gitdir: ${gitDir}\n`);
      const claudeJsonPath = path.join(root, ".claude.json");
      const read = (projects: Record<string, unknown>) =>
        fs.writeFileString(claudeJsonPath, JSON.stringify({ projects })).pipe(
          Effect.andThen(
            ClaudeTerminalRuntime.readClaudeStartupDialog({
              cwd: worktree,
              claudeJsonPath,
              homeDirectory: root,
              searchRoot: root,
            }),
          ),
        );

      assert.isUndefined(yield* read({ [repo.replaceAll("\\", "/")]: TRUSTED }));
      assert.equal(yield* read({ [root.replaceAll("\\", "/")]: TRUSTED }), "trust");
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "expects the imports dialog for an ancestor CLAUDE.md import but not for user memory",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const home = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-ancestor-" });
        const cwd = path.join(home, "code", "app");
        yield* fs.makeDirectory(path.join(home, ".claude"), { recursive: true });
        yield* fs.makeDirectory(cwd, { recursive: true });
        yield* fs.writeFileString(path.join(home, ".claude", "CLAUDE.md"), "@~/.claude/rules.md\n");
        const claudeJsonPath = path.join(home, ".claude.json");
        yield* fs.writeFileString(
          claudeJsonPath,
          JSON.stringify({ projects: { [cwd.replaceAll("\\", "/")]: TRUSTED } }),
        );
        const read = ClaudeTerminalRuntime.readClaudeStartupDialog({
          cwd,
          claudeJsonPath,
          homeDirectory: home,
          searchRoot: home,
        });
        assert.equal(yield* read, undefined);

        yield* fs.writeFileString(path.join(home, "code", "CLAUDE.md"), "See @../notes.md\n");
        assert.equal(yield* read, "external_imports");
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("expects the imports dialog for a CLAUDE.md import outside the project", () =>
    Effect.gen(function* () {
      const outside = yield* setup({
        project: TRUSTED,
        memory: { "CLAUDE.md": "Rules\n\nSee @../shared/rules.md and @~/notes.md\n" },
      });
      const inside = yield* setup({
        project: TRUSTED,
        memory: {
          "CLAUDE.md": "See @docs/rules.md, mail a@b.c\n```\n@../in-code.md\n```\n`@../span.md`\n",
          ".claude/CLAUDE.md": "@../README.md",
        },
      });
      const approved = yield* setup({
        project: { ...TRUSTED, hasClaudeMdExternalIncludesApproved: true },
        memory: { "CLAUDE.local.md": "@~/notes.md" },
      });
      const declined = yield* setup({
        project: { ...TRUSTED, hasClaudeMdExternalIncludesWarningShown: true },
        memory: { "CLAUDE.local.md": "@~/notes.md" },
      });

      assert.equal(yield* outside, "external_imports");
      assert.isUndefined(yield* inside);
      assert.isUndefined(yield* approved);
      assert.isUndefined(yield* declined);
    }).pipe(Effect.provide(NodeServices.layer)),
  );
});
