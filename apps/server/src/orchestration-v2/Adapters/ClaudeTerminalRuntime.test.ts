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
  return ClaudeTerminalRuntime.readClaudeStartupDialog({ cwd, claudeJsonPath, homeDirectory });
});

const TRUSTED = { hasTrustDialogAccepted: true };

describe("readClaudeStartupDialog", () => {
  it.effect("asks for trust in a folder the CLI has not trusted", () =>
    Effect.gen(function* () {
      assert.equal(yield* yield* setup({ project: undefined }), "trust");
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
