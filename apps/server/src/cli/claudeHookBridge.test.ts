import { describe, expect, it } from "@effect/vitest";

import { claudeHookBridgeCommand } from "./claudeHookBridge.ts";

describe("claudeHookBridgeCommand", () => {
  it("runs the hidden subcommand on a single executable without a script", () => {
    expect(
      claudeHookBridgeCommand({
        executablePath: "C:/Program Files/T3 Code/t3.exe",
        isExecutable: true,
        entryPath: "C:/Program Files/T3 Code/bin.mjs",
      }),
    ).toEqual(["C:/Program Files/T3 Code/t3.exe", "__claude-hook-bridge"]);
  });

  it("runs the subcommand through the bin entry on Node and Electron", () => {
    expect(
      claudeHookBridgeCommand({
        executablePath: "/usr/bin/node",
        isExecutable: false,
        entryPath: "/app/server/src/bin.ts",
      }),
    ).toEqual(["/usr/bin/node", "/app/server/src/bin.ts", "__claude-hook-bridge"]);
  });
});
