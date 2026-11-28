import { describe, expect, it } from "vite-plus/test";

import { DEFAULT_TERMINAL_ID } from "@t3tools/contracts";

import { getTerminalLabel } from "@t3tools/shared/terminalLabels";

import {
  basename,
  nextOpenTerminalId,
  previousLiveTerminalId,
  resolveProjectScriptTerminalId,
  splitProviderTerminalSession,
  type TerminalMenuSession,
} from "./terminalMenu";

function makeMenuSession(input: {
  readonly terminalId: string;
  readonly status: TerminalMenuSession["status"];
}): TerminalMenuSession {
  return {
    terminalId: input.terminalId,
    cwd: null,
    status: input.status,
    hasRunningSubprocess: false,
    displayLabel: getTerminalLabel(input.terminalId),
    updatedAt: null,
  };
}

describe("nextOpenTerminalId", () => {
  it("allocates separate terminals on repeated visits without readable metadata", () => {
    const first = nextOpenTerminalId({
      listedTerminalIds: [],
      uniqueSuffix: "783c91cc-a413-47c7-8312-c2a5a1f05e40",
    });
    const nextVisit = nextOpenTerminalId({
      listedTerminalIds: [],
      uniqueSuffix: "102315fc-ceef-45c4-b978-c4d4947d3c26",
    });
    expect(first).not.toBe(DEFAULT_TERMINAL_ID);
    expect(nextVisit).not.toBe(first);
  });

  it("avoids the mounted primary tab when the session list is still empty", () => {
    expect(
      nextOpenTerminalId({
        listedTerminalIds: [],
        activeRouteTerminalId: DEFAULT_TERMINAL_ID,
      }),
    ).toBe("term-2");
  });
});

describe("previousLiveTerminalId", () => {
  it("prefers the nearest live session below the exited id", () => {
    expect(
      previousLiveTerminalId({
        sessions: [
          makeMenuSession({ terminalId: DEFAULT_TERMINAL_ID, status: "running" }),
          makeMenuSession({ terminalId: "term-2", status: "running" }),
          makeMenuSession({ terminalId: "term-3", status: "exited" }),
          makeMenuSession({ terminalId: "term-4", status: "running" }),
        ],
        exitedTerminalId: "term-3",
      }),
    ).toBe("term-2");
  });

  it("falls back to the nearest live session above when the exited id was lowest", () => {
    expect(
      previousLiveTerminalId({
        sessions: [
          makeMenuSession({ terminalId: DEFAULT_TERMINAL_ID, status: "exited" }),
          makeMenuSession({ terminalId: "term-2", status: "starting" }),
          makeMenuSession({ terminalId: "term-4", status: "running" }),
        ],
        exitedTerminalId: DEFAULT_TERMINAL_ID,
      }),
    ).toBe("term-2");
  });
});

describe("resolveProjectScriptTerminalId", () => {
  it("never targets an unseen default terminal when metadata is unavailable", () => {
    const terminalId = resolveProjectScriptTerminalId({
      existingTerminalIds: [],
      hasRunningTerminal: false,
      uniqueSuffix: "783c91cc-a413-47c7-8312-c2a5a1f05e40",
    });
    expect(terminalId).not.toBe(DEFAULT_TERMINAL_ID);
  });
});

describe("basename", () => {
  it.each([
    ["C:\\wt\\repo\\", "repo"],
    ["/home/u/repo/", "repo"],
    ["/home/u/team\\repo", "team\\repo"],
    ["/", "/"],
  ])("names %s as %s", (input, expected) => {
    expect(basename(input)).toBe(expected);
  });
});

describe("splitProviderTerminalSession", () => {
  const shell = makeMenuSession({ terminalId: DEFAULT_TERMINAL_ID, status: "running" });
  const agent = makeMenuSession({ terminalId: "provider-claude", status: "running" });

  it("moves the agent terminal out of the session list", () => {
    expect(
      splitProviderTerminalSession({
        sessions: [shell, agent],
        providerTerminalId: "provider-claude",
      }),
    ).toEqual({ providerSession: agent, otherSessions: [shell] });
  });

  it("keeps an entry for the agent terminal before its session is listed", () => {
    expect(
      splitProviderTerminalSession({ sessions: [shell], providerTerminalId: "provider-claude" }),
    ).toEqual({ providerSession: null, otherSessions: [shell] });
  });

  it("leaves the list unchanged when the provider has no terminal", () => {
    expect(
      splitProviderTerminalSession({ sessions: [shell, agent], providerTerminalId: null }),
    ).toEqual({ providerSession: null, otherSessions: [shell, agent] });
  });
});
