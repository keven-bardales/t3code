// Claude Code delivers SessionStart only to command hooks. bin.ts dispatches this subcommand before
// the CLI loads, so a hook costs one small process that forwards its stdin to the server's endpoint.
export const CLAUDE_HOOK_BRIDGE_COMMAND = "__claude-hook-bridge";
export const CLAUDE_HOOK_TOKEN_ENV = "T3_CLAUDE_HOOK_TOKEN";

const BRIDGE_TIMEOUT_MS = 5000;

/**
 * Argv that runs the bridge with this server's own executable. A single executable hosts the
 * subcommand itself; Node and Electron builds run it through the bin entry script.
 */
export const claudeHookBridgeCommand = (input: {
  readonly executablePath: string;
  readonly isExecutable: boolean;
  readonly entryPath: string;
}): ReadonlyArray<string> => [
  input.executablePath,
  ...(input.isExecutable ? [] : [input.entryPath]),
  CLAUDE_HOOK_BRIDGE_COMMAND,
];

const readAll = (input: NodeJS.ReadableStream): Promise<string> =>
  new Promise((resolve) => {
    let body = "";
    input.setEncoding("utf8");
    input.on("data", (chunk: string) => {
      body += chunk;
    });
    input.on("error", () => resolve(body));
    input.on("end", () => resolve(body));
  });

/**
 * Never blocks the CLI: any failure, including a missing token, ends with no output. With an event
 * name after the endpoint it posts only that name and never reads stdin, which PowerShell does not
 * forward to the programs it runs.
 */
export async function runClaudeHookBridge(
  args: ReadonlyArray<string>,
  environment: NodeJS.ProcessEnv = process.env,
  input: NodeJS.ReadableStream = process.stdin,
): Promise<void> {
  const [endpoint, event] = args;
  const token = environment[CLAUDE_HOOK_TOKEN_ENV];
  const body =
    event === undefined ? await readAll(input) : JSON.stringify({ hook_event_name: event });
  if (!endpoint || !token) return;
  try {
    // @effect-diagnostics-next-line globalFetch:off -- runs before any Effect runtime exists.
    await fetch(endpoint, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
      body,
      signal: AbortSignal.timeout(BRIDGE_TIMEOUT_MS),
    });
  } catch {
    // The CLI must not see a failing hook; the session still starts.
  }
}
