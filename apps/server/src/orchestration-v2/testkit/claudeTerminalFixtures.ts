// Inbound frames: {type:"hook",transport,event,reply?} (reply = what the recording server sent),
// {type:"transcript",line} or {type:"pty.user_input",data}. Recorded paths use <WORKSPACE>,
// <CLAUDE_CONFIG_DIR>, <PROJECT_KEY> and <HOOK_URL>; bulky api-request and listing lines keep
// only their type. Recorded with claude 2.1.332 against a fake Anthropic API.
import * as NodeServices from "@effect/platform-node/NodeServices";
import type { ProviderReplayTranscript } from "@t3tools/contracts";
import { readProviderReplayTranscript } from "@t3tools/provider-testing/replayTranscript";
import * as Effect from "effect/Effect";

export type ClaudeTerminalFixtureName =
  | "claude_terminal_basic"
  | "claude_terminal_tool"
  | "claude_terminal_approval"
  | "claude_terminal_approval_deny"
  | "claude_terminal_interrupt"
  | "claude_terminal_terminal_prompt"
  | "claude_terminal_local_command";

export const readClaudeTerminalFixture = Effect.fn("readClaudeTerminalFixture")(function* (
  name: ClaudeTerminalFixtureName,
) {
  return yield* readProviderReplayTranscript(
    new URL(`./fixtures/${name}/claude_transcript.ndjson`, import.meta.url),
  );
}, Effect.provide(NodeServices.layer));

export type ClaudeTerminalInboundFrame =
  | {
      readonly type: "hook";
      readonly transport: "http" | "command";
      readonly event: Record<string, unknown> & { readonly hook_event_name: string };
      readonly reply?: unknown;
    }
  | { readonly type: "transcript"; readonly line: Record<string, unknown> }
  | { readonly type: "pty.user_input"; readonly data: string };

/** The recorded hook payloads of one event, in order, for hook and transcript unit tests. */
export const fixtureHookEvents = (transcript: ProviderReplayTranscript, name: string) =>
  transcript.entries.flatMap((entry) => {
    if (entry.type !== "emit_inbound") return [];
    const frame = entry.frame as ClaudeTerminalInboundFrame;
    return frame.type === "hook" && frame.event.hook_event_name === name ? [frame] : [];
  });

/** The fixture's session JSONL, one recorded line per element. */
export const fixtureTranscriptLines = (transcript: ProviderReplayTranscript) =>
  transcript.entries.flatMap((entry) => {
    if (entry.type !== "emit_inbound") return [];
    const frame = entry.frame as ClaudeTerminalInboundFrame;
    return frame.type === "transcript" ? [JSON.stringify(frame.line)] : [];
  });
