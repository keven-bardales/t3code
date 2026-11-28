# Claude

T3 Code drives your Claude Code installation, login, skills, and plugins. See [provider setup](./install.md#providers) for initial installation.

## Multiple accounts and presets

Isolate separate Claude accounts or router presets with distinct `CLAUDE_CONFIG_DIR` directories:

```bash
mkdir -p ~/.claude_personal
CLAUDE_CONFIG_DIR=~/.claude_personal claude auth login
```

Add a second Claude instance in **Settings → Providers** (or **Add Claude account** on mobile) pointing **CLAUDE_CONFIG_DIR path** to `~/.claude_personal` (leave empty for the default directory). Always use `CLAUDE_CONFIG_DIR` rather than `HOME` so system keychain paths stay intact.

- Existing threads can only switch between Claude instances sharing the same config directory.
- Put API keys and endpoint overrides in **Environment variables** (not **Launch arguments**).
- Paths in `--settings` and `--append-system-prompt-file` expand `~` to the server's home directory; other relative paths resolve from the thread's workspace.

## Terminal launch mode

Terminal mode runs the same interactive `claude` CLI you use in a terminal instead of the Agent SDK. Your CLAUDE.md, settings, skills, and plugins load exactly as they do there, and token use matches a terminal session.

To turn it on, add a Claude instance in **Settings → Providers** and set **Launch mode** to **Interactive terminal**. Threads on that instance get a **Chat | Terminal** switch in the header. Both views drive the same `claude` process, so you can type in either one.

- **Chat updates per message block.** Each reply, thought, or tool call appears once Claude finishes it, so chat never streams word by word. The **Terminal** view shows output live, as it is written.
- **Model and effort** come from the model picker, as in SDK mode. Changing either between turns restarts `claude` on the same conversation; the change takes effect on your next message.
- **Folder trust and CLAUDE.md imports.** The first time Claude runs in a folder, it asks in the terminal whether to trust it; a worktree of a project you already trust does not ask. If the project's CLAUDE.md imports files from outside the project, it also asks once whether to allow them. While a question is open, the thread says Claude is waiting for you in the terminal, and your message is sent once you answer. Switch to **Terminal** and answer.
- **Slash commands** sent from chat run in the CLI. Commands that print a result, such as `/context`, show it in chat. Commands that open a panel, such as `/status` or `/cost`, end the turn with a note to look in the **Terminal** view.
- **Approvals** appear in chat as usual; you can also answer them in the terminal. **Always allow this session** passes Claude Code's own suggested rule, so it stops asking for the same thing until `claude` restarts.
- **Notifications.** When Claude waits for something only the terminal can show, such as a question from an MCP server, the turn shows "Claude is waiting for input in the terminal." Other Claude Code notifications appear in the turn as they arrive.
- **Prompts typed in the terminal** show up in chat as a new run. Sending from chat clears any unsent text in the terminal's input first.
- **Usage limits.** A turn that stops on a rate limit fails as a usage limit, and the provider's usage readout refreshes.
- **Not available in this mode:** rollback, forks, steering a running turn, and subagent rows.
- **Mobile** shows the chat and has no switch. To see the CLI, open the thread's **Terminal** menu in the header and pick **Agent terminal**, listed first while Claude runs.

## Compact long conversations

- **Auto-compact threshold**: Set **Auto-compact after** (`100000`–`1000000` tokens) in the Claude instance settings to trigger summarization earlier without changing the model's context window.
- **Manual compaction**: Send `/compact` in chat.
- **Idle compaction (>200k tokens)**: Configure **Settings → Providers → Advanced → Compact idle threads** (overridable per instance):
  - **When you return** (default): Shows a **Compact** chip next to Send once Claude's prompt cache expires (~1 hour on subscriptions, 5 min on API/Bedrock/Vertex). Click it to switch to **Keep** if you want full history.
  - **Before the cache expires (beta)**: Automatically sends `/compact` shortly before the cache expires while history is still cached (falls back to **When you return** if missed).
  - **Never**: Disables idle compaction prompts.

## Steering, usage limits, and tasks

- **Steering**: Steered messages wait until Claude finishes its active tool calls, then enter the same turn (or queue for the next turn if Claude exits or drops them).
- **Usage limits**: Mid-turn limit hits display the window and reset time; Claude holds the turn until reset, or you can stop and resume later.
- **Task lists**: Add `CLAUDE_CODE_ENABLE_TODO_TOOLS=1` in the instance's **Environment → Variables** to show Claude's task list progress in web and desktop threads.
- **Auto mode**: Uses Claude Code's native auto mode (disabled if `disableAutoMode` is set in Claude's managed, user, or project settings). See [Permission modes](./permission-modes.md).

## Skills and MCP sign-in

- **Skills**: Loaded from `<CLAUDE_CONFIG_DIR>/skills`, the project's `.claude/skills` (config dir wins on name collisions), and enabled Claude plugins (e.g. `plugin:review`). Invoke via `$`. Send `disable-model-invocation` skills one per message.
- **MCP OAuth**: When a Claude MCP server needs sign-in, click **Sign in** on the thread notice, approve in your browser, and paste the final redirect URL into T3 Code (**Finish sign-in**). Connectors added on `claude.ai` authenticate there instead.

## Claude in Chrome

To use the [Claude in Chrome extension](https://code.claude.com/docs/en/chrome) in T3 Code threads, add `--chrome` to **Launch arguments** in the Claude instance settings (applies to new sessions). Requires a direct Anthropic `/login` plan—not supported with API keys, `setup-token`, Bedrock/Vertex, or WSL.

## OpenRouter and local routers

Create a separate Claude instance with its own config directory (e.g. `~/.claude_openrouter`, after running `/logout` if it had a cached Anthropic login) and set **Environment variables**:

| Variable               | Value                                    |
| ---------------------- | ---------------------------------------- |
| `ANTHROPIC_BASE_URL`   | `https://openrouter.ai/api`              |
| `ANTHROPIC_AUTH_TOKEN` | Your OpenRouter API key (mark Sensitive) |
| `ANTHROPIC_API_KEY`    | Explicitly empty                         |

Add unlisted OpenRouter models via **Add custom model** in the instance settings. See the [OpenRouter Claude Code guide](https://openrouter.ai/docs/cookbook/coding-agents/claude-code-integration) or [Claude Code Router](https://github.com/musistudio/claude-code-router) for local router setup.
