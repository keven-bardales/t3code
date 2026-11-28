import type { ScopedThreadRef } from "@t3tools/contracts";
import { useGT } from "gt-react";

import { selectThreadTerminalUiState, useTerminalUiStateStore } from "../../terminalUiStateStore";
import { Toggle, ToggleGroup } from "../ui/toggle-group";

export function ProviderTerminalViewToggle({ threadRef }: { threadRef: ScopedThreadRef }) {
  const gt = useGT();
  const mainView = useTerminalUiStateStore(
    (state) => selectThreadTerminalUiState(state.terminalUiStateByThreadKey, threadRef).mainView,
  );
  const setMainView = useTerminalUiStateStore((state) => state.setMainView);
  return (
    <ToggleGroup
      aria-label={gt("Thread view")}
      className="shrink-0"
      variant="segmented"
      value={[mainView === "terminal" ? "terminal" : "chat"]}
      onValueChange={(value) => {
        const next = value[0];
        if (next === "chat" || next === "terminal") setMainView(threadRef, next);
      }}
    >
      <Toggle value="chat">
        {gt("Chat", { $context: "view that shows the thread as messages" })}
      </Toggle>
      <Toggle value="terminal">
        {gt("Terminal", { $context: "view that shows the agent's interactive terminal" })}
      </Toggle>
    </ToggleGroup>
  );
}
