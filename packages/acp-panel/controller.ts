import { signal } from "nsh";
import type { AcpPanelBridge, AcpPanelController, AcpPanelOptions } from "./types";

export function createAcpPanel(bridge: AcpPanelBridge, options: AcpPanelOptions = {}): AcpPanelController {
  const state = () => bridge.state();
  const draft = signal("");
  const ready = () => state().status === "idle" || state().status === "error";
  const canEdit = options.canEdit ?? (() => true);
  const canSend = () => ready() && canEdit() && !!draft().trim();

  function attempt(action: () => boolean) {
    try {
      return action();
    } catch (error) {
      options.onError?.(error);
      return false;
    }
  }

  let cachedAgents: readonly { id: string; label: string }[] | undefined;
  let cachedItems: { title: string; value: string }[] = [];

  return {
    state, draft, ready, canSend,
    busyLabel: () => ready() ? "" : state().status.replaceAll("_", " "),
    agentLabel: () => state().agents.find(a => a.id === state().agent)?.label ?? state().agent,
    agentItems: () => {
      const agents = state().agents;
      if (agents !== cachedAgents) {
        cachedAgents = agents;
        cachedItems = agents.map(a => ({ title: a.label, value: a.id }));
      }
      return cachedItems;
    },
    stopVisible: () => !ready() || !canEdit(),
    stopDisabled: () => canEdit() && state().status === "stopping",
    send() {
      if (!canSend()) return false;
      return attempt(() => {
        options.beforeSend?.();
        if (!bridge.send(draft())) return false;
        draft.set("");
        return true;
      });
    },
    select: id => ready() && state().agents.some(a => a.id === id) && attempt(() => bridge.select(id)),
    respond: (id, optionId) => attempt(() => bridge.respond(id, optionId)),
    stop() {
      attempt(() => { bridge.stop(); return true; });
    },
  };
}
