import type { Signal } from "nsh";

export type AgentInfo = { id: string; label: string };
export type Status = "idle" | "starting" | "running" | "awaiting_permission" | "stopping" | "error";
export type PermissionState = "pending" | "allowed" | "rejected" | "cancelled";
export type PermissionOptionKind = "allow_once" | "reject_once";
export type Choice = { id: string; name: string; kind: PermissionOptionKind };
// ACP also permits custom and future status strings.
export type ToolCallStatus = "pending" | "in_progress" | "paused" | "completed" | "failed" | "cancelled" | (string & {});
export type Item =
  | { type: "user" | "agent" | "notice"; text: string }
  | { type: "tool"; id: string; title: string; status: ToolCallStatus }
  | { type: "permission"; id: string; title: string; detail: string; options: Choice[]; state: PermissionState };

export type PanelState = {
  agent: string;
  agents: AgentInfo[];
  status: Status;
  error?: string;
  items: Item[];
};

export interface AcpPanelBridge {
  state(): PanelState;
  send(text: string): boolean;
  select(agent: string): boolean;
  respond(id: string, optionId: string): boolean;
  stop(): void;
}

export interface AcpPanelOptions {
  canEdit?: () => boolean;
  beforeSend?: () => void;
  onError?: (error: unknown) => void;
}

export interface AcpPanelController extends Omit<AcpPanelBridge, "send"> {
  draft: Signal<string>;
  ready(): boolean;
  canSend(): boolean;
  busyLabel(): string;
  agentLabel(): string;
  agentItems(): { title: string; value: string }[];
  stopVisible(): boolean;
  stopDisabled(): boolean;
  send(): boolean;
}
