import { List, type JSX } from "nsh";
import { Input, Select } from "nsh/base";
import type { AcpPanelController, Item } from "./types";

export function AcpTranscript(props: {
  panel: AcpPanelController;
  class?: string;
  empty?: JSX.Element;
  autoscrollThreshold?: number;
  children: (item: () => Item) => JSX.Element;
}) {
  return (
    <List class={props.class} each={props.panel.state().items}
      keyExtractor={(_, index) => String(index)} alignment="bottom" empty={props.empty}
      maintainVisibleContentPosition={{ autoscrollToBottomThreshold: props.autoscrollThreshold ?? 48 }}>
      {(item) => props.children(item)}
    </List>
  );
}

export function AcpComposer(props: {
  panel: AcpPanelController;
  class?: string;
  placeholder?: string;
  accessibilityLabel?: string;
  onFocus?: () => void;
  onBlur?: () => void;
  onChange?: (value: string) => void;
}) {
  return (
    <Input class={props.class} placeholder={props.placeholder}
      accessibilityLabel={props.accessibilityLabel ?? "Message"}
      multiline submitBehavior="submit" value={props.panel.draft()}
      onFocus={props.onFocus} onBlur={props.onBlur}
      onChange={({ value }) => { props.panel.draft.set(value); props.onChange?.(value); }}
      onSubmit={() => props.panel.send()} />
  );
}

export function AcpAgentSelect(props: {
  panel: AcpPanelController;
  trigger: JSX.Element;
  accessibilityLabel?: string;
  popupClass?: string;
  itemClass?: string;
}) {
  return (
    <Select accessibilityLabel={props.accessibilityLabel ?? "Choose agent"}
      items={props.panel.agentItems()} value={props.panel.state().agent} disabled={!props.panel.ready()}
      onChange={({ value }) => { if (value) props.panel.select(value); }}
      trigger={props.trigger} popupClass={props.popupClass} itemClass={props.itemClass} />
  );
}
