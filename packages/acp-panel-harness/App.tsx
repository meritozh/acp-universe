import { mount, signal, Text, View } from "nsh";
import { Button } from "nsh/base";
import { Window } from "nsh/desktop";
import { AcpAgentSelect, AcpComposer, AcpTranscript, createAcpPanel, type PanelState, type Item } from "acp-panel";

function Harness() {
  const visible = signal(true);
  const editable = signal(true);
  const event = signal("Ready");
  const state = signal<PanelState>({
    agent: "a", agents: [{ id: "a", label: "Alpha" }, { id: "b", label: "Beta" }],
    status: "idle", items: [],
  });
  const panel = createAcpPanel({
    state,
    send(text) {
      if (text === "throw") throw new Error("offline");
      if (text === "reject") { event.set("Rejected"); return false; }
      state.set({ ...state(), status: "running", items: [{ type: "user", text }] });
      return true;
    },
    select(agent) { state.set({ ...state(), agent, items: [] }); return true; },
    respond(id, option) { event.set(id + "/" + option); return true; },
    stop() { state.set({ ...state(), status: "stopping" }); },
  }, { canEdit: editable, onError: e => event.set(String(e)) });

  function request() {
    state.set({ ...state(), status: "awaiting_permission", items: [{
      type: "permission", id: "42", title: "Read", detail: "", state: "pending",
      options: [{ id: "yes", name: "Allow", kind: "allow_once" }],
    }] });
  }

  function row(item: () => Item) {
    const permission = () => {
      const value = item();
      return value.type === "permission" ? value : undefined;
    };
    const text = () => {
      const value = item();
      return "text" in value ? value.text : value.title;
    };
    return (
      <If when={permission()} else={<Text>{text()}</Text>}>
        {(req) => (
          <Button class="h-8" onPress={() => panel.respond(req().id, req().options[0].id)}>
            <Text>{req().options[0].name}</Text>
          </Button>
        )}
      </If>
    );
  }

  return (
    <View class="flex-1">
      <Text>{event()}</Text>
      <Button class="h-8" onPress={() => visible.set(!visible())}><Text>Toggle</Text></Button>
      <Button class="h-8" onPress={() => editable.set(!editable())}><Text>Control</Text></Button>
      <Button class="h-8" onPress={request}><Text>Request</Text></Button>
      <If when={visible()}>
        <AcpAgentSelect panel={panel} trigger={<View class="h-8"><Text>{panel.agentLabel()}</Text></View>}
          itemClass="h-8" popupClass="bg-background" />
        <AcpTranscript class="flex-1" panel={panel} empty={<Text>Empty</Text>}>{row}</AcpTranscript>
        <AcpComposer panel={panel} class="h-12" />
        <Button class="h-8" accessibilityLabel="Send" disabled={!panel.canSend()} onPress={panel.send}><Text>Send</Text></Button>
        <If when={panel.stopVisible()}>
          <Button class="h-8" accessibilityLabel="Stop" disabled={panel.stopDisabled()} onPress={panel.stop}><Text>Stop</Text></Button>
        </If>
      </If>
    </View>
  );
}

mount(() => <Window id="main">{Harness}</Window>);
