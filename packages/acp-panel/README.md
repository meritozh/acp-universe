# acp-panel

From an nsh 0.10 app, run `nsh add --path ../acp-panel` with the appropriate
relative path. Implement `AcpPanelBridge` with a reactive state accessor and
synchronous host commands. Create the controller outside the view that toggles
visibility so the draft survives remounting.

```tsx
import { Text, View } from "nsh";
import { AcpAgentSelect, AcpComposer, AcpTranscript, createAcpPanel, type Item } from "acp-panel";

const panel = createAcpPanel(bridge, { canEdit, beforeSend, onError });

function label(item: Item) {
  return "text" in item ? item.text : item.title;
}

function Conversation() {
  return (
    <View class="flex-1">
      <AcpAgentSelect panel={panel} trigger={<Text>{panel.agentLabel()}</Text>} />
      <AcpTranscript panel={panel} class="flex-1">
        {(item) => <Text>{label(item())}</Text>}
      </AcpTranscript>
      <AcpComposer panel={panel} class="h-16" placeholder="Message" />
    </View>
  );
}
```

The host supplies row styling, permission buttons and Send/Stop controls.
For pending permissions call `panel.respond(item.id, choice.id)`. Bind controls
to `canSend()`, `stopVisible()` and `stopDisabled()`. Enter submits the draft.
Only a successful send clears it. Use `popupClass` and `itemClass` for the picker
and `autoscrollThreshold` for the bottom-aligned list (default 48).

See the [runnable example](../acp-panel-harness/App.tsx).
