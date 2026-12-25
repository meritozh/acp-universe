import { createAcpPanel, type Status } from "acp-panel";
import { expect, open, test } from "nsh/test";

const launch = () => open("./App.tsx", { platform: "macos", width: 480, height: 600 });

test("picker, draft remount, Enter and bottom alignment", async () => {
  const app = await launch();
  await app.waitFor("label:Message");
  expect(app.enabled("label:Send")).toBe(false);
  expect(app.shows("label:Stop")).toBe(false);
  await app.press("label:Choose agent");
  await app.press("Beta");
  await app.waitUntil(() => app.shows("Beta") && !app.shows("Alpha"));
  await app.type("label:Message", "Draft");
  await app.press("Toggle");
  await app.waitUntil(() => !app.shows("label:Message"));
  await app.press("Toggle");
  await app.waitFor("label:Message");
  expect(app.value("label:Message")).toBe("Draft");
  await app.press("Control");
  expect(app.enabled("label:Send")).toBe(false);
  expect(app.enabled("label:Stop")).toBe(true);
  await app.press("Control");
  expect(app.enabled("label:Send")).toBe(true);
  await app.type("label:Message", "!");
  await app.keyboard.press("enter");
  await app.waitFor("label:Stop");
  expect(app.value("label:Message")).toBe("");
  expect(app.enabled("label:Choose agent")).toBe(false);
  await app.waitFor("Draft!");
  const row = app.layout("Draft!")!;
  expect(Math.abs(row.y + row.height - app.layout("label:Message")!.y) < 2).toBe(true);
  await app.press("label:Stop");
  expect(app.enabled("label:Stop")).toBe(false);
  await app.press("Control");
  expect(app.enabled("label:Stop")).toBe(true);
});

for (const [draft, result] of [["throw", "Error: offline"], ["reject", "Rejected"]]) {
  test("keep draft on " + draft, async () => {
    const app = await launch();
    await app.type("label:Message", draft);
    await app.keyboard.press("enter");
    await app.waitFor(result);
    expect(app.value("label:Message")).toBe(draft);
  });
}

test("permission response forwards both IDs", async () => {
  const app = await launch();
  await app.press("Request");
  await app.waitFor("Allow");
  expect(app.enabled("label:Stop")).toBe(true);
  await app.press("Allow");
  await app.waitFor("42/yes");
});

test("all host control and panel status combinations", () => {
  const statuses: Status[] = ["idle", "starting", "running", "awaiting_permission", "stopping", "error"];
  for (const status of statuses) {
    for (const editable of [true, false]) {
      const panel = createAcpPanel({
        state: () => ({ status, agent: "a", agents: [{ id: "a", label: "Alpha" }], items: [] }),
        send: () => true, select: () => true, respond: () => false, stop() {},
      }, { canEdit: () => editable });
      const ready = status === "idle" || status === "error";
      panel.draft.set("  ");
      expect(panel.send()).toBe(false);
      panel.draft.set("message");
      expect(panel.send()).toBe(ready && editable);
      expect(panel.select("a")).toBe(ready);
      expect(panel.stopVisible()).toBe(!editable || !ready);
      expect(panel.stopDisabled()).toBe(editable && status === "stopping");
    }
  }
});
