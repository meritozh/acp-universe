#!/usr/bin/env python3
"""Fake Claude stream-json and Codex app-server for lifecycle.rs."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

case = os.environ["CASE"]
codex = sys.argv[1] == "app-server"


def send(**frame):
    print(json.dumps(dict(jsonrpc="2.0", **frame)), flush=True)


def complete(turn, status):
    send(method="turn/completed", params=dict(threadId="T", turn=dict(id=turn, status=status)))


if case.startswith("drop-") or case == "inherited":
    # Both processes survive TERM. The grandchild also holds stdout open.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    child = subprocess.Popen(["/bin/sleep", "30"])
    if case.startswith("drop-"):
        signal.signal(signal.SIGTERM, lambda *_: Path("term").touch())
    # Publish a complete PID pair to the reader polling for file existence.
    Path("pids.tmp").write_text(f"{os.getpid()} {child.pid}")
    Path("pids.tmp").replace("pids")

if case == "before-init":
    sys.exit(1)

count = 0
threads = 0
for line in sys.stdin:
    req = json.loads(line)
    method = req.get("method")
    if method == "initialize":
        if case == "drop-init":
            Path("init").touch()
            time.sleep(30)
        result = {} if codex else dict(protocolVersion=1, agentCapabilities={})
        send(id=req["id"], result=result)
    elif req.get("type") == "control_request" and req["request"]["subtype"] == "initialize":
        send(type="control_response", response=dict(subtype="success", request_id=req["request_id"],
                                                   response=dict(models=[])))
    elif method == "session/new":
        send(id=req["id"], result=dict(sessionId="T"))
    elif method == "model/list":
        send(id=req["id"], result=dict(data=[]))
    elif method == "thread/start":
        threads += 1
        thread_id = "U" if threads == 2 else "T"
        config = req["params"].get("config")
        send(id=req["id"], result=dict(thread=dict(id=thread_id), approvalPolicy="on-request",
                                        approvalsReviewer="user", sandbox=dict(type="workspaceWrite")))
    elif method == "thread/goal/set" and case == "shared":
        assert req["params"]["threadId"] == "T"
        if req["params"].get("status") == "paused":
            assert req["params"]["origin"] == "automatic"
            Path("paused").touch()
        send(id=req["id"], result=dict(goal=dict(status=req["params"].get("status", "active"))))
    elif method == "thread/unsubscribe" and case == "shared":
        assert req["params"]["threadId"] == "T"
        assert Path("interrupts").exists() and Path("paused").exists()
        Path("unsubscribed").touch()
        send(id=req["id"], result=dict(status="unsubscribed"))
    elif method == "turn/start" and case == "shared":
        if req["params"]["threadId"] == "T":
            Path("starting").touch()
            time.sleep(0.2)
            send(id=req["id"], result=dict(turn=dict(id="A")))
        else:
            assert req["params"]["threadId"] == "U" and Path("unsubscribed").exists()
            send(id=req["id"], result=dict(turn=dict(id="B")))
            send(method="turn/completed", params=dict(threadId="U", turn=dict(id="B", status="completed")))
    elif method == "turn/start" or req.get("type") == "user":
        count += 1
        if case.startswith("cancel-"):
            if count == 1:
                start = req["id"]
                Path("starting").touch()
                time.sleep(0.25)
                complete("OLD", "completed")
                if case == "cancel-event":
                    send(method="turn/started", params=dict(threadId="T", turn=dict(id="A")))
                else:
                    send(id=start, result=dict(turn=dict(id="A")))
            else:
                if case == "cancel-event":
                    # Deliver the first turn's reply during the second prompt.
                    send(id=start, result=dict(turn=dict(id="A")))
                send(id=req["id"], result=dict(turn=dict(id="B")))
                complete("A", "interrupted")
                complete("B", "completed")
            continue
        if codex:
            send(id=req["id"], result=dict(turn=dict(id="A")))
        if case == "drop-permission":
            if codex:
                send(id=37, method="item/commandExecution/requestApproval",
                     params=dict(threadId="T", turnId="A", command="echo hi"))
            else:
                send(type="control_request", request_id="37",
                     request=dict(subtype="can_use_tool", tool_name="Bash", input={}))
        if case.startswith("drop-"):
            Path("prompt").touch()
            time.sleep(30)
        if case == "privacy":
            secret = str(sys.argv) + os.environ["SOCKET"]
            if codex:
                secret += json.dumps(config)
            assert "SENTINEL-mcp" in secret
            print("x" * 64000 + secret, file=sys.stderr, flush=True)
            print("invalid " + secret, flush=True)
            if codex:
                send(method="turn/completed", params=dict(threadId="T", turn=dict(
                    id="A", status="failed", error=dict(message=secret))))
            else:
                send(type="result", is_error=True, result=secret)
        if case == "after-turn":
            if codex:
                complete("A", "completed")
            else:
                send(type="result", subtype="success", is_error=False)
        if case == "eof":
            os.close(1)
            time.sleep(30)
        sys.exit(1)
    elif method == "turn/interrupt":
        assert req["params"] == dict(threadId="T", turnId="A")
        with open("interrupts", "a") as log:
            print("interrupt", file=log)
        send(id=req["id"], result={})
        send(method="turn/started", params=dict(threadId="T", turn=dict(id="A")))
        complete("A", "interrupted")
