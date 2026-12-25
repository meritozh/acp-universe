#!/usr/bin/env python3
"""Only the v1 side of the bridge. Assert the exact downstream wire shapes."""
import json
import sys


def send(**msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)


def chunk(sid, role, text, **fields):
    send(method="session/update", params=dict(sessionId=sid, update=dict(
        sessionUpdate=role + "_message_chunk", content=dict(type="text", text=text), **fields)))


options = [dict(id="mode", name="Mode", type="select", currentValue="one",
                options=[dict(value="one", name="One")])]
closed = []
for line in sys.stdin:
    request = json.loads(line)
    params = request["params"]
    method = request["method"]
    if method == "initialize":
        assert params["protocolVersion"] == 1
        result = dict(protocolVersion=1, agentInfo=dict(name="native", version="42"),
                      authMethods=[dict(id="login", name="Login")],
                      agentCapabilities=dict(loadSession=True, auth=dict(logout={}),
                                             promptCapabilities=dict(audio=True),
                                             sessionCapabilities=dict(close={}),
                                             mcpCapabilities=dict(http=True),
                                             _meta={"vendor/example": True}))
    elif method == "session/new":
        servers = params["mcpServers"]
        assert servers == [
            dict(name="a", command="/bin/echo", args=[], env=[]),
            dict(name="b", command="/bin/echo", args=["arg"], env=[]),
            dict(type="http", name="c", url="https://example.invalid/mcp", headers=[]),
            dict(name="d", command="/bin/echo", args=["arg"], env=[dict(name="VAR", value="1")]),
        ], servers
        result = dict(sessionId="s1", configOptions=options)
    elif method == "session/load":
        sid = params["sessionId"]
        assert params["mcpServers"] == servers
        if sid == "failed":
            send(id=request["id"], error=dict(code=-32002, message="missing"))
            continue
        chunk(sid, "user", "old question")
        chunk(sid, "agent", "old answer", messageId="original")
        chunk(sid, "user", "another question")
        chunk(sid, "agent", "another answer")
        result = dict(configOptions=options)
    elif method == "session/prompt":
        sid = params["sessionId"]
        assert sid not in closed
        word = params["prompt"][0]["text"]
        if word == "permission":
            send(method="session/request_permission", id=99, params=dict(
                sessionId=sid, toolCall=dict(toolCallId="t", title="Read", kind="read"),
                options=[dict(optionId="yes", kind="allow_once", name="Yes")]))
            reply = json.loads(sys.stdin.readline())
            assert reply["id"] == 99 and reply["result"]["outcome"]["optionId"] == "yes"
            word = "end_turn"
        chunk(sid, "agent", "done")
        result = dict(stopReason=word)
    elif method == "session/set_config_option":
        assert params["configId"] == "mode" and params["value"] == "one"
        result = dict(configOptions=options)
    elif method == "session/close":
        closed.append(params["sessionId"])
        result = {}
    elif method == "_test/closed":
        result = dict(closed=closed)
    elif method == "authenticate":
        assert params["methodId"] == "login"
        result = {}
    elif method == "logout":
        result = {}
    else:
        raise AssertionError(method)
    send(id=request["id"], result=result)
