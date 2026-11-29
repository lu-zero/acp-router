import json, os, pathlib, select, subprocess, time

ROOT = pathlib.Path("/tmp/opencode/acp-router-smoke")
SPOOL = ROOT / "spool2"
SOCK = ROOT / "router2.sock"
CONFIG = ROOT / "config2.toml"
BIN = str(pathlib.Path(__file__).resolve().parents[1] / "target/debug/acp-router")
FAKE = str(pathlib.Path(__file__).resolve().parents[1] / "target/debug/fake-acp-agent")

(SPOOL / "owners").mkdir(parents=True, exist_ok=True)
(SPOOL / "inboxes").mkdir(parents=True, exist_ok=True)
SOCK.unlink(missing_ok=True)
CONFIG.write_text(
    f'[router]\nspool = "{SPOOL}"\nsocket = "{SOCK}"\npoll_ms = 100\n'
    f'[harness.fake]\ncommand = "{FAKE}"\nwake = "defer"\n'
)

env = dict(os.environ, MAKI_PEER_SPOOL=str(SPOOL))
proc = subprocess.Popen(
    [BIN, "--config", str(CONFIG), "serve"],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env,
)


def send(obj):
    proc.stdin.write((json.dumps(obj) + "\n").encode())
    proc.stdin.flush()


def recv(timeout=8.0):
    ready, _, _ = select.select([proc.stdout], [], [], timeout)
    if not ready:
        raise RuntimeError("timed out; stderr: " + proc.stderr.read().decode()[:1000])
    line = proc.stdout.readline()
    if not line:
        raise RuntimeError("closed stdout; stderr: " + proc.stderr.read().decode()[:1000])
    return json.loads(line)


def wait_for(predicate, timeout=8.0):
    deadline = time.time() + timeout
    seen = []
    while time.time() < deadline:
        msg = recv(max(0.1, deadline - time.time()))
        seen.append(msg)
        if predicate(msg):
            return msg, seen
    raise RuntimeError("no match; saw " + json.dumps(seen)[:1200])


try:
    send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": 1, "clientCapabilities": {},
        "clientInfo": {"name": "smoke2", "version": "0"},
    }})
    wait_for(lambda m: m.get("id") == 1)

    send({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {
        "cwd": "/tmp/opencode/acp-router-smoke", "mcpServers": []
    }})
    new, _ = wait_for(lambda m: m.get("id") == 2)
    sid = new["result"]["sessionId"]

    send({"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": {
        "sessionId": sid,
        "prompt": [{"type": "text", "text": "hello harness"}],
    }})
    reply, seen = wait_for(lambda m: m.get("id") == 3)
    extra, _, _ = select.select([proc.stdout], [], [], 1.0)
    if extra:
        seen.append(json.loads(proc.stdout.readline()))
    assert reply["result"]["stopReason"] == "end_turn", reply
    texts = [m["params"]["update"]["content"]["text"]
             for m in seen
             if m.get("method") == "session/update"
             and m["params"]["update"].get("sessionUpdate") == "agent_message_chunk"]
    assert any("pong" in t for t in texts), seen
    print("Client face -> fake harness -> agent face: OK", texts)

    time.sleep(2.5)
    owners = [json.loads(p.read_text()) for p in (SPOOL / "owners").glob("*.json")]
    assert any(o.get("session_id") == "fake-session" for o in owners), owners
    print("Harness session published to spool:", [(o["id"], o.get("status")) for o in owners])

    send({"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": {"sessionId": sid}})
    wait_for(lambda m: m.get("id") == 4)
    print("SMOKE2 OK")
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
