import hashlib, json, os, pathlib, select, subprocess, sys, time

ROOT = pathlib.Path("/tmp/opencode/acp-router-smoke")
SPOOL = ROOT / "spool"
SOCK = ROOT / "router.sock"
CONFIG = ROOT / "config.toml"
BIN = str(pathlib.Path(__file__).resolve().parents[1] / "target/debug/acp-router")

(SPOOL / "owners").mkdir(parents=True, exist_ok=True)
(SPOOL / "inboxes").mkdir(parents=True, exist_ok=True)
SOCK.unlink(missing_ok=True)
CONFIG.write_text(
    f'[router]\nspool = "{SPOOL}"\nsocket = "{SOCK}"\npoll_ms = 100\n'
)

now = time.time()
owner = {
    "protocol": 1,
    "id": "mk-fake1234",
    "name": "maki-fake1234",
    "started": now,
    "last_seen": now,
    "status": "working",
    "cwd": "/tmp/opencode/acp-router-smoke",
    "origin": {"host": "maki"},
}
(SPOOL / "owners" / "mk-fake1234.json").write_text(json.dumps(owner))

env = dict(os.environ, MAKI_PEER_SPOOL=str(SPOOL))
proc = subprocess.Popen(
    [BIN, "--config", str(CONFIG), "serve"],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    env=env,
)


def send(obj):
    proc.stdin.write((json.dumps(obj) + "\n").encode())
    proc.stdin.flush()


def recv(timeout=5.0):
    ready, _, _ = select.select([proc.stdout], [], [], timeout)
    if not ready:
        raise RuntimeError("timed out waiting for ACP output")
    line = proc.stdout.readline()
    if not line:
        raise RuntimeError("router closed stdout: " + proc.stderr.read().decode()[:1000])
    return json.loads(line)


def wait_for(predicate, timeout=5.0):
    deadline = time.time() + timeout
    seen = []
    while time.time() < deadline:
        msg = recv(max(0.1, deadline - time.time()))
        seen.append(msg)
        if predicate(msg):
            return msg, seen
    raise RuntimeError("no matching message; saw: " + json.dumps(seen)[:1000])


try:
    send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": 1,
        "clientCapabilities": {},
        "clientInfo": {"name": "smoke", "version": "0"},
    }})
    init, _ = wait_for(lambda m: m.get("id") == 1)
    assert init["result"]["protocolVersion"] == 1, init

    send({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {
        "cwd": "/tmp/opencode/acp-router-smoke", "mcpServers": []
    }})
    new, seen = wait_for(lambda m: m.get("id") == 2)
    sid = new["result"]["sessionId"]
    extra, _, _ = select.select([proc.stdout], [], [], 1.0)
    if extra:
        seen.append(json.loads(proc.stdout.readline()))
    assert any(
        m.get("method") == "session/update"
        and m["params"]["update"].get("sessionUpdate") == "available_commands_update"
        for m in seen
    ), seen

    send({"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": {
        "sessionId": sid,
        "prompt": [{"type": "text", "text": "/peer list"}],
    }})
    reply, seen = wait_for(lambda m: m.get("id") == 3)
    texts = [m["params"]["update"]["content"]["text"]
             for m in seen
             if m.get("method") == "session/update"
             and m["params"]["update"].get("sessionUpdate") == "agent_message_chunk"]
    assert any("maki-fake1234" in t for t in texts), texts
    print("ACP agent face: initialize/session/new/commands/prompt OK")

    peer_id = "acp-" + hashlib.sha256(sid.encode()).hexdigest()[:16]
    inbox = SPOOL / "inboxes" / peer_id
    inbox.mkdir(parents=True, exist_ok=True)
    (inbox / "m1.json").write_text(json.dumps({
        "protocol": 1,
        "id": "m1",
        "from": "mk-fake1234",
        "from_name": "maki-fake1234",
        "to": peer_id,
        "kind": "observation",
        "body": "hello from maki",
        "topic": "smoke",
        "wake": False,
        "origin": {"host": "maki"},
        "created": now,
        "expires": now + 300,
    }))
    delivered, seen = wait_for(
        lambda m: m.get("method") == "session/update"
        and "hello from maki" in json.dumps(m.get("params")),
        timeout=5.0,
    )
    print("Spool -> ACP delivery:", delivered["params"]["update"]["content"]["text"])

    send({"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": {"sessionId": sid}})
    closed, _ = wait_for(lambda m: m.get("id") == 4)
    assert "result" in closed, closed

    for args in (["status"], ["list"]):
        result = subprocess.run(
            [BIN, "--config", str(CONFIG), *args],
            capture_output=True, text=True, env=env, timeout=10,
        )
        assert result.returncode == 0, result.stderr
        print("Socket CLI", args[0], "OK:", result.stdout.strip().replace("\n", " ")[:160])

    print("SMOKE OK")
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
