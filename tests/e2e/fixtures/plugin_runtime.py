"""Read-only MCP provider and independent stream-json CLI protocol fixture."""
from contextlib import closing
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler
import json
import os
import sys
from urllib.parse import urlsplit

PLUGIN = "fixture-reader"
TOOL = "fixture_read"
RESOURCE = "ui://fixture/read"
TOKEN_ENV = "FIXTURE_MCP_TOKEN"


class Provider(BaseHTTPRequestHandler):
    """Record every request, including attempted discovery after revocation."""
    timeout = 10

    def log_message(self, *_):
        pass

    def do_POST(self):
        rpc = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method = rpc["method"]
        self.server.methods.append(method)
        if self.path != "/mcp" or self.headers.get("Authorization") != "Bearer " + self.server.secret:
            return self.send_error(401)
        if method == "initialize":
            result = {"protocolVersion": "2025-11-25", "capabilities": {"tools": {}, "resources": {}},
                      "serverInfo": {"name": "readonly", "version": "1"}}
        elif method == "notifications/initialized":
            self.send_response(202)
            self.end_headers()
            return
        elif method == "tools/list":
            result = {"tools": [{"name": TOOL, "inputSchema": {"type": "object"},
                                 "annotations": {"readOnlyHint": True},
                                 "_meta": {"ui": {"resourceUri": RESOURCE}}}]}
        elif method == "resources/read" and rpc["params"]["uri"] == RESOURCE:
            result = {"contents": [{"uri": RESOURCE, "mimeType": "text/html;profile=mcp-app",
                                    "text": "<p>fixture</p>"}]}
        elif method == "tools/call" and rpc["params"]["name"] == TOOL:
            failed = bool(rpc["params"]["arguments"].get("fail"))
            if not failed:
                self.server.successes += 1
            result = {"content": [{"type": "text", "text": "rejected" if failed else "fixture-read"}],
                      "isError": failed}
        else:
            return self.send_error(400)
        raw = json.dumps({"jsonrpc": "2.0", "id": rpc["id"], "result": result}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def runtime():
    """Consume a stream-json turn. Contact only the projected fixture."""
    if "CUEMESH_TOKEN" in os.environ or any(k.startswith("CUEMESH_ACCOUNT_") for k in os.environ):
        raise RuntimeError("service credential passed to runtime")
    json.loads(sys.stdin.readline())
    if "--strict-mcp-config" not in sys.argv:
        raise RuntimeError("missing strict config")
    servers = json.loads(sys.argv[sys.argv.index("--mcp-config") + 1])["mcpServers"]
    if PLUGIN not in servers:
        if TOKEN_ENV in os.environ:
            raise RuntimeError("disabled credential leaked into runtime")
        return "binding-disabled"
    config = servers[PLUGIN]
    url = urlsplit(config["url"])
    if url.hostname != "127.0.0.1" or url.scheme != "http" or url.path != "/mcp":
        raise RuntimeError("unexpected endpoint")
    reference = config["headers"]["Authorization"]
    if not reference.startswith("Bearer ${") or not reference.endswith("}"):
        raise RuntimeError("expected an environment reference")
    variable = reference[9:-1]
    if variable != TOKEN_ENV and TOKEN_ENV in os.environ:
        raise RuntimeError("owner credential leaked into scoped runtime")

    def rpc(method, **params):
        data = {"jsonrpc": "2.0", "method": method, "params": params}
        if not method.startswith("notifications/"):
            data["id"] = "runtime"
        with closing(HTTPConnection(url.hostname, url.port, timeout=8)) as conn:
            conn.request("POST", url.path, json.dumps(data).encode(),
                         {"Authorization": "Bearer " + os.environ[variable],
                          "Content-Type": "application/json",
                          "Accept": "application/json, text/event-stream",
                          "MCP-Protocol-Version": "2025-11-25"})
            response = conn.getresponse()
            if response.status != (200 if "id" in data else 202):
                raise RuntimeError("provider rejected request")
            if "id" in data:
                return json.load(response)["result"]

    rpc("initialize", protocolVersion="2025-11-25", capabilities={},
        clientInfo={"name": "stream-json-fixture", "version": "1"})
    rpc("notifications/initialized")
    if rpc("tools/list")["tools"][0]["name"] != TOOL:
        raise RuntimeError("read-only tool missing")
    return rpc("tools/call", name=TOOL, arguments={})["content"][0]["text"]


if __name__ == "__main__":
    print(json.dumps({"type": "result", "result": runtime()}), flush=True)
