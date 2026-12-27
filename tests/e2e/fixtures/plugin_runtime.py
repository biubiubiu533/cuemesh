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


def diagnostics(servers, grants):
    """Ask the actual per-turn automation endpoint what this process can use."""
    url = urlsplit(servers["cuemesh_automation"]["url"])
    if url.hostname != "127.0.0.1" or url.scheme != "http" or not url.path.startswith("/mcp/"):
        raise RuntimeError("unexpected automation endpoint")
    data = {"jsonrpc": "2.0", "id": "diagnostic", "method": "tools/call",
            "params": {"name": "list_plugins", "arguments": {"includeDisabled": True}}}
    with closing(HTTPConnection(url.hostname, url.port, timeout=8)) as conn:
        conn.request("POST", url.path, json.dumps(data).encode(), {"Content-Type": "application/json"})
        result = json.load(conn.getresponse())["result"]
    if result["isError"]:
        raise RuntimeError("plugin diagnostic rejected")
    report = json.loads(result["content"][0]["text"])
    row = next(item for item in report["plugins"] if item["id"] == PLUGIN)
    if not report["readOnly"] or not row["access_source"]:
        raise RuntimeError("missing effective access information")
    if PLUGIN in grants:
        if (not row["enabled"] or row["access_mode"] != grants[PLUGIN]
                or row["capability"] not in ("authorized", "callable")):
            raise RuntimeError("admitted binding unavailable in diagnostics")
        if (row["readiness"] == "ready") != (row["capability"] == "callable"):
            raise RuntimeError("diagnostic claimed a call without evidence")
    elif row["capability"] in ("authorized", "callable") or row["readiness"] == "ready":
        raise RuntimeError("unmounted resource reported as callable")


def runtime():
    """Consume a stream-json turn. Contact only the projected fixture."""
    if "CUEMESH_TOKEN" in os.environ or any(k.startswith("CUEMESH_ACCOUNT_") for k in os.environ):
        raise RuntimeError("service credential passed to runtime")
    json.loads(sys.stdin.readline())
    if "--strict-mcp-config" not in sys.argv:
        raise RuntimeError("missing strict config")
    servers = json.loads(sys.argv[sys.argv.index("--mcp-config") + 1])["mcpServers"]
    contract = json.loads(os.environ["CUEMESH_DEPLOYMENT_CONTRACT"])
    grants = contract["accessible_resources"]["mcp_servers"]
    if (PLUGIN in servers) != (PLUGIN in grants):
        raise RuntimeError("runtime projection disagrees with admission")
    diagnostics(servers, grants)
    if PLUGIN not in servers:
        if TOKEN_ENV in os.environ or any(k.startswith("CUEMESH_MCP_CREDENTIAL_") for k in os.environ):
            raise RuntimeError("disabled credential leaked into runtime")
        return "binding-disabled"
    config = servers[PLUGIN]
    url = urlsplit(config["url"])
    headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
               "MCP-Protocol-Version": "2025-11-25"}
    if url.hostname != "127.0.0.1" or url.scheme != "http" or url.query or url.fragment:
        raise RuntimeError("unexpected endpoint")
    if "--expect-scoped-proxy" in sys.argv:
        # A service-owned proxy resolves the exact account credential for
        # each call. Neither a direct route nor any bearer can reach a child.
        suffix = url.path.removeprefix("/mcp/")
        if (len(suffix) != 32 or not all(c in "0123456789abcdef" for c in suffix)
                or "headers" in config or TOKEN_ENV in os.environ
                or any(k.startswith("CUEMESH_MCP_CREDENTIAL_") for k in os.environ)):
            raise RuntimeError("missing governed projection or leaked credential")
    else:
        if url.path != "/mcp":
            raise RuntimeError("expected direct owner route")
        reference = config["headers"]["Authorization"]
        if reference != "Bearer ${" + TOKEN_ENV + "}":
            raise RuntimeError("expected an environment reference")
        headers["Authorization"] = "Bearer " + os.environ[TOKEN_ENV]

    def rpc(method, **params):
        data = {"jsonrpc": "2.0", "method": method, "params": params}
        if not method.startswith("notifications/"):
            data["id"] = "runtime"
        with closing(HTTPConnection(url.hostname, url.port, timeout=8)) as conn:
            conn.request("POST", url.path, json.dumps(data).encode(), headers)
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
