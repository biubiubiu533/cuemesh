"""Optional, disposable loopback hosts for the standalone memory tests."""
from contextlib import closing, contextmanager, ExitStack
from http.client import HTTPConnection
from http.server import HTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import sys

HOST = "127.0.0.1"


@contextmanager
def memorycore(root, node, checkout):
    """Start the upstream standalone service with SQLite FTS5 and no model."""
    from provider_service import child, isolated_env, ready

    with socket.socket() as reservation:
        reservation.bind((HOST, 0))
        port = reservation.getsockname()[1]
    secret = secrets.token_hex(32)
    config = root / "gateway.yaml"
    config.write_text(json.dumps({
        "deployMode": "standalone", "stateBackend": "local",
        "server": {"host": HOST, "port": port},
        "data": {"baseDir": str(root / "memorycore")},
        "llm": {"baseUrl": "http://127.0.0.1:1/v1", "model": "offline"},
        "memory": {"storeBackend": "sqlite", "embedding": {"provider": "none"},
                   "bm25": {"enabled": True, "language": "en"}, "extraction": {"enabled": False},
                   "pipeline": {"enableWarmup": False, "everyNConversations": 1000}},
    }), encoding="utf-8")
    env = isolated_env(root)
    env.update(PATH=str(node.parent), TDAI_GATEWAY_API_KEY=secret, TDAI_GATEWAY_CONFIG=str(config),
               TDAI_OTEL_ENABLED="false", OTEL_SDK_DISABLED="true", V3_STRICT_ISOLATION="true",
               TDAI_LLM_BASE_URL="http://127.0.0.1:1/v1", TDAI_LLM_API_KEY="offline")

    def healthy():
        try:
            with closing(HTTPConnection(HOST, port, timeout=1)) as conn:
                conn.request("GET", "/health")
                health = json.load(conn.getresponse())
                return health["status"] == "ok" and health["stores"]["ftsAvailable"]
        except OSError:
            return False

    with child([node, "--import", "tsx", "src/gateway/server.ts"], checkout, env) as proc:
        ready(proc, healthy)
        yield port, secret


@contextmanager
def provider_process(root, provider, python, secret, options):
    from provider_service import child, isolated_env, ready

    data = root / "provider"
    data.mkdir()
    env = isolated_env(data)
    env.update(PATH=str(python.parent), CUEMESH_MEMORY_TOKEN=secret)
    e5 = provider == "mem0" and getattr(options, "mem0_e5", None)
    if e5:
        env["TEST_MEM0_E5"] = str(e5)
    with ExitStack() as stack:
        if provider == "tencentdb":
            port, key = stack.enter_context(memorycore(data, options.node, options.memorycore))
            env.update(CUEMESH_TENCENTDB_TOKEN=key, MEMORYCORE_PORT=str(port))
        else:
            env.update(MEM0_DIR=str(data), MEMORY_DATA_DIR=str(data), MEMORY_VECTOR_STORE="qdrant",
                       MEMORY_EMBEDDING_DIMS="16", MEM0_TELEMETRY="false", DO_NOT_TRACK="1",
                       MEMORY_LOG_LEVEL="ERROR", MEMORY_PIPELINE_LOG_ENABLED="false",
                       MEMORY_PIPELINE_TRACE_ENABLED="false", OTEL_SDK_DISABLED="true",
                       ANONYMIZED_TELEMETRY="false", HF_HUB_OFFLINE="1", OPENAI_API_KEY="offline")
        proc = stack.enter_context(child([python, "-IB", "-X", "utf8", Path(__file__).resolve(),
                                          provider], data, env))
        endpoint = data / "port"
        try:
            ready(proc, endpoint.is_file)
            calls = data / "calls"
            yield int(endpoint.read_text()), lambda: calls.read_text().splitlines()
        finally:
            # A Windows venv launcher can outlive its child or be terminated
            # before the child releases SQLite. Send EOF and wait on failure too.
            proc.stdin.close()
            code = proc.wait(timeout=30)
        if code:
            raise RuntimeError("provider worker failed its offline checks")
        if e5:
            print("Mem0 offline E5 CPU", (data / "e5-counts.json").read_text(encoding="utf-8").strip(), flush=True)


def worker(provider, embedder=None):
    if provider == "mem0" and os.environ.get("TEST_MEM0_E5") and embedder is None:
        raise RuntimeError("E5 environment is present but encoder was not passed")
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "examples/memory"))
    from test_offline_sdk import adapter, Embeddings, guard_network, serve
    denied = guard_network()
    from bridge import Bridge, Handler

    def trace(event):
        with open("calls", "a", encoding="ascii") as out:
            print(event, file=out)

    class ObservedHandler(Handler):
        def do_POST(self):
            trace("request")
            return super().do_POST()

    class ObservedBridge(Bridge):
        def handle(self, req):
            trace(req["op"])
            return super().handle(req)

    Path("calls").touch()
    with ExitStack() as stack:
        if provider == "tencentdb":
            from tencentdb import TencentDB
            sdk = TencentDB(int(os.environ["MEMORYCORE_PORT"]), "fixture", "studio",
                            os.environ["CUEMESH_TENCENTDB_TOKEN"])
            sdk.verify_isolation()
        else:
            model = stack.enter_context(HTTPServer((HOST, 0), Embeddings))
            model.embedded, model.unexpected = 0, []
            stack.enter_context(serve(model))
            endpoint = f"http://{HOST}:{model.server_port}/v1"
            os.environ.update(OPENAI_BASE_URL=endpoint, MEMORY_EMBEDDER_BASE_URL=endpoint,
                              MEMORY_LLM_BASE_URL=endpoint)
            sdk = stack.enter_context(adapter(provider, embedder=embedder))
        db = stack.enter_context(closing(sqlite3.connect("receipts.sqlite", check_same_thread=False)))
        server = stack.enter_context(HTTPServer((HOST, 0), ObservedHandler))
        server.auth = "Bearer " + os.environ["CUEMESH_MEMORY_TOKEN"]
        server.bridge = ObservedBridge(sdk, "fixture", db)
        stack.enter_context(serve(server))
        Path("port.tmp").write_text(str(server.server_port))
        Path("port.tmp").replace("port")
        sys.stdin.buffer.read(1)
    if denied or (provider != "tencentdb" and embedder is None
                  and (model.unexpected or not model.embedded)):
        raise RuntimeError("unexpected SDK traffic or missing fixture embeddings")


if __name__ == "__main__":
    if sys.argv[1] == "mem0" and "TEST_MEM0_E5" in os.environ:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from mem0_e5 import encoder
        with encoder(Path(os.environ["TEST_MEM0_E5"])) as e5:
            worker("mem0", e5)
    else:
        worker(sys.argv[1])
