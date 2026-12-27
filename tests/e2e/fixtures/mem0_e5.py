"""Opt-in Mem0 embedder for the repository's pinned offline CPU worker."""
from contextlib import contextmanager
import json
import math
from pathlib import Path
import subprocess
from threading import Lock

from provider_service import FLAGS, ROOT, isolated_env


class Encoder:
    dimensions = 384

    def __init__(self, child):
        self.child = child
        self.lock = Lock()
        self.counts = {"query": 0, "passage": 0}

    def embed(self, text, memory_action):
        return self.embed_batch([text], memory_action)[0]

    def embed_batch(self, texts, memory_action="add"):
        mode = {"search": "query", "add": "passage", "update": "passage"}[memory_action]
        with self.lock:
            self.child.stdin.write(
                json.dumps({"mode": mode, "texts": texts}).encode() + b"\n"
            )
            self.child.stdin.flush()
            response = json.loads(self.child.stdout.readline())
            vectors = response["vectors"]
            if len(vectors) != len(texts) or any(
                len(v) != self.dimensions
                or not math.isclose(sum(x * x for x in v), 1, abs_tol=1e-4)
                for v in vectors
            ):
                raise RuntimeError("invalid E5 output")
            self.counts[mode] += len(vectors)
            return vectors


@contextmanager
def encoder(lab):
    home = Path.cwd() / "encoder"
    home.mkdir()
    env = isolated_env(home)
    python = lab / "venv/Scripts/python.exe"
    env.update(PATH=str(python.parent), HF_HUB_OFFLINE="1", OTEL_SDK_DISABLED="true")
    with subprocess.Popen(
        [
            python,
            "-IB",
            ROOT / "tools/context_recall/embed.py",
            "--model-dir",
            lab / "model",
            "--stdio",
        ],
        cwd=home,
        env=env,
        creationflags=FLAGS,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as child:
        model = Encoder(child)
        try:
            yield model
        finally:
            child.stdin.close()
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
                raise
        if child.returncode or not all(model.counts.values()):
            raise RuntimeError("missing offline E5 query or passage evidence")
        Path("e5-counts.json").write_text(
            json.dumps({"dimensions": model.dimensions, **model.counts}), encoding="utf-8"
        )
