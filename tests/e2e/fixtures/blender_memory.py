"""Read an explicit fact from a disposable, background Blender process."""
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.parse import quote

PREFIX = b"CUEMESH_BLENDER_RECEIPT "


def probe(executable, root, **payload):
    from provider_service import FLAGS, TIMEOUT, isolated_env

    with tempfile.TemporaryDirectory(dir=root, prefix="blender ") as tmp:
        home = Path(tmp)
        env = isolated_env(home)
        env.update(PATH=str(executable.parent), BLENDER_USER_RESOURCES=tmp,
                   PYTHONNOUSERSITE="1", PYTHONDONTWRITEBYTECODE="1")
        for name in ("CONFIG", "SCRIPTS", "DATAFILES", "EXTENSIONS", "CACHE"):
            folder = home / name.lower()
            folder.mkdir()
            env["BLENDER_USER_" + name] = str(folder)
        run = subprocess.run(
            [executable, "-b", "--factory-startup", "--disable-autoexec", "--offline-mode",
             "--disable-crash-handler", "--disable-abort-handler", "--python-exit-code", "73",
             "--python", Path(__file__).resolve()],
            cwd=home, env=env, creationflags=FLAGS, input=json.dumps(payload).encode(),
            capture_output=True, timeout=TIMEOUT, check=True,
        )
        secret = payload["token"].encode()
        if secret in run.stdout or secret in run.stderr:
            raise RuntimeError("unexpected credential in Blender output")
        if any(p.is_file() for p in home.rglob("*")):
            raise RuntimeError("unexpected file in disposable Blender profile")
        receipt, = [line[len(PREFIX):] for line in run.stdout.splitlines() if line.startswith(PREFIX)]
        return json.loads(receipt)


def read_in_blender():
    import bpy

    home = Path.cwd().resolve()
    paths = [bpy.utils.resource_path("USER"), bpy.app.tempdir]
    paths.extend(bpy.utils.user_resource(k) for k in ("CONFIG", "SCRIPTS", "DATAFILES", "EXTENSIONS"))
    if (not bpy.app.background or bpy.app.online_access or bpy.data.filepath
            or bpy.context.preferences.filepaths.use_scripts_auto_execute
            or not all(p and Path(p).resolve().is_relative_to(home) for p in paths)):
        raise RuntimeError("Blender profile is not isolated")

    sys.dont_write_bytecode = True
    sdk = Path(__file__).resolve().parents[3] / "python"
    sys.path.insert(0, str(sdk))
    import cuemesh

    if Path(cuemesh.__file__).resolve() != sdk / "cuemesh/__init__.py":
        raise RuntimeError("expected the SDK from the tested checkout")
    data = json.load(sys.stdin.buffer)
    if not re.fullmatch(r"http://127\.0\.0\.1:[1-9][0-9]{0,4}", data["origin"]):
        raise ValueError("expected a loopback listener")
    client = cuemesh.CueMeshClient(data["origin"], timeout=20)

    def get(path, **query):
        # The SDK's token= convenience sends two headers. Mapped authentication
        # accepts one Bearer, so use the same SDK transport as ServiceGateway.
        body, _, _ = client._exchange(
            "GET", path, query=query, max_bytes=256 * 1024,
            extra_headers={"Authorization": "Bearer " + data["token"]},
        )
        return body

    me = get("/api/v1/accounts/me")
    agent, source = data["agent"], data["source"]
    page = get("/api/v1/contexts/search", scope="memory", clientId=agent, q=data["query"], limit=5)
    if page["retrieval"]["used"] != "provider":
        raise RuntimeError("search did not use the provider")
    ids = [item["reference"]["recordId"] for item in page["items"]]
    try:
        detail = get(f"/api/v1/contexts/{quote(agent, safe='')}/memory/records/{quote(source, safe='')}",
                     kind="memory")
    except cuemesh.CueMeshError as error:
        if error.status != 404:
            raise
        digest = None
    else:
        if detail["reference"]["recordId"] != source or detail["source"] != "memory.v1":
            raise RuntimeError("unexpected memory source")
        digest = sha256(detail["content"].encode()).hexdigest()
    return {"version": bpy.app.version_string, "python": sys.version.split()[0],
            "identity": [me["account_id"], me["tenant_id"], me["workspace_id"]],
            "found": source in ids, "digest": digest}


if __name__ == "__main__":
    sys.stdout.buffer.write(PREFIX + json.dumps(read_in_blender()).encode() + b"\n")
    sys.stdout.buffer.flush()
