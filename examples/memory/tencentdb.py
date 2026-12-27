"""TencentDB Agent Memory, MemoryCore v3 data plane on literal loopback.

One explicit fact occupies one opaque session. Only the bridge constructs the
provider identity. Search is a candidate-ID lookup, never a source of text.
"""
from contextlib import closing
from http.client import HTTPConnection
import json
import re
from time import monotonic


_MAX_REPLY = 512 * 1024


class TencentDB:
    def __init__(self, port, service, team, token):
        if (type(port) is not int or not 1 <= port <= 65535
                or not all(isinstance(x, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", x)
                           for x in (service, team))
                or not token or not token.isascii() or not token.isprintable()):
            raise ValueError("invalid MemoryCore configuration")
        self.port, self.team = port, team
        self._deadline = 0
        self._headers = {"Authorization": "Bearer " + token, "x-tdai-service-id": service,
                         "Content-Type": "application/json"}

    def _post(self, operation, body):
        # No environment proxy, redirects, request retries or caller-provided URLs.
        remaining = self._deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("MemoryCore operation timed out")
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=min(remaining, 4))) as client:
            client.request("POST", "/v3/conversation/" + operation,
                           json.dumps(body, ensure_ascii=False).encode(), self._headers)
            reply = client.getresponse()
            raw = reply.read(_MAX_REPLY + 1)
            if len(raw) > _MAX_REPLY:
                raise RuntimeError("oversized MemoryCore response")
            message = json.loads(raw)
            if operation == "count":
                # A permissive v3 server silently maps missing IDs to a default
                # tenant. Refuse it before sending any text or reserving a write.
                detail = message.get("message", "")
                if (reply.status != 422 or message.get("code") != 422
                        or not isinstance(detail, str)
                        or "strict isolation" not in detail.lower()
                        or not all(field in detail for field in ("team_id", "agent_id", "user_id"))):
                    raise RuntimeError("MemoryCore strict isolation is required")
                return
            if (reply.status != 200 or type(message.get("code")) is not int
                    or message["code"] != 0 or not isinstance(message.get("data"), dict)):
                raise RuntimeError("MemoryCore request failed")
            return message["data"]

    def verify_isolation(self):
        # The bridge serializes operations. A search and all of its exact
        # lookups share one budget inside CueMesh's 15-second deadline.
        self._deadline = monotonic() + 12
        self._post("count", {})

    def _identity(self, scope):
        if not re.fullmatch("[0-9a-f]{64}", scope):
            raise ValueError("invalid namespace")
        # Use separate agent identities too. The provider can aggregate higher
        # layers by team + agent even when L0 is also partitioned by user.
        return {"team_id": self.team, "agent_id": scope, "user_id": scope}

    def write(self, scope, source, text):
        data = self._post("add", dict(self._identity(scope), session_id=source,
                                      messages=[{"role": "user", "content": text}]))
        ids = data.get("accepted_ids")
        if (type(data.get("total_count")) is not int or data["total_count"] != 1
                or not isinstance(ids, list) or len(ids) != 1
                or not isinstance(ids[0], str) or not ids[0]):
            raise RuntimeError("unverified MemoryCore write")
        return ids[0]

    def search(self, scope, query, limit):
        data = self._post("search", dict(self._identity(scope), query=query, limit=limit))
        rows = data["messages"]
        if not isinstance(rows, list) or len(rows) > limit:
            raise RuntimeError("invalid MemoryCore search")
        # Search hits do not always echo isolation fields. The scoped receipt
        # lookup and exact query below must both succeed to release a result.
        return [row["id"] for row in rows]

    def read(self, scope, source, key):
        expected = dict(self._identity(scope), session_id=source)
        data = self._post("query", dict(expected, limit=2))
        if type(data.get("total")) is not int or not isinstance(data.get("messages"), list):
            raise RuntimeError("invalid MemoryCore query")
        if data["total"] == 0 and data["messages"] == []:
            return None
        (row,) = data["messages"]
        if (data.get("total") != 1 or row.get("id") != key or row.get("role") != "user"
                or not isinstance(row.get("content"), str)
                or any(row.get(k) != value for k, value in expected.items())):
            raise RuntimeError("unverified MemoryCore record")
        return row["content"]

    def forget(self, scope, key):
        # session_id on this endpoint is a whole-session delete selector.
        data = self._post("delete", dict(self._identity(scope), message_ids=[key]))
        if type(data.get("deleted_count")) is not int or data["deleted_count"] != 1:
            raise RuntimeError("unverified MemoryCore deletion")
