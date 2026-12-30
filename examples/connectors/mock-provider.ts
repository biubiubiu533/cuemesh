// Optional out-of-process TypeScript/Node mock connector provider implementing
// `cuemesh.connector-provider.v1` over loopback HTTP using only Node built-ins.
// Requires Node 24+ (native type stripping). Not required for Rust-only builds.

import http from "node:http";
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const CONTRACT_VERSION = "cuemesh.connector-provider.v1";
const SECRET = process.env.CONNECTOR_SIGNING_SECRET ?? "synthetic-webhook-signing-key";
const PORT = Number(process.env.PORT ?? "0");
const BINDING_REVISION = 3;

const FORBIDDEN_KEYS = new Set([
  "token",
  "accesstoken",
  "access_token",
  "refreshtoken",
  "refresh_token",
  "clientsecret",
  "client_secret",
  "apikey",
  "api_key",
  "authorization",
  "password",
  "secret",
  "privatekey",
  "private_key",
]);

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const catalog = JSON.parse(
  fs.readFileSync(path.join(__dirname, "catalog-fixture.json"), "utf8"),
);

interface Receipt {
  contract: string;
  provider: string;
  capability: string;
  catalogRevision: number;
  connectionId: string;
  idempotencyKey: string;
  receiptId: string;
  bindingRevision: number;
  status: "succeeded" | "denied" | "failed" | "revoked";
  payloadFingerprint: string;
  replayed: boolean;
  output?: Record<string, unknown>;
  error?: { code: string; message: string; retryable: boolean };
}

const receipts = new Map<string, Receipt>();
const events = new Map<string, string>();
const revokedConnections = new Set<string>();
let nextSeq = 1;

function sha256Hex(input: string): string {
  return crypto.createHash("sha256").update(input, "utf8").digest("hex");
}

function hmacSha256Hex(secret: string, message: string): string {
  return crypto.createHmac("sha256", secret).update(message, "utf8").digest("hex");
}

function canonicalStringify(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map(canonicalStringify).join(",")}]`;
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalStringify(obj[k])}`).join(",")}}`;
}

function hasForbiddenKey(value: unknown): boolean {
  if (value === null || typeof value !== "object") return false;
  if (Array.isArray(value)) return value.some(hasForbiddenKey);
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    if (FORBIDDEN_KEYS.has(k.toLowerCase())) return true;
    if (hasForbiddenKey(v)) return true;
  }
  return false;
}

function sendJson(res: http.ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json",
    "content-length": Buffer.byteLength(payload),
  });
  res.end(payload);
}

function readJson(req: http.IncomingMessage): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      try {
        const raw = Buffer.concat(chunks).toString("utf8");
        resolve(raw ? JSON.parse(raw) : {});
      } catch (err) {
        reject(err);
      }
    });
    req.on("error", reject);
  });
}

const server = http.createServer(async (req, res) => {
  try {
    if (req.method === "GET" && req.url === "/v1/catalog") {
      sendJson(res, 200, catalog);
      return;
    }

    if (req.method === "POST" && req.url === "/v1/revoke") {
      const body = await readJson(req);
      const connectionId = String(body.connectionId ?? "");
      if (!connectionId) {
        sendJson(res, 400, { code: "invalid_envelope", message: "missing connectionId", retryable: false });
        return;
      }
      revokedConnections.add(connectionId);
      sendJson(res, 200, { revoked: true, connectionId });
      return;
    }

    if (req.method === "POST" && req.url === "/v1/invoke") {
      const body = await readJson(req);
      if (body.contract !== CONTRACT_VERSION) {
        sendJson(res, 400, { code: "contract_mismatch", message: "unsupported contract version", retryable: false });
        return;
      }
      if (hasForbiddenKey(body)) {
        sendJson(res, 400, { code: "secret_forbidden", message: "raw credential field rejected", retryable: false });
        return;
      }

      const connectionId = String(body.connectionId ?? "");
      const capability = String(body.capability ?? "");
      const idempotencyKey = String(body.idempotencyKey ?? "");
      const credentialRef = String(body.credentialRef ?? "");
      const catalogRevision = Number(body.catalogRevision ?? 0);
      const provider = String(body.provider ?? "");
      const input = (body.input ?? {}) as Record<string, unknown>;

      const fingerprint = sha256Hex(
        canonicalStringify({
          provider,
          capability,
          catalogRevision,
          connectionId,
          input,
        }),
      );

      if (revokedConnections.has(connectionId)) {
        sendJson(res, 403, {
          contract: CONTRACT_VERSION,
          provider,
          capability,
          catalogRevision,
          connectionId,
          idempotencyKey,
          receiptId: `rcpt-revoked-${nextSeq++}`,
          bindingRevision: BINDING_REVISION,
          status: "revoked",
          payloadFingerprint: fingerprint,
          replayed: false,
          error: {
            code: "connection_revoked",
            message: "connection has been revoked",
            retryable: false,
          },
        });
        return;
      }

      if (credentialRef === "vault:expired-synthetic") {
        sendJson(res, 401, {
          contract: CONTRACT_VERSION,
          provider,
          capability,
          catalogRevision,
          connectionId,
          idempotencyKey,
          receiptId: `rcpt-expired-${nextSeq++}`,
          bindingRevision: BINDING_REVISION,
          status: "failed",
          payloadFingerprint: fingerprint,
          replayed: false,
          error: {
            code: "credential_expired",
            message: "[redacted: synthetic credential expired]",
            retryable: false,
          },
        });
        return;
      }

      const key = `${connectionId}\0${capability}\0${idempotencyKey}`;
      const existing = receipts.get(key);
      if (existing) {
        if (existing.payloadFingerprint !== fingerprint) {
          sendJson(res, 409, {
            code: "idempotency_conflict",
            message: "idempotency key reused with different payload",
            retryable: false,
          });
          return;
        }
        sendJson(res, 200, { ...existing, replayed: true });
        return;
      }

      const receipt: Receipt = {
        contract: CONTRACT_VERSION,
        provider,
        capability,
        catalogRevision,
        connectionId,
        idempotencyKey,
        receiptId: `rcpt-${nextSeq++}`,
        bindingRevision: BINDING_REVISION,
        status: "succeeded",
        payloadFingerprint: fingerprint,
        replayed: false,
        output: {
          items: [{ id: "pr-1", title: "Synthetic fixture item" }],
        },
      };
      receipts.set(key, receipt);
      sendJson(res, 200, receipt);
      return;
    }

    if (req.method === "POST" && req.url === "/v1/events") {
      const body = await readJson(req);
      if (body.contract !== CONTRACT_VERSION) {
        sendJson(res, 400, { code: "contract_mismatch", message: "unsupported contract version", retryable: false });
        return;
      }
      const connectionId = String(body.connectionId ?? "");
      if (revokedConnections.has(connectionId)) {
        sendJson(res, 403, { code: "connection_revoked", message: "connection has been revoked", retryable: false });
        return;
      }
      const provider = String(body.provider ?? "");
      const eventId = String(body.eventId ?? "");
      const timestamp = Number(body.timestamp ?? 0);
      const signature = String(body.signature ?? "");
      const payloadDigest = sha256Hex(canonicalStringify(body.payload ?? {}));
      const expected = `v1,${hmacSha256Hex(SECRET, `${provider}.${connectionId}.${eventId}.${timestamp}.${payloadDigest}`)}`;
      if (signature !== expected) {
        sendJson(res, 401, { code: "signature_invalid", message: "signature mismatch", retryable: false });
        return;
      }
      const dedupeKey = `${connectionId}\0${sha256Hex(eventId)}`;
      const existing = events.get(dedupeKey);
      if (existing) {
        if (existing !== payloadDigest) {
          sendJson(res, 409, { code: "idempotency_conflict", message: "event id reused with different payload", retryable: false });
          return;
        }
        sendJson(res, 200, { status: "duplicate" });
        return;
      }
      events.set(dedupeKey, payloadDigest);
      sendJson(res, 200, { status: "accepted" });
      return;
    }

    sendJson(res, 404, { code: "not_found", message: "unknown endpoint", retryable: false });
  } catch {
    sendJson(res, 400, { code: "invalid_envelope", message: "malformed JSON request", retryable: false });
  }
});

server.listen(PORT, "127.0.0.1", () => {
  const addr = server.address();
  if (addr && typeof addr === "object") {
    process.stdout.write(`LISTENING http://127.0.0.1:${addr.port}\n`);
  }
});
