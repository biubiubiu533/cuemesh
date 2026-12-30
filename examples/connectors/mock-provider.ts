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

const ALLOWED_INVOCATION_KEYS = new Set([
  "contract",
  "provider",
  "capability",
  "catalogRevision",
  "connectionId",
  "idempotencyKey",
  "credentialRef",
  "input",
]);

const MAX_ID_BYTES = 64;
const MAX_LABEL_BYTES = 128;
const CREDENTIAL_REF_RE = /^(?:vault|env|ref):\S+$/;
const RAW_SECRET_RE =
  /(?:^|[^a-z0-9_-])(?:ghp_|gho_|ghu_|ghs_|ghr_|github_pat_|sk-|xoxb-|xoxp-)[a-z0-9_-]{8,}|(?:^|[^a-z0-9_-])(?:bearer|basic)\s+\S+|(?:^|[^a-z0-9_-])eyj[a-z0-9_-]{8,}\.eyj[a-z0-9_-]{8,}/i;

const NUMBER_LITERAL = Symbol("numberLiteral");
interface RawNumber {
  [NUMBER_LITERAL]: string;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === "object" &&
    !Array.isArray(value) &&
    !(NUMBER_LITERAL in value)
  );
}

function isValidLabel(value: unknown, maxBytes = MAX_LABEL_BYTES): value is string {
  if (typeof value !== "string") return false;
  if (value.trim().length === 0) return false;
  if (Buffer.byteLength(value, "utf8") > maxBytes) return false;
  return !/[\u0000-\u001f\u007f]/.test(value);
}

function isValidCapability(provider: string, capability: string): boolean {
  if (Buffer.byteLength(capability, "utf8") > MAX_ID_BYTES) return false;
  const prefix = `${provider}/`;
  if (!capability.startsWith(prefix)) return false;
  const suffix = capability.slice(prefix.length);
  return suffix.length > 0 && !suffix.includes("/");
}

function isCatalogAdvertised(
  provider: string,
  catalogRevision: number,
  capability: string,
): boolean {
  if (catalog.provider !== provider || catalog.revision !== catalogRevision) {
    return false;
  }
  return Array.isArray(catalog.capabilities) &&
    catalog.capabilities.some(
      (cap: { id?: string; available?: boolean }) =>
        cap.id === capability && cap.available === true,
    );
}

function hasValidInvocationEnvelope(body: Record<string, unknown>): {
  ok: true;
  provider: string;
  capability: string;
  catalogRevision: number;
  connectionId: string;
  idempotencyKey: string;
  credentialRef: string | undefined;
  input: Record<string, unknown>;
} | { ok: false; code: string; message: string } {
  for (const key of Object.keys(body)) {
    if (!ALLOWED_INVOCATION_KEYS.has(key)) {
      return { ok: false, code: "invalid_envelope", message: `unknown field: ${key}` };
    }
  }
  if (!isValidLabel(body.provider, MAX_ID_BYTES)) {
    return { ok: false, code: "invalid_envelope", message: "invalid provider" };
  }
  if (!isValidLabel(body.capability, MAX_ID_BYTES) || !isValidCapability(body.provider, body.capability)) {
    return { ok: false, code: "invalid_envelope", message: "invalid capability" };
  }
  const rev =
    typeof body.catalogRevision === "number"
      ? body.catalogRevision
      : (isPlainObject(body.catalogRevision) ? NaN :
        (body.catalogRevision && typeof body.catalogRevision === "object" && NUMBER_LITERAL in body.catalogRevision
          ? Number((body.catalogRevision as RawNumber)[NUMBER_LITERAL])
          : NaN));
  if (!Number.isInteger(rev) || rev <= 0) {
    return { ok: false, code: "invalid_envelope", message: "invalid catalogRevision" };
  }
  if (!isValidLabel(body.connectionId)) {
    return { ok: false, code: "invalid_envelope", message: "invalid connectionId" };
  }
  if (!isValidLabel(body.idempotencyKey)) {
    return { ok: false, code: "invalid_envelope", message: "invalid idempotencyKey" };
  }
  let credentialRef: string | undefined;
  if (body.credentialRef !== undefined) {
    if (
      !isValidLabel(body.credentialRef) ||
      !CREDENTIAL_REF_RE.test(body.credentialRef) ||
      RAW_SECRET_RE.test(body.credentialRef)
    ) {
      return { ok: false, code: "invalid_envelope", message: "invalid credentialRef" };
    }
    credentialRef = body.credentialRef;
  }
  if (!isPlainObject(body.input)) {
    return { ok: false, code: "invalid_envelope", message: "input must be a JSON object" };
  }
  return {
    ok: true,
    provider: body.provider,
    capability: body.capability,
    catalogRevision: rev,
    connectionId: body.connectionId,
    idempotencyKey: body.idempotencyKey,
    credentialRef,
    input: body.input,
  };
}

function canonicalStringify(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (NUMBER_LITERAL in value) {
    return (value as RawNumber)[NUMBER_LITERAL];
  }
  if (Array.isArray(value)) {
    return `[${value.map(canonicalStringify).join(",")}]`;
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalStringify(obj[k])}`).join(",")}}`;
}

function unwrapRawNumbers(value: unknown): unknown {
  if (value === null || typeof value !== "object") return value;
  if (NUMBER_LITERAL in value) {
    return Number((value as RawNumber)[NUMBER_LITERAL]);
  }
  if (Array.isArray(value)) return value.map(unwrapRawNumbers);
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    out[k] = unwrapRawNumbers(v);
  }
  return out;
}

function hasForbiddenKey(value: unknown): boolean {
  if (value === null || typeof value !== "object") return false;
  if (NUMBER_LITERAL in value) return false;
  if (Array.isArray(value)) return value.some(hasForbiddenKey);
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    if (FORBIDDEN_KEYS.has(k.toLowerCase())) return true;
    if (typeof v === "string" && RAW_SECRET_RE.test(v)) return true;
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
        if (!raw) {
          resolve({});
          return;
        }
        const parsed = JSON.parse(raw, (_key: string, value: unknown, context?: { source?: string }) => {
          if (typeof value === "number" && typeof context?.source === "string") {
            return { [NUMBER_LITERAL]: context.source } as RawNumber;
          }
          return value;
        });
        if (!isPlainObject(parsed)) {
          reject(new Error("top-level JSON must be an object"));
          return;
        }
        resolve(parsed);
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
      const validated = hasValidInvocationEnvelope(body);
      if (!validated.ok) {
        sendJson(res, 400, { code: validated.code, message: validated.message, retryable: false });
        return;
      }

      const {
        provider,
        capability,
        catalogRevision,
        connectionId,
        idempotencyKey,
        credentialRef,
        input,
      } = validated;

      if (!isCatalogAdvertised(provider, catalogRevision, capability)) {
        sendJson(res, 400, {
          code: "capability_unavailable",
          message: "provider, revision, or capability not advertised in catalog",
          retryable: false,
        });
        return;
      }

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
      const eventType = String(body.eventType ?? "");
      const rawTimestamp = unwrapRawNumbers(body.timestamp ?? 0);
      const timestamp = Number(rawTimestamp);
      const signature = String(body.signature ?? "");
      const payloadDigest = sha256Hex(canonicalStringify(body.payload ?? {}));
      const signingMessage = JSON.stringify([
        provider,
        connectionId,
        eventId,
        eventType,
        timestamp,
        payloadDigest,
      ]);
      const expected = `v1,${hmacSha256Hex(SECRET, signingMessage)}`;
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
