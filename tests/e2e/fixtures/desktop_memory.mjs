// Run only the official Desktop client in Node. No transport overrides or Tauri shell.
import { createHash, generateKeyPairSync, sign } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

async function compile({ desktop, bundle }) {
  const entry = join(desktop, "src", "api", "cuemeshClient.ts");
  const esbuild = createRequire(entry)("esbuild");
  try {
    await esbuild.build({
      entryPoints: [entry], bundle: true, platform: "node", format: "esm",
      target: "node22", outfile: bundle, logLevel: "silent",
    });
    return {
      sha256: createHash("sha256").update(await readFile(entry)).digest("hex"),
      esbuild: esbuild.version, node: process.version,
    };
  } finally {
    esbuild.stop();
  }
}

// The issuer and all grants are disposable. Only the public key goes to the
// HTTP key endpoint. The parent exchanges credentials over anonymous pipes.
function issue({ issuer, subjects }) {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const kid = "fixture";
  const jwk = { ...publicKey.export({ format: "jwk" }), kid, alg: "ES256", use: "sig" };
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const iat = Math.floor(Date.now() / 1000);
  const tokens = {};
  for (const sub of subjects) {
    const data = encode({ alg: jwk.alg, typ: "JWT", kid }) + "." +
      encode({ iss: issuer, aud: "cuemesh", sub, iat, exp: iat + 900 });
    const signature = sign("sha256", Buffer.from(data), { key: privateKey, dsaEncoding: "ieee-p1363" });
    tokens[sub] = data + "." + signature.toString("base64url");
  }
  return { jwk, tokens };
}

async function invoke({ bundle, origin, token, operations }) {
  if (!/^http:\/\/127\.0\.0\.1:[0-9]+$/.test(origin)) throw Error("expected loopback");
  const { CueMeshClient } = await import(pathToFileURL(bundle));
  const desktop = new CueMeshClient(origin, origin, token);
  const replies = [];
  for (const op of operations) {
    try {
      const result = Object.hasOwn(op, "query")
        ? await desktop.recallPersonalMemory(op.query, op.agentId)
        : await desktop.updatePersonalMemory(op);
      replies.push(result);
    } catch (error) {
      const status = /CueMesh HTTP (\d{3})/.exec(error.message)?.[1];
      if (!status) throw Error("unexpected Desktop client error");
      replies.push({ httpError: Number(status) });
    }
  }
  return replies;
}

const input = [];
for await (const chunk of process.stdin) input.push(chunk);
const request = JSON.parse(Buffer.concat(input).toString("utf8"));
const action = { compile, issue, invoke }[process.argv[2]];
process.stdout.write(JSON.stringify(await action(request)));
