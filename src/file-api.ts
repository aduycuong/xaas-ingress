// The file API (milestone 24 of the app): external apps list, read and upload workspace files with the key of an
// authentication. The ingress checks the key (bearer or HMAC, as for triggers) and the rate limit of the authentication
// (shared with its trigger calls), records the call, and passes it to the app, which checks the folders the
// authentication may reach and does the work (signed URLs: the bytes never pass here).
//   GET  /v1/folders[/<folder>]            list a folder
//   GET  /v1/files/<path>                  a file and a signed URL to read it
//   POST /v1/files/<path>                  start an upload (signed PUT)
//   POST /v1/uploads/<upload id>/complete  keep an upload

import { decryptSecret, signBody } from "./crypto";
import { callsLastMinute, touchSecret } from "./fire";
import type { Bindings, Sql } from "./runs";
import { checkKeyAuth, KEY_ID, type KeyMethod } from "./webhook";

/** Largest request body accepted (a JSON object: the bytes of a file go to the signed URL, never here). */
const MAX_BODY_BYTES = 256 * 1024;

/** What the ingress signs before the timestamp and the envelope, as the app checks it (`lib/file-api/constants.ts`). */
const PURPOSE = "file-api";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** The key id a call names: the part before the dot of a bearer token, or `X-Xaas-Key-Id` of an HMAC call. */
export function keyIdOf(headers: Headers): string | null {
  const authorization = headers.get("authorization");
  if (authorization !== null) return /^Bearer\s+(xa_[a-z0-9]{6})\./.exec(authorization.trim())?.[1] ?? null;
  const keyId = headers.get("x-xaas-key-id")?.trim() ?? "";
  return KEY_ID.test(keyId) ? keyId : null;
}

/**
 * `X-Xaas-Signature` of an envelope for the app: one `sha256=<hex>` of `file-api.<timestamp>.<envelope>` per token
 * (INGRESS_API_TOKEN, and INGRESS_API_TOKEN_NEXT while rotating), comma separated. Same format as the app's
 * `lib/file-api/utils/verify-ingress-signature.ts`: change both together.
 */
export async function signEnvelope(tokens: string[], timestamp: string, envelope: string): Promise<string> {
  return (await Promise.all(tokens.map((token) => signBody(token, `${PURPOSE}.${timestamp}.${envelope}`)))).join(",");
}

type KeyRow = { key_id: string; secret: string; authentication_id: string; workspace_id: string; methods: KeyMethod[]; rate_limit_per_minute: number | null };

const json = (body: Record<string, unknown>, status: number) => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

/** Records a call that passed authentication: served ones count against the rate limit and show in Calls · 24h. Never throws. */
async function recordCall(sql: Sql, key: KeyRow, method: string, path: string, outcome: "served" | "rate_limited", status: number, fileAccessId: string | null = null): Promise<void> {
  try {
    await sql`
      insert into file_api_calls (workspace_id, authentication_id, key_id, method, path, outcome, status_code, file_access_id)
      values (${key.workspace_id}::uuid, ${key.authentication_id}::uuid, ${key.key_id}, ${method}, ${path.slice(0, 500)}, ${outcome}, ${status}, ${fileAccessId}::uuid)`;
  } catch (error) {
    console.warn("[ingress] could not record a file API call", error);
  }
}

/** One call of the file API: check the key and rate limit, pass it to the app, answer with what the app answered. */
export async function handleFileApi(sql: Sql, env: Bindings, request: Request): Promise<Response> {
  const method = request.method.toUpperCase();
  if (method !== "GET" && method !== "POST") return json({ error: "method_not_allowed", message: "Use GET or POST." }, 405);
  const url = new URL(request.url);
  const rawBody = method === "POST" ? await request.text() : "";
  if (rawBody.length > MAX_BODY_BYTES) return json({ error: "payload_too_large", message: "Send the file to the signed upload URL, not here." }, 413);

  // Who calls: the key it names, its authentication, and a signature or token that matches its secret.
  const keyId = keyIdOf(request.headers);
  if (!keyId) return json({ error: "missing_auth", message: "Send Authorization: Bearer <key>, or sign the call (X-Xaas-Key-Id, X-Xaas-Timestamp, X-Xaas-Signature)." }, 401);
  const [key] = (await sql`
    select s.key_id, s.secret, a.id as authentication_id, a.workspace_id, a.methods, a.rate_limit_per_minute
    from authentication_secrets s join authentications a on a.id = s.authentication_id
    where s.key_id = ${keyId} and s.revoked_at is null`) as KeyRow[];
  if (!key || key.methods.includes("none")) return json({ error: "invalid_signature", message: "This key is not valid." }, 401);
  const { problem } = await checkKeyAuth({
    methods: key.methods,
    secretOf: async (id) => {
      if (id !== key.key_id || !env.TRIGGERS_ENCRYPTION_KEY) return null;
      return decryptSecret(key.secret, env.TRIGGERS_ENCRYPTION_KEY).catch(() => null);
    },
    method,
    path: url.pathname,
    rawBody,
    headers: request.headers,
  });
  if (problem) return json({ error: problem, message: problem === "stale_signature" ? "X-Xaas-Timestamp is more than 5 minutes away." : "This key or signature is not valid." }, 401);
  await touchSecret(sql, key.key_id);

  // The rate limit of the authentication, shared with the triggers that use it.
  if (key.rate_limit_per_minute && (await callsLastMinute(sql, key.authentication_id)) >= key.rate_limit_per_minute) {
    await recordCall(sql, key, method, url.pathname, "rate_limited", 429);
    return json({ error: "rate_limited", message: `Over ${key.rate_limit_per_minute} calls a minute for this key (its triggers and files together).` }, 429);
  }

  let body: unknown = null;
  if (rawBody.trim()) {
    try {
      body = JSON.parse(rawBody);
    } catch {
      await recordCall(sql, key, method, url.pathname, "served", 400);
      return json({ error: "invalid_json", message: "The body is not JSON." }, 400);
    }
  }

  const appUrl = env.APP_URL?.trim().replace(/\/$/, "");
  const tokens = [env.INGRESS_API_TOKEN, env.INGRESS_API_TOKEN_NEXT].filter((token): token is string => Boolean(token));
  if (!appUrl || !tokens.length) return json({ error: "file_api_not_configured", message: "The file API is not set up on this server." }, 503);
  const envelope = JSON.stringify({ authenticationId: key.authentication_id, workspaceId: key.workspace_id, method, path: url.pathname, query: url.search.slice(1), body });
  const timestamp = String(Math.floor(Date.now() / 1000));

  let status = 502;
  let fileAccessId: string | null = null;
  let answer = JSON.stringify({ error: "app_unavailable", message: "Files could not be reached. Try again." });
  try {
    const response = await fetch(`${appUrl}/api/internal/file-api`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-xaas-timestamp": timestamp, "x-xaas-signature": await signEnvelope(tokens, timestamp, envelope) },
      body: envelope,
    });
    const text = await response.text();
    // Only JSON answers of the app pass; anything else (a proxy's error page) reads as unavailable.
    if ((response.headers.get("content-type") ?? "").includes("application/json")) {
      status = response.status;
      answer = text;
      // The file access that allowed the call, for its Calls · 24h (the app names it).
      const allowedBy = response.headers.get("x-xaas-file-access-id") ?? "";
      fileAccessId = UUID.test(allowedBy) ? allowedBy : null;
    } else {
      console.warn(`[ingress] file API: the app answered ${response.status} without JSON`);
    }
  } catch (error) {
    console.warn("[ingress] file API: the app could not be reached", error);
  }
  await recordCall(sql, key, method, url.pathname, "served", status, fileAccessId);
  return new Response(answer, { status, headers: { "content-type": "application/json" } });
}
