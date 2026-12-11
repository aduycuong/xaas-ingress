// Email inboxes (milestone 44 of the app). Cloudflare Email Routing hands every email sent to `*@xaas.im` to this
// Worker (`email()` in index.ts). Here the address is looked up and the size checked; the email is put in the bucket
// (`tmp/files/<id>`) and the app (`/api/internal/email-inbox`, signed like the file API) saves it in the inbox's folder,
// then calls back `POST /internal/events/email`, which starts the inbox's `email.received` triggers.

import { emitConnectionEvent } from "./connection-events";
import type { Sql } from "./db";
import { signEnvelope } from "./file-api";
import type { Bindings } from "./runs";

/** Largest email Cloudflare Email Routing delivers, attachments included. */
export const MAX_EMAIL_BYTES = 25 * 1024 * 1024;

const DEFAULT_DOMAIN = "xaas.im";

/** What the Worker needs of a `ForwardableEmailMessage`. */
export type InboundEmail = { from: string; to: string; raw: ReadableStream<Uint8Array>; rawSize: number; setReject(reason: string): void };

/** The part before `@` of an inbox address (`Hoa-Don.K3F9@xaas.im` → `hoa-don.k3f9`), or null when it is on another domain. Pure. */
export function inboxLocalPart(address: string, domain: string): string | null {
  const match = address.trim().toLowerCase().match(/^<?([^@<>\s]+)@([^@<>\s]+?)>?$/);
  return match && match[2] === domain.toLowerCase() ? match[1] : null;
}

/**
 * Takes one email. An unknown address or a too large email is refused to the sending server (it tells the sender).
 * When the app cannot take it, this throws: Cloudflare then fails the delivery, and the sending server may try again.
 */
export async function receiveEmail(sql: Sql, env: Bindings, message: InboundEmail): Promise<"accepted" | "rejected"> {
  const local = inboxLocalPart(message.to, env.EMAIL_INBOX_DOMAIN?.trim() || DEFAULT_DOMAIN);
  const [inbox] = local ? await sql`select id from connections where provider = 'email-inbox' and external_id = ${local} and status <> 'error'` : [];
  if (!inbox) {
    message.setReject("No inbox has this address.");
    return "rejected";
  }
  if (message.rawSize > MAX_EMAIL_BYTES) {
    message.setReject("The email is larger than 25 MB.");
    return "rejected";
  }
  const appUrl = env.APP_URL?.trim().replace(/\/$/, "");
  const tokens = [env.INGRESS_API_TOKEN, env.INGRESS_API_TOKEN_NEXT].filter((token): token is string => Boolean(token));
  if (!env.FILES || !appUrl || !tokens.length) throw new Error("email inbox: FILES, APP_URL and INGRESS_API_TOKEN are needed");

  const uploadId = crypto.randomUUID();
  // R2 needs the length of what it stores: the email is read whole (25 MB at most).
  const body = await new Response(message.raw).arrayBuffer();
  await env.FILES.put(`tmp/files/${uploadId}`, body, { httpMetadata: { contentType: "message/rfc822" } });
  const envelope = JSON.stringify({ connectionId: inbox.id, uploadId, size: body.byteLength, envelopeFrom: message.from.slice(0, 500), rcptTo: message.to.slice(0, 500) });
  const timestamp = String(Math.floor(Date.now() / 1000));
  const response = await fetch(`${appUrl}/api/internal/email-inbox`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-xaas-timestamp": timestamp, "x-xaas-signature": await signEnvelope(tokens, timestamp, envelope) },
    body: envelope,
  });
  if (!response.ok) throw new Error(`email inbox: the app answered ${response.status}`);
  return "accepted";
}

/**
 * The app saved an email: start the `email.received` triggers of its inbox, once per `key` (`<inbox>:<email>`), like
 * any connection event. Returns the runs started.
 */
export async function emitInboxEmail(sql: Sql, env: Bindings, params: { connectionId: string; key: string; receivedAt: Date; data: Record<string, unknown> }): Promise<{ fired: number; duplicate: boolean }> {
  const [inbox] = await sql`select external_id from connections where id = ${params.connectionId}::uuid and provider = 'email-inbox'`;
  if (!inbox) return { fired: 0, duplicate: false };
  const result = await emitConnectionEvent(sql, env, { provider: "email-inbox", account: String(inbox.external_id), type: "email.received", key: params.key, role: "customer", data: params.data, raw: undefined }, params.receivedAt);
  return { fired: result.fired, duplicate: result.duplicate };
}
