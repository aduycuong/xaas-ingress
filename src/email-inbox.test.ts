import assert from "node:assert/strict";
import { test } from "node:test";
import { inboxLocalPart, receiveEmail } from "./email-inbox";
import type { Sql } from "./db";
import type { Bindings } from "./runs";

test("an inbox address is read on the inbox domain only, without case", () => {
  assert.equal(inboxLocalPart("Hoa-Don.K3F9X2AB@Xaas.IM", "xaas.im"), "hoa-don.k3f9x2ab");
  assert.equal(inboxLocalPart("<a.b@xaas.im>", "xaas.im"), "a.b");
  assert.equal(inboxLocalPart("a@in.xaas.im", "xaas.im"), null);
  assert.equal(inboxLocalPart("not an address", "xaas.im"), null);
});

/** A database that knows one inbox, `known.12345678`. */
const sql = (async (strings: TemplateStringsArray, ...values: unknown[]) => (values.includes("known.12345678") ? [{ id: "00000000-0000-4000-8000-000000000001" }] : [])) as unknown as Sql;
const message = (to: string, rawSize = 10) => {
  const rejected: string[] = [];
  return { rejected, email: { from: "a@b.c", to, raw: new Response("Subject: hi\r\n\r\nhello").body!, rawSize, setReject: (reason: string) => rejected.push(reason) } };
};

test("an unknown address or a large email is refused before anything is stored", async () => {
  const env = {} as Bindings;
  const unknown = message("nobody.00000000@xaas.im");
  assert.equal(await receiveEmail(sql, env, unknown.email), "rejected");
  assert.match(unknown.rejected[0], /No inbox/);
  const large = message("known.12345678@xaas.im", 26 * 1024 * 1024);
  assert.equal(await receiveEmail(sql, env, large.email), "rejected");
  assert.match(large.rejected[0], /25 MB/);
});

test("a known inbox stores the email and hands it to the app, signed", async () => {
  const stored: string[] = [];
  const env = { APP_URL: "https://app.example", INGRESS_API_TOKEN: "t".repeat(32), FILES: { put: async (key: string) => void stored.push(key) } } as unknown as Bindings;
  const realFetch = globalThis.fetch;
  const calls: { url: string; headers: Headers; body: string }[] = [];
  globalThis.fetch = (async (url: string, init: RequestInit) => {
    calls.push({ url, headers: new Headers(init.headers), body: String(init.body) });
    return Response.json({ status: "done" });
  }) as typeof fetch;
  try {
    const { email } = message("known.12345678@xaas.im");
    assert.equal(await receiveEmail(sql, env, email), "accepted");
  } finally {
    globalThis.fetch = realFetch;
  }
  assert.match(stored[0], /^tmp\/files\/[0-9a-f-]{36}$/);
  assert.equal(calls[0].url, "https://app.example/api/internal/email-inbox");
  assert.match(calls[0].headers.get("x-xaas-signature") ?? "", /^sha256=/);
  const body = JSON.parse(calls[0].body);
  assert.equal(body.connectionId, "00000000-0000-4000-8000-000000000001");
  assert.equal(`tmp/files/${body.uploadId}`, stored[0]);
});
