import assert from "node:assert/strict";
import { test } from "node:test";
import { callbackUrl } from "./callback-url";
import { bodyBytes, handleCallback, MAX_CALLBACK_BYTES } from "./callbacks";
import type { Sql } from "./db";
import type { Bindings } from "./runs";

const nodeRunId = "0193a7c2-0000-7000-8000-000000000001";

test("bodyBytes counts UTF-8 bytes, not characters", () => {
  assert.equal(bodyBytes("abc"), 3);
  assert.equal(bodyBytes("Việt"), 6);
  assert.equal(bodyBytes("한국"), 6);
});

test("a callback body over MAX_CALLBACK_BYTES in UTF-8 is refused with 413, even with fewer characters", async () => {
  const exp = Math.floor(Date.now() / 1000) + 600;
  const sig = new URL(await callbackUrl("https://ingress.example", "key-1", nodeRunId, 1, exp)).searchParams.get("sig") ?? "";
  // The database is not reached before the size check.
  const sql = (() => {
    throw new Error("no database in this test");
  }) as unknown as Sql;
  const env = { CALLBACK_SIGNING_KEY: "key-1" } as unknown as Bindings;
  const body = JSON.stringify({ output: { text: "ệ".repeat(Math.ceil(MAX_CALLBACK_BYTES / 3)) } });
  assert.ok(body.length < MAX_CALLBACK_BYTES);
  const answer = await handleCallback(sql, env, { nodeRunId, attempt: 1, exp, sig, body, contentType: "application/json", headers: new Headers() });
  assert.deepEqual(answer, { status: 413, body: { error: "payload_too_large" } });
});
