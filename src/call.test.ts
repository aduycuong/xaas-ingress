import assert from "node:assert/strict";
import { test } from "node:test";
import { callAnswer, isKeyTaken, parseIdempotencyKey, runCall, signCall } from "./call";
import type { Bindings } from "./runs";

const run = { runId: "r1", no: 7, statusUrl: "https://i/api/t/runs/r1" };

test("the answer says how the run ended", () => {
  assert.deepEqual(callAnswer(run, { status: "succeeded", output: { a: 1 }, error: null }), { status: 200, body: { ...run, status: "succeeded", output: { a: 1 }, error: null } });
  assert.deepEqual(callAnswer(run, { status: "failed", output: null, error: { code: "X", message: "no" } }), { status: 422, body: { ...run, status: "failed", output: null, error: { code: "X", message: "no" } } });
  assert.equal(callAnswer(run, { status: "failed", output: null, error: { code: "CALL_TIMEOUT", message: "late" } }).status, 504);
  assert.equal(callAnswer(run, { status: "cancelled", output: null, error: { code: "CANCELLED", message: "" } }).status, 422);
  assert.equal(callAnswer(run, { status: "running", output: null, error: null }).status, 202);
  assert.equal(callAnswer(run, null).status, 502);
});

test("an idempotency key is 1 to 200 visible characters, or absent", () => {
  assert.deepEqual(parseIdempotencyKey(undefined), { ok: true, key: null });
  assert.deepEqual(parseIdempotencyKey(" order-1 "), { ok: true, key: "order-1" });
  assert.deepEqual(parseIdempotencyKey(""), { ok: false });
  assert.deepEqual(parseIdempotencyKey("a b"), { ok: false });
  assert.deepEqual(parseIdempotencyKey("x".repeat(201)), { ok: false });
});

test("only the unique index of the key counts as a taken key", () => {
  assert.equal(isKeyTaken({ code: "23505", constraint: "runs_trigger_id_idempotency_key_idx" }), true);
  assert.equal(isKeyTaken({ code: "23505", constraint: "runs_workspace_id_no_idx" }), false);
  assert.equal(isKeyTaken(new Error("x")), false);
});

test("the runner gets a signed request with the time left", async () => {
  let seen: Request | null = null;
  const RUNNER = {
    fetch: async (url: string, init: RequestInit) => {
      seen = new Request(url, init);
      return Response.json({ status: "succeeded", output: 1, error: null });
    },
  };
  const env = { RUNNER, CALLBACK_SIGNING_KEY: "key" } as unknown as Bindings;
  assert.deepEqual(await runCall(env, "r1", 20_000), { status: "succeeded", output: 1, error: null });
  const request = seen as unknown as Request;
  const body = await request.text();
  assert.deepEqual(JSON.parse(body), { runId: "r1", budgetMs: 19_000 });
  assert.equal(request.headers.get("x-xaas-signature"), await signCall("key", Number(request.headers.get("x-xaas-timestamp")), body));
  const broken = { RUNNER: { fetch: async () => new Response("", { status: 500 }) }, CALLBACK_SIGNING_KEY: "key" } as unknown as Bindings;
  assert.equal(await runCall(broken, "r1", 20_000), null);
});
