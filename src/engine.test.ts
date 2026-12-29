import assert from "node:assert/strict";
import { test } from "node:test";
import { signCall } from "./call";
import { EngineRefusal, startEngine, stopEngine, wakeRun } from "./engine";
import type { Bindings } from "./runs";

/** A runner that keeps the requests it gets and answers with `status`. */
function fakeRunner(status = 200) {
  const requests: { url: string; init: RequestInit }[] = [];
  const env = {
    CALLBACK_SIGNING_KEY: "key",
    RUNNER: {
      async fetch(url: string, init: RequestInit) {
        requests.push({ url, init });
        return Response.json({ ok: status < 400 }, { status });
      },
    },
  } as unknown as Bindings;
  return { env, requests };
}

test("the runner is asked with a signature for the engine", async () => {
  const { env, requests } = fakeRunner();
  await startEngine(env)("r1");
  await wakeRun(env, "r1", "callback-n-1");
  await stopEngine(env, "r1");
  assert.deepEqual(requests.map((one) => [one.url.split("/engine/")[1], one.init.body]), [["start", '{"runId":"r1"}'], ["event", '{"runId":"r1","type":"callback-n-1"}'], ["stop", '{"runId":"r1"}']]);
  const headers = new Headers(requests[0]!.init.headers);
  assert.equal(headers.get("x-xaas-signature"), await signCall("key", Number(headers.get("x-xaas-timestamp")), '{"runId":"r1"}', "run-engine"));
});

test("a 4xx is a refusal; a 429 or 5xx may pass", async () => {
  await assert.rejects(startEngine(fakeRunner(401).env)("r1"), EngineRefusal);
  for (const status of [429, 500, 503]) await assert.rejects(startEngine(fakeRunner(status).env)("r1"), (error) => !(error instanceof EngineRefusal));
});
