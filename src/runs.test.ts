import assert from "node:assert/strict";
import { test } from "node:test";
import { deliverToEngine, EngineTimeout, withTimeout, type Engine } from "./runs";

const never = () => new Promise<never>(() => undefined);

/** An engine whose calls answer from the lists, one per call; "hang" never answers. */
function fakeEngine(triggers: (string | Error | "hang")[], finds: (string | null | "hang")[] = []) {
  const calls: string[] = [];
  const engine: Engine = {
    async trigger(runId) {
      calls.push(`trigger ${runId}`);
      const next = triggers.shift();
      if (next === "hang") return never();
      if (next instanceof Error) throw next;
      return next ?? `wfr_${runId}`;
    },
    async find(runId) {
      calls.push(`find ${runId}`);
      const next = finds.shift();
      if (next === "hang") return never();
      return next ?? null;
    },
  };
  return { engine, calls };
}

test("withTimeout answers like the promise, or with EngineTimeout when it hangs", async () => {
  assert.equal(await withTimeout(Promise.resolve(1), 50), 1);
  await assert.rejects(withTimeout(never(), 10), EngineTimeout);
});

test("a run Upstash takes at once is handed with its engine run id", async () => {
  const { engine, calls } = fakeEngine(["wfr_r1"]);
  assert.deepEqual(await deliverToEngine(engine, "r1", { timeoutMs: 20 }), { kind: "handed", engineRunId: "wfr_r1" });
  assert.deepEqual(calls, ["trigger r1"]);
});

test("a refusal of Upstash is final: no second call", async () => {
  const refused = new Error("401");
  const { engine, calls } = fakeEngine([refused, "wfr_r1"]);
  assert.deepEqual(await deliverToEngine(engine, "r1", { timeoutMs: 20 }), { kind: "failed", error: refused });
  assert.deepEqual(calls, ["trigger r1"]);
});

test("after a call that hangs, the run is looked up first and not started twice when it arrived", async () => {
  const { engine, calls } = fakeEngine(["hang"], ["wfr_r1"]);
  assert.deepEqual(await deliverToEngine(engine, "r1", { timeoutMs: 20 }), { kind: "handed", engineRunId: "wfr_r1" });
  assert.deepEqual(calls, ["trigger r1", "find r1"]);
});

test("after a call that hangs, a run Upstash does not have is started again", async () => {
  const { engine, calls } = fakeEngine(["hang", "wfr_r1"], [null]);
  assert.deepEqual(await deliverToEngine(engine, "r1", { timeoutMs: 20 }), { kind: "handed", engineRunId: "wfr_r1" });
  assert.deepEqual(calls, ["trigger r1", "find r1", "trigger r1"]);
});

test("when every call hangs the outcome is unknown, never failed: the run may have reached Upstash", async () => {
  const { engine } = fakeEngine(["hang", "hang"], [null]);
  const outcome = await deliverToEngine(engine, "r1", { timeoutMs: 20 });
  assert.equal(outcome.kind, "unknown");
});

test("the stranded sweep looks the run up before starting it", async () => {
  const found = fakeEngine([], ["wfr_r1"]);
  assert.deepEqual(await deliverToEngine(found.engine, "r1", { timeoutMs: 20, lookFirst: true }), { kind: "handed", engineRunId: "wfr_r1" });
  assert.deepEqual(found.calls, ["find r1"]);

  const missing = fakeEngine(["wfr_r1"], [null]);
  assert.deepEqual(await deliverToEngine(missing.engine, "r1", { timeoutMs: 20, lookFirst: true }), { kind: "handed", engineRunId: "wfr_r1" });
  assert.deepEqual(missing.calls, ["find r1", "trigger r1"]);
});
