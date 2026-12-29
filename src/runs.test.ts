import assert from "node:assert/strict";
import { test } from "node:test";
import { EngineRefusal } from "./engine";
import { deliverToEngine, EngineTimeout, withTimeout } from "./runs";

const never = () => new Promise<never>(() => undefined);

/** An engine whose calls answer from the list, one per call; "hang" never answers. */
function fakeEngine(answers: ("ok" | "hang" | Error)[]) {
  const calls: string[] = [];
  const start = async (runId: string) => {
    calls.push(runId);
    const next = answers.shift();
    if (next === "hang") return never();
    if (next instanceof Error) throw next;
  };
  return { start, calls };
}

test("withTimeout answers like the promise, or with EngineTimeout when it hangs", async () => {
  assert.equal(await withTimeout(Promise.resolve(1), 50), 1);
  await assert.rejects(withTimeout(never(), 10), EngineTimeout);
});

test("a run the engine takes at once is handed after one call", async () => {
  const { start, calls } = fakeEngine(["ok"]);
  assert.deepEqual(await deliverToEngine(start, "r1", { timeoutMs: 20 }), { kind: "handed" });
  assert.deepEqual(calls, ["r1"]);
});

test("a refusal is final: no second call", async () => {
  const refused = new EngineRefusal(401);
  const { start, calls } = fakeEngine([refused, "ok"]);
  assert.deepEqual(await deliverToEngine(start, "r1", { timeoutMs: 20 }), { kind: "failed", error: refused });
  assert.deepEqual(calls, ["r1"]);
});

test("a call that hangs or breaks is made again", async () => {
  for (const first of ["hang", new Error("The runner answered 429.")] as const) {
    const { start, calls } = fakeEngine([first, "ok"]);
    assert.deepEqual(await deliverToEngine(start, "r1", { timeoutMs: 20 }), { kind: "handed" });
    assert.deepEqual(calls, ["r1", "r1"]);
  }
});

test("when no call is answered the outcome is unknown, never failed: the run may have started", async () => {
  assert.equal((await deliverToEngine(fakeEngine(["hang", "hang"]).start, "r1", { timeoutMs: 20 })).kind, "unknown");
  assert.equal((await deliverToEngine(fakeEngine([new Error("500"), new Error("500")]).start, "r1", { timeoutMs: 20 })).kind, "unknown");
});
