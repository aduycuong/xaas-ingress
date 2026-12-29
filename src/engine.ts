// The engine that runs the runs: Cloudflare Workflows, in the runner (`runner/src/cf-engine.ts`). The ingress asks the
// runner over its service binding, with a signature: the runner also has a public URL.

import { signCall } from "./call";
import type { Bindings } from "./runs";

/** Longest wait for one answer of the runner. */
export const ENGINE_TIMEOUT_MS = 8_000;

/** The runner refused: asking again gives the same answer. Any other error may be gone the next time. */
export class EngineRefusal extends Error {
  constructor(status: number) {
    super(`The runner answered ${status}.`);
    this.name = "EngineRefusal";
  }
}

async function ask(env: Bindings, action: "start" | "event" | "stop" | "sweep", message: Record<string, unknown>, timeoutMs = ENGINE_TIMEOUT_MS): Promise<Record<string, unknown>> {
  if (!env.RUNNER || !env.CALLBACK_SIGNING_KEY) throw new Error("The RUNNER binding and CALLBACK_SIGNING_KEY are needed to run workflows.");
  const body = JSON.stringify(message);
  const timestamp = Math.floor(Date.now() / 1000);
  // `fetch`, not RPC: the placement of the runner next to the database only applies to `fetch`, and a run is worked on
  // near the Worker that started it. The host is ignored.
  const response = await env.RUNNER.fetch(`https://runner.internal/engine/${action}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", "X-Xaas-Timestamp": String(timestamp), "X-Xaas-Signature": await signCall(env.CALLBACK_SIGNING_KEY, timestamp, body, "run-engine") },
    body,
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (response.status >= 400 && response.status < 500 && response.status !== 429) throw new EngineRefusal(response.status);
  if (!response.ok) throw new Error(`The runner answered ${response.status}.`);
  return (await response.json()) as Record<string, unknown>;
}

/** Starts a run. Asked again for the same run it changes nothing, so an answer that did not come is no problem. */
export type StartEngine = (runId: string) => Promise<void>;
export const startEngine =
  (env: Bindings): StartEngine =>
  async (runId) =>
    void (await ask(env, "start", { runId }));

/** Wakes a step of the run that waits for `type` (kept for it when it does not wait yet). */
export const wakeRun = async (env: Bindings, runId: string, type: string): Promise<void> => void (await ask(env, "event", { runId, type }));

/** Lets no further step of the run start. A run that is over counts as stopped. */
export const stopEngine = async (env: Bindings, runId: string): Promise<void> => void (await ask(env, "stop", { runId }));

/** Ends live runs whose engine is gone; how many. */
export const sweepEngine = async (env: Bindings): Promise<number> => Number((await ask(env, "sweep", {}, 25_000)).ended ?? 0);
