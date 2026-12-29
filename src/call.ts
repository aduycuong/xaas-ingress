// `POST /api/:token/call` (milestone 29 of the app): a run inside the request, answered with its result. The runner does
// the work (`POST /run/call`, over the service binding); here are the checks before it and the answer after it.

import type { RunResult } from "./results";
import type { Bindings, Sql } from "./runs";

/** Longest a caller waits, counted from the moment the call arrived. */
export const CALL_BUDGET_MS = 25_000;
/** Left for the answer of the runner to come back. */
const ANSWER_MARGIN_MS = 1_000;

/** `Idempotency-Key`: 1 to 200 visible ASCII characters. */
export function parseIdempotencyKey(value: string | undefined): { ok: true; key: string | null } | { ok: false } {
  if (value === undefined) return { ok: true, key: null };
  const key = value.trim();
  return /^[\x21-\x7e]{1,200}$/.test(key) ? { ok: true, key } : { ok: false };
}

/** Whether a version can run inside a request: none of its nodes waits for an outside result (async nodes). */
export async function isCallable(sql: Sql, versionId: string): Promise<boolean> {
  const rows = await sql`
    select 1 from workflow_versions v
      cross join lateral jsonb_array_elements(v.definition->'nodes') as node
      join nodes n on n.key = node->'data'->>'nodeKey'
      join node_versions nv on nv.node_id = n.id and nv.version = node->'data'->>'version'
    where v.id = ${versionId}::uuid and node->>'type' = 'action' and nv.mode = 'async' limit 1`;
  return rows.length === 0;
}

/** The run a key already started on this trigger; `same` is whether the call was the same one (body and environment). */
export async function runOfKey(sql: Sql, triggerId: string, key: string, call: { body: Record<string, unknown>; env: string }): Promise<{ runId: string; same: boolean } | null> {
  const [row] = await sql`
    select id, (env = ${call.env} and trigger_data->'body' = ${JSON.stringify(call.body)}::jsonb) as same
    from runs where trigger_id = ${triggerId}::uuid and idempotency_key = ${key}`;
  return row ? { runId: String(row.id), same: row.same === true } : null;
}

/** Two calls with the same key at the same moment: the second insert hits the unique index. */
export const isKeyTaken = (error: unknown) => (error as { code?: unknown } | null)?.code === "23505" && (error as { constraint?: unknown }).constraint === "runs_trigger_id_idempotency_key_idx";

const encoder = new TextEncoder();

/** What a signed request to the runner is for: a signature of one is not good for the other. */
export type CallPurpose = "run-call" | "run-engine";

/** Signature of a request to the runner: hex HMAC-SHA256 of `<purpose>.<timestamp>.<body>` (runner/src/call.ts, same code). */
export async function signCall(key: string, timestamp: number, body: string, purpose: CallPurpose = "run-call"): Promise<string> {
  const cryptoKey = await crypto.subtle.importKey("raw", encoder.encode(key), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const bytes = new Uint8Array(await crypto.subtle.sign("HMAC", cryptoKey, encoder.encode(`${purpose}.${timestamp}.${body}`)));
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export type CallOutcome = { status: string; output: unknown; error: { code?: string; message?: string } | null };

/** Has the runner run it. Null when the runner did not answer as it should; the run may then still be going. */
export async function runCall(env: Bindings, runId: string, remainingMs: number): Promise<CallOutcome | null> {
  if (!env.RUNNER || !env.CALLBACK_SIGNING_KEY) return null;
  const body = JSON.stringify({ runId, budgetMs: Math.max(0, remainingMs - ANSWER_MARGIN_MS) });
  const timestamp = Math.floor(Date.now() / 1000);
  try {
    // `fetch`, not RPC: the placement of the runner next to the database only applies to `fetch`. The host is ignored.
    const response = await env.RUNNER.fetch("https://runner.internal/run/call", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Xaas-Timestamp": String(timestamp), "X-Xaas-Signature": await signCall(env.CALLBACK_SIGNING_KEY, timestamp, body) },
      body,
    });
    if (!response.ok) throw new Error(`The runner answered ${response.status}.`);
    return (await response.json()) as CallOutcome;
  } catch (error) {
    console.error("[call] the runner did not answer", runId, error);
    return null;
  }
}

/** A run the runner never took: it did not start and will not. */
export async function failUnstartedCall(sql: Sql, runId: string): Promise<void> {
  const failure = JSON.stringify({ code: "TRIGGER_FAILED", message: "The run could not be handed to the runner." });
  await sql`update runs set status = 'failed', error = ${failure}::jsonb, finished_at = now() where id = ${runId}::uuid and status = 'queued' and started_at is null`;
}

export type CallAnswer = {
  status: 200 | 202 | 422 | 502 | 504;
  body: { status: string; runId: string; no: number; output: unknown; error: { code: string; message: string } | null; statusUrl: string };
};

/** What the caller gets. `null`: the runner did not answer. A run still going (a repeated key) is a 202. Pure. */
export function callAnswer(run: { runId: string; no: number; statusUrl: string }, outcome: CallOutcome | Pick<RunResult, "status" | "output" | "error"> | null): CallAnswer {
  const base = { runId: run.runId, no: run.no, statusUrl: run.statusUrl };
  if (!outcome) return { status: 502, body: { ...base, status: "unknown", output: null, error: { code: "RUNNER_UNREACHABLE", message: "The runner did not answer. Read statusUrl to see how the run ended." } } };
  const error = outcome.error ? { code: outcome.error.code ?? "ERROR", message: outcome.error.message ?? "" } : null;
  if (outcome.status === "succeeded") return { status: 200, body: { ...base, status: "succeeded", output: outcome.output ?? null, error: null } };
  if (outcome.status === "queued" || outcome.status === "running") return { status: 202, body: { ...base, status: outcome.status, output: null, error: null } };
  return { status: error?.code === "CALL_TIMEOUT" ? 504 : 422, body: { ...base, status: outcome.status, output: null, error } };
}
