// Scheduled runs (milestone 21 of the app): a run set to start once, at a given time. The app sets them from its Run dialog
// and MCP (it writes the row and publishes the QStash message itself); here an API trigger's call with `X-Xaas-Run-At` is
// kept as one, its caller reads or cancels it, and QStash wakes each one at its time (`POST /internal/scheduled-runs/:id/fire`).
// The `scheduled_runs` row is what counts: the message only wakes it, and a sweep of the app publishes what is not yet.

import { Client } from "@upstash/qstash";
import { hasCredits } from "./credits";
import { type PreparedFire, type TriggerRow, fireTrigger, inputSchemaOf, loadTriggerById, logTriggerEvent } from "./fire";
import { validateInput, type InputProblem } from "./input-schema";
import { type Bindings, type Sql, environmentExists, startRun } from "./runs";

/** Earliest and latest a run may be set for, from now. 365 days: the longest delay of QStash's pay-as-you-go plan. */
export const MIN_LEAD_SECONDS = 60;
export const MAX_LEAD_DAYS = 365;

/** How far ahead a message is published; later ones wait for the app's sweep. The QStash free plan delays at most 7 days. */
const DEFAULT_PUBLISH_DAYS = 7;

/** A time of `X-Xaas-Run-At`: ISO 8601 with a date, a time and `Z` or an offset (`2026-12-05T14:30:00+07:00`). */
const ISO_WITH_ZONE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?(Z|[+-]\d{2}:?\d{2})$/i;

export type RunAtProblem = "invalid_run_at" | "run_at_too_soon" | "run_at_too_far";

/** Reads `X-Xaas-Run-At`: a time with its zone, 1 minute to 365 days from `now`. */
export function parseRunAt(value: string, now: number = Date.now()): { ok: true; at: Date } | { ok: false; error: RunAtProblem } {
  const text = value.trim();
  if (!ISO_WITH_ZONE.test(text)) return { ok: false, error: "invalid_run_at" };
  const at = new Date(text);
  if (Number.isNaN(at.getTime())) return { ok: false, error: "invalid_run_at" };
  if (at.getTime() < now + MIN_LEAD_SECONDS * 1000) return { ok: false, error: "run_at_too_soon" };
  if (at.getTime() > now + MAX_LEAD_DAYS * 86_400_000) return { ok: false, error: "run_at_too_far" };
  return { ok: true, at };
}

/** Days ahead a message may be published (`QSTASH_MAX_DELAY_DAYS`, the plan's limit; 7 by default). */
function publishDays(env: Bindings): number {
  const days = Number(env.QSTASH_MAX_DELAY_DAYS);
  return Number.isFinite(days) && days > 0 ? days : DEFAULT_PUBLISH_DAYS;
}

/** Publishes the message that wakes a scheduled run at its time, when that time is close enough; returns its id, or null. */
export async function publishScheduledRun(env: Bindings, params: { id: string; runAt: Date; origin: string }): Promise<string | null> {
  if (params.runAt.getTime() > Date.now() + publishDays(env) * 86_400_000) return null;
  const client = new Client({ token: env.QSTASH_TOKEN, baseUrl: env.QSTASH_URL || undefined });
  const { messageId } = await client.publishJSON({
    url: `${params.origin}/internal/scheduled-runs/${params.id}/fire`,
    body: { scheduledRunId: params.id },
    notBefore: Math.max(Math.floor(params.runAt.getTime() / 1000), Math.floor(Date.now() / 1000)),
    retries: 3,
  });
  return messageId;
}

/** Removes a message that would wake a scheduled run. A failure is not worth failing over: the row stops it anyway. */
async function deleteMessage(env: Bindings, messageId: string | null): Promise<void> {
  if (!messageId) return;
  try {
    await new Client({ token: env.QSTASH_TOKEN, baseUrl: env.QSTASH_URL || undefined }).messages.delete(messageId);
  } catch (error) {
    console.warn("[ingress] could not delete the message of a scheduled run", error);
  }
}

/**
 * Keeps an API trigger's call (already checked by `prepareFire`) as a scheduled run, records it on the trigger and
 * publishes its message. A publish that fails is left to the app's sweep.
 */
export async function scheduleCall(
  sql: Sql,
  env: Bindings,
  trigger: TriggerRow,
  params: { prepared: PreparedFire; body: Record<string, unknown>; runAt: Date; authenticationId: string | null; origin: string },
): Promise<{ id: string; runAt: Date }> {
  const { prepared } = params;
  const call = { body: params.body, headers: prepared.triggerData.headers, query: prepared.triggerData.query };
  const [row] = await sql`
    insert into scheduled_runs (workspace_id, workflow_id, source, status, run_at, env, call, trigger_id, authentication_id, callback_url)
    values (${trigger.workspace_id}::uuid, ${trigger.workflow_id}::uuid, 'api', 'scheduled', ${params.runAt.toISOString()}::timestamptz, ${prepared.runEnv},
      ${JSON.stringify(call)}::jsonb, ${trigger.id}::uuid, ${params.authenticationId}::uuid, ${prepared.callbackUrl})
    returning id`;
  const id = String(row.id);
  await logTriggerEvent(sql, trigger, "scheduled", null, null);
  try {
    const messageId = await publishScheduledRun(env, { id, runAt: params.runAt, origin: params.origin });
    if (messageId) await sql`update scheduled_runs set qstash_message_id = ${messageId} where id = ${id}::uuid`;
  } catch (error) {
    console.warn("[ingress] could not publish a scheduled run; the sweep will", error);
  }
  return { id, runAt: params.runAt };
}

type ScheduledRow = {
  id: string;
  workspace_id: string;
  workflow_id: string;
  source: "app" | "mcp" | "api";
  env: string;
  input: Record<string, unknown> | null;
  call: { body: Record<string, unknown>; headers: Record<string, string>; query: Record<string, string> } | null;
  trigger_id: string | null;
  authentication_id: string | null;
  callback_url: string | null;
  created_by: string | null;
};

export type ScheduledFireResult =
  | { status: "started"; runId: string; queued: boolean }
  | { status: "not_started"; reason: string }
  /** Not due (moved later: an old message) or already handled (QStash delivered it again, or it was cancelled). */
  | { status: "ignored" };

/**
 * Its time came: takes the scheduled run once (`scheduled → started`, so a message delivered twice starts one run), then
 * starts it like the Run button (`app`, `mcp`) or like its API trigger now (`api`). What cannot start is `not_started`.
 */
export async function fireScheduledRun(sql: Sql, env: Bindings, id: string): Promise<ScheduledFireResult> {
  const [taken] = await sql`
    update scheduled_runs set status = 'started', fired_at = now(), updated_at = now()
    where id = ${id}::uuid and status = 'scheduled' and run_at <= now() + interval '30 seconds'
    returning id, workspace_id, workflow_id, source, env, input, call, trigger_id, authentication_id, callback_url, created_by`;
  if (!taken) return { status: "ignored" };
  const row = taken as unknown as ScheduledRow;

  const notStarted = async (reason: string, problems: InputProblem[] = []): Promise<ScheduledFireResult> => {
    await sql`update scheduled_runs set status = 'not_started', reason = ${reason}, problems = ${problems.length ? JSON.stringify(problems) : null}::jsonb, updated_at = now() where id = ${row.id}::uuid`;
    return { status: "not_started", reason };
  };

  try {
    if (row.source === "api") {
      const trigger = row.trigger_id ? await loadTriggerById(sql, row.trigger_id) : null;
      if (!trigger) return await notStarted("trigger_removed");
      const call = row.call ?? { body: {}, headers: {}, query: {} };
      const outcome = await fireTrigger(sql, env, trigger, {
        body: call.body,
        headers: new Headers(call.headers),
        query: call.query,
        source: "scheduled",
        env: row.env,
        callbackUrl: row.callback_url,
        authenticationId: row.authentication_id,
        scheduledRunId: row.id,
      });
      if (outcome.kind === "started") return { status: "started", runId: outcome.runId, queued: outcome.queued };
      return await notStarted(outcome.reason, outcome.kind === "rejected" && outcome.reason === "invalid_input" ? outcome.problems : []);
    }

    const [workflow] = await sql`select status, current_version_id, max_active_runs, queue_cap from workflows where id = ${row.workflow_id}::uuid`;
    if (!workflow || workflow.status !== "active" || !workflow.current_version_id) return await notStarted("workflow_not_active");
    if (!(await environmentExists(sql, row.workspace_id, row.env))) return await notStarted("unknown_environment");
    if (!(await hasCredits(sql, env, row.workspace_id))) return await notStarted("credits_exhausted");
    const input = row.input ?? {};
    const problems = validateInput(await inputSchemaOf(sql, String(workflow.current_version_id)), input);
    if (problems.length) return await notStarted("invalid_input", problems);
    const inserted = await startRun(sql, env, {
      workspaceId: row.workspace_id,
      workflowId: row.workflow_id,
      workflowVersionId: String(workflow.current_version_id),
      triggerId: null,
      triggerType: "manual",
      input,
      triggeredBy: row.created_by,
      env: row.env,
      scheduledRunId: row.id,
      // Like the Run button: it takes a slot of the workflow and always queues.
      concurrency: { workflowId: row.workflow_id, whenFull: "queue", max: workflow.max_active_runs === null ? null : Number(workflow.max_active_runs), queueCap: Number(workflow.queue_cap) },
    });
    if (!inserted) return await notStarted("queue_full");
    return { status: "started", runId: inserted.runId, queued: !inserted.dispatched };
  } catch (error) {
    // The run may exist already (the hand-off to the runner failed and marked it failed); otherwise nothing ran.
    console.error("[ingress] a scheduled run failed to start", error);
    const [run] = await sql`select id from runs where scheduled_run_id = ${row.id}::uuid`;
    if (run) return { status: "started", runId: String(run.id), queued: false };
    return notStarted("could_not_start");
  }
}

export type ScheduledRunView = {
  status: "scheduled" | "started" | "cancelled" | "not_started";
  scheduledRunId: string;
  runAt: string;
  reason?: string;
  problems?: InputProblem[];
  runId?: string;
};

/** A scheduled run of an API trigger, as its caller reads it; null when it is not one of this trigger's. */
export async function readScheduledRun(sql: Sql, triggerId: string, id: string): Promise<ScheduledRunView | null> {
  const [row] = await sql`
    select s.id, s.status, s.run_at, s.reason, s.problems, r.id as run_id
    from scheduled_runs s left join runs r on r.scheduled_run_id = s.id
    where s.id = ${id}::uuid and s.trigger_id = ${triggerId}::uuid`;
  if (!row) return null;
  return {
    status: row.status,
    scheduledRunId: String(row.id),
    runAt: new Date(row.run_at).toISOString(),
    ...(row.reason ? { reason: String(row.reason) } : {}),
    ...(Array.isArray(row.problems) ? { problems: row.problems as InputProblem[] } : {}),
    ...(row.run_id ? { runId: String(row.run_id) } : {}),
  };
}

/** Cancels a scheduled run of an API trigger still waiting for its time; otherwise says where it stands. */
export async function cancelScheduledRun(sql: Sql, env: Bindings, triggerId: string, id: string): Promise<{ cancelled: true } | { cancelled: false; view: ScheduledRunView | null }> {
  const [row] = await sql`
    update scheduled_runs set status = 'cancelled', cancelled_at = now(), updated_at = now()
    where id = ${id}::uuid and trigger_id = ${triggerId}::uuid and status = 'scheduled'
    returning qstash_message_id`;
  if (!row) return { cancelled: false, view: await readScheduledRun(sql, triggerId, id) };
  await deleteMessage(env, row.qstash_message_id ? String(row.qstash_message_id) : null);
  return { cancelled: true };
}
