// Creating runs and handing them to the runner. A workflow's concurrency (milestone 19 of the app: `max_active_runs`,
// `queue_cap`, and the trigger's `when_full`) is applied here, under a per-workflow advisory lock, so two calls at the
// same moment cannot both take the last slot. Runs of every trigger and of the Run button share the slots; editor tests do not.

import { reportToCaller } from "./called-runs";
import { announceRunStarted } from "./deliveries";
import { Client } from "@upstash/workflow";
import type { Sql } from "./db";
import { variableValue } from "./graph";

export type { Sql };

export type Bindings = {
  /** Direct database URL; not needed when the HYPERDRIVE binding is set. */
  DATABASE_URL?: string;
  /** Optional Hyperdrive in front of the database: warm connections near the Worker. */
  HYPERDRIVE?: Hyperdrive;
  QSTASH_TOKEN: string;
  QSTASH_URL?: string;
  QSTASH_CURRENT_SIGNING_KEY?: string;
  QSTASH_NEXT_SIGNING_KEY?: string;
  /** Public URL of this Worker, without a trailing slash: where QStash delivers the events of status callbacks. */
  PUBLIC_URL?: string;
  /** Signs the callback URLs of async nodes (the runner makes them, `POST /callbacks/...` checks them); same value as the runner. */
  CALLBACK_SIGNING_KEY?: string;
  /** Public URL of the runner Worker, without a trailing slash. */
  RUNNER_URL: string;
  /** The runner, for `POST /api/:token/call` (`call.ts`). */
  RUNNER?: { fetch: (input: string, init?: RequestInit) => Promise<Response> };
  /** Shared with the xaas-workflows app for `POST /runs` and the internal calls the app makes. */
  INGRESS_API_TOKEN?: string;
  /** Optional second token, accepted next to the first while the token is rotated: set it, switch the app, then move it into INGRESS_API_TOKEN. */
  INGRESS_API_TOKEN_NEXT?: string;
  /** Workspace files (bucket `xaas-private`): where an email that reached an email inbox is put for the app (milestone 44). */
  FILES?: R2Bucket;
  /** Domain of email inbox addresses (`xaas.im` when unset). */
  EMAIL_INBOX_DOMAIN?: string;
  /** URL of the xaas-workflows app, without a trailing slash: the file API passes its calls to `<APP_URL>/api/internal/file-api`, signed with the tokens above. */
  APP_URL?: string;
  /** Key that decrypts the secrets of webhook triggers (same value as the app's TRIGGERS_ENCRYPTION_KEY). */
  TRIGGERS_ENCRYPTION_KEY?: string;
  /** Facebook app of the xaas-workflows app (same values): checks `X-Hub-Signature-256` of Page webhooks, tells XAAS's own Messenger echoes. */
  FACEBOOK_APP_ID?: string;
  FACEBOOK_APP_SECRET?: string;
  /** What the Webhooks product of the Facebook app sends to verify `GET /hooks/facebook` (set the same text there). */
  FACEBOOK_WEBHOOK_VERIFY_TOKEN?: string;
  /** Days ahead a scheduled run's QStash message may be published (the plan's longest delay; 7 when unset). Later ones wait for the app's sweep. */
  QSTASH_MAX_DELAY_DAYS?: string;
  /** Upstash Redis of the credit balance (milestone 32, same as the app): a workspace at 0 credits starts no run. Unset: no check. */
  UPSTASH_REDIS_REST_URL?: string;
  UPSTASH_REDIS_REST_TOKEN?: string;
};

/** Route of the runner. A runner change that reorders or renames steps comes with a new route. */
const RUNNER_ROUTE = "/run/v4";

export function uuidv7(now: number = Date.now()): string {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  bytes[0] = Math.floor(now / 0x10000000000) & 0xff;
  bytes[1] = Math.floor(now / 0x100000000) & 0xff;
  bytes[2] = Math.floor(now / 0x1000000) & 0xff;
  bytes[3] = Math.floor(now / 0x10000) & 0xff;
  bytes[4] = Math.floor(now / 0x100) & 0xff;
  bytes[5] = now & 0xff;
  bytes[6] = (bytes[6] & 0x0f) | 0x70;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

export type NewRun = {
  workspaceId: string;
  workflowId: string;
  workflowVersionId: string;
  triggerId: string | null;
  triggerType: "cron" | "webhook" | "api" | "event" | "manual" | "retry" | "workflow";
  input: Record<string, unknown>;
  /** The raw call that started the run (`{{ trigger… }}`); none for a run started from the app. */
  triggerData?: Record<string, unknown> | null;
  triggeredBy?: string | null;
  retryOf?: string | null;
  causeRunId?: string | null;
  /** The attempt of a node `core.run_workflow` of `causeRunId` that waits for this run: no run is made once it stopped waiting. */
  calledBy?: { nodeRunId: string; attempt: number } | null;
  /** The workspace file that fired it (`file.*` trigger). */
  causeFileId?: string | null;
  /** An environment of the workspace (`environmentExists`); `production` when left out. */
  env?: string;
  /** A run started from the editor on the draft (`runs.test`); the runner reads the outputs `outputRefs` points to. */
  test?: { nodeId?: string; outputs?: Record<string, unknown>; outputRefs?: Record<string, { pin: true } | { nodeRunId: string }> } | null;
  /**
   * The workflow's limit and what this run does when it is full. Without it (an editor test) the run takes no slot and
   * starts at once. `max` null is no limit.
   */
  concurrency?: { workflowId: string; whenFull: "queue" | "skip"; max: number | null; queueCap: number };
  /** The authentication the call came with (API and webhook triggers). */
  authenticationId?: string | null;
  /** The URL an API or webhook call named for its run's events (`X-Xaas-Callback-Url`): a waiting `run.started` delivery, made with the run. */
  callbackUrl?: string | null;
  /** The scheduled run that starts it (`runs.scheduled_run_id`, unique: a scheduled run never makes two runs). */
  scheduledRunId?: string | null;
  /** `call`: run inside the request (`call.ts`), never handed to Upstash. */
  mode?: "background" | "call";
  /** `Idempotency-Key` of a call. */
  idempotencyKey?: string | null;
};

export type InsertedRun = { runId: string; no: number; dispatched: boolean };

/** Environments every workspace has without an `environments` row (`builtInEnvironments` in the app's db/schema.ts). */
export const BUILT_IN_ENVIRONMENTS = ["production", "staging"];
const ENVIRONMENT_NAME = /^[a-z][a-z0-9-]{0,31}$/;

/** True when `name` is an environment of the workspace: a built-in one, or one its members added. */
export async function environmentExists(sql: Sql, workspaceId: string, name: string): Promise<boolean> {
  if (BUILT_IN_ENVIRONMENTS.includes(name)) return true;
  if (!ENVIRONMENT_NAME.test(name)) return false;
  const [row] = await sql`select 1 as ok from environments where workspace_id = ${workspaceId}::uuid and name = ${name}`;
  return Boolean(row);
}

/**
 * The values of the named workspace variables in `env` (else their default), read as their types, for the filter and
 * mapping of a trigger (`{{ vars.NAME }}`). Secrets are never read here; a variable without a readable value is left out.
 * The runner reads them the same way (`readVariables` of runner/src/engine.ts).
 */
export async function readVariables(sql: Sql, workspaceId: string, env: string, names: string[]): Promise<Record<string, unknown>> {
  if (names.length === 0) return {};
  const rows = await sql`
    select v.name, v.type, coalesce(own.value, def.value) as value
    from variables v
      left join variable_values own on own.variable_id = v.id and own.environment = ${env}
      left join variable_values def on def.variable_id = v.id and def.environment = '*'
    where v.workspace_id = ${workspaceId}::uuid and v.kind = 'variable' and v.name = any(${names}::text[])`;
  const out: Record<string, unknown> = {};
  for (const row of rows) {
    if (typeof row.value !== "string") continue;
    const value = variableValue(row.type, row.value);
    if (value !== undefined) out[row.name] = value;
  }
  return out;
}

/**
 * Creates the run row. With a concurrency limit the slot is taken in the same statement: a run that finds the workflow
 * full is created waiting (`dispatched` false, no engine call yet) when it queues and the queue has room, and not created
 * at all (null) when it skips or the queue is full. The run number comes from the workspace counter in the same statement.
 */
export async function insertRun(sql: Sql, run: NewRun): Promise<InsertedRun | null> {
  const runId = uuidv7();
  const limit = run.concurrency;
  const workflowId = limit?.workflowId ?? run.workflowId;
  const max = limit?.max ?? null;
  const whenFull = limit?.whenFull ?? "queue";
  const queueCap = limit?.queueCap ?? 1_000_000;

  const [, inserted] = await sql.transaction([
    // Held until the transaction ends: the counts below and the insert cannot interleave with another run of this workflow.
    sql`select pg_advisory_xact_lock(hashtext(${limit ? workflowId : runId}))`,
    sql`
      with active as (
        select count(*)::int as c from runs
        where workflow_id = ${workflowId}::uuid and test is null and dispatched_at is not null and status in ('queued', 'running')
      ), waiting as (
        select count(*)::int as c from runs
        where workflow_id = ${workflowId}::uuid and test is null and dispatched_at is null and status = 'queued'
      ), full_ as (
        select (${limit ? 1 : 0}::int = 1 and ${max}::int is not null and (select c from active) >= ${max}::int) as f
      ), ok as (
        select 1 where (not (select f from full_) or (${whenFull} = 'queue' and (select c from waiting) < ${queueCap}::int))
          and (${run.calledBy?.nodeRunId ?? null}::uuid is null or exists (
            select 1 from node_runs nr join runs p on p.id = nr.run_id
            where nr.id = ${run.calledBy?.nodeRunId ?? null}::uuid and nr.status = 'running' and nr.attempt_count = ${run.calledBy?.attempt ?? null}::int and p.status = 'running'))
      ), counter as (
        update workspaces set run_counter = run_counter + 1 where id = ${run.workspaceId} and exists (select 1 from ok) returning run_counter
      )
      insert into runs (id, no, workspace_id, workflow_id, workflow_version_id, trigger_id, trigger_type, authentication_id, input, trigger_data, triggered_by, retry_of, cause_run_id, cause_node_run_id, cause_attempt, cause_file_id, scheduled_run_id, mode, idempotency_key, env, test, dispatched_at)
      select ${runId}, counter.run_counter, ${run.workspaceId}, ${run.workflowId}, ${run.workflowVersionId}, ${run.triggerId}::uuid,
        ${run.triggerType}, ${run.authenticationId ?? null}::uuid, ${JSON.stringify(run.input)}::jsonb, ${run.triggerData ? JSON.stringify(run.triggerData) : null}::jsonb, ${run.triggeredBy ?? null}::uuid, ${run.retryOf ?? null}::uuid, ${run.causeRunId ?? null}::uuid, ${run.calledBy?.nodeRunId ?? null}::uuid, ${run.calledBy?.attempt ?? null}::int, ${run.causeFileId ?? null}::uuid, ${run.scheduledRunId ?? null}::uuid,
        ${run.mode ?? "background"}, ${run.idempotencyKey ?? null}, ${run.env ?? "production"}, ${run.test ? JSON.stringify(run.test) : null}::jsonb, case when not (select f from full_) then now() end
      from counter
      returning id, no, dispatched_at`,
    // The URL the call named for its run's events, kept as a waiting `run.started` delivery (released when the run starts,
    // `deliveries.ts`). In the same transaction, so it exists before the run can start. Nothing when the run was not created.
    ...(run.callbackUrl
      ? [sql`insert into run_deliveries (id, run_id, workspace_id, callback_id, url, event, seq, status) select ${uuidv7()}, ${runId}, ${run.workspaceId}, null, ${run.callbackUrl}, 'run.started', 1, 'waiting' where exists (select 1 from runs where id = ${runId})`]
      : []),
  ]);
  const row = inserted[0] as { id: string; no: number; dispatched_at: string | null } | undefined;
  return row ? { runId: row.id, no: Number(row.no), dispatched: row.dispatched_at !== null } : null;
}

/** Longest wait for one answer of Upstash. Its client has no timeout of its own, so a call that hangs would wait forever. */
export const ENGINE_TIMEOUT_MS = 8_000;
/** Calls to start a run before it is left to the stranded sweep (`rescueStranded`). */
const ENGINE_ATTEMPTS = 2;

/** Thrown by `withTimeout` when the promise did not settle in time: the call may still have reached the other side. */
export class EngineTimeout extends Error {
  constructor(ms: number) {
    super(`No answer from Upstash within ${ms} ms.`);
    this.name = "EngineTimeout";
  }
}

/** The promise, or an `EngineTimeout` after `ms`. The call behind it is not aborted (the Upstash client takes no signal). */
export function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new EngineTimeout(ms)), ms);
  });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

/** What `handToRunner` needs of Upstash: start a run, and find one started before (its engine run id, or null). */
export type Engine = {
  trigger(runId: string): Promise<string>;
  find(runId: string): Promise<string | null>;
};

/** The Upstash Workflow client behind `Engine`. The engine run id is `wfr_<runId>`, so a run is never started under two ids. */
export function upstashEngine(env: Bindings): Engine {
  const client = new Client({ token: env.QSTASH_TOKEN, baseUrl: env.QSTASH_URL || undefined });
  return {
    async trigger(runId) {
      const { workflowRunId } = await client.trigger({ url: `${env.RUNNER_URL.replace(/\/$/, "")}${RUNNER_ROUTE}`, workflowRunId: runId, body: { runId } });
      return workflowRunId;
    },
    async find(runId) {
      const { runs } = await client.logs({ filter: { workflowRunId: `wfr_${runId}` }, count: 1 });
      return runs[0]?.workflowRunId ?? null;
    },
  };
}

/**
 * `handed`: Upstash has the run. `failed`: Upstash refused it (the run is failed). `unknown`: no answer in time, so the
 * run may or may not have reached Upstash; it stays dispatched without an engine run id for `rescueStranded`.
 */
export type HandOutcome = { kind: "handed"; engineRunId: string } | { kind: "failed"; error: unknown } | { kind: "unknown"; error: unknown };

/**
 * Starts the run on Upstash, each call bounded by `timeoutMs`. A call without an answer may have reached Upstash, so
 * before calling again it looks the run up, and never starts it twice. A refusal is final. Pure apart from the engine.
 */
export async function deliverToEngine(engine: Engine, runId: string, options: { attempts?: number; timeoutMs?: number; lookFirst?: boolean } = {}): Promise<HandOutcome> {
  const attempts = options.attempts ?? ENGINE_ATTEMPTS;
  const timeoutMs = options.timeoutMs ?? ENGINE_TIMEOUT_MS;
  let unanswered: unknown;
  for (let attempt = 0; attempt < attempts; attempt++) {
    try {
      if (attempt > 0 || options.lookFirst) {
        const found = await withTimeout(engine.find(runId), timeoutMs);
        if (found) return { kind: "handed", engineRunId: found };
      }
      return { kind: "handed", engineRunId: await withTimeout(engine.trigger(runId), timeoutMs) };
    } catch (error) {
      if (!(error instanceof EngineTimeout)) return { kind: "failed", error };
      unanswered = error;
    }
  }
  return { kind: "unknown", error: unanswered };
}

/**
 * Starts the run on Upstash and records its engine run id; true when it did. A refusal marks the run failed and throws.
 * The run waiting for it, if one is (`called-runs.ts`), hears of the refusal: no runner will announce this end.
 * No answer in time leaves the run dispatched without an engine run id, for `rescueStranded` (false, nothing thrown):
 * the run keeps its slot rather than being started twice or failed when it may be running.
 */
export async function handToRunner(sql: Sql, env: Bindings, runId: string, options: { engine?: Engine; lookFirst?: boolean } = {}): Promise<boolean> {
  const outcome = await deliverToEngine(options.engine ?? upstashEngine(env), runId, { lookFirst: options.lookFirst });
  if (outcome.kind === "handed") {
    await sql`update runs set engine_run_id = ${outcome.engineRunId} where id = ${runId}`;
    return true;
  }
  if (outcome.kind === "unknown") {
    console.warn("[runs] no answer from Upstash, left for the stranded sweep", { runId });
    return false;
  }
  const failure = JSON.stringify({ code: "TRIGGER_FAILED", message: "The run could not be handed to the runner." });
  await sql`update runs set status = 'failed', error = ${failure}::jsonb, finished_at = now() where id = ${runId}`;
  await reportToCaller(sql, env, runId).catch((error) => console.warn("[runs] the caller of a refused run was not told", error instanceof Error ? error.message : error));
  throw outcome.error;
}

/** Creates a run and, when it got a slot, hands it to the runner. */
export async function startRun(sql: Sql, env: Bindings, run: NewRun): Promise<InsertedRun | null> {
  const inserted = await insertRun(sql, run);
  if (inserted?.dispatched && (await handToRunner(sql, env, inserted.runId))) await announceRunStarted(sql, env, inserted.runId);
  return inserted;
}

/** How long a dispatched run may go without an engine run id before `rescueStranded` takes it: well past `handToRunner`. */
export const STRANDED_AFTER_SECONDS = 120;

/**
 * Runs that took a slot (`dispatched_at`) but never got an engine run id: the request handing them to Upstash died or got
 * no answer. Each is claimed (its `dispatched_at` moved on, so a sweep at the same time skips it), looked up on Upstash
 * (it may have arrived late), and started there if it is not. Returns how many reached Upstash.
 */
export async function rescueStranded(sql: Sql, env: Bindings, engine: Engine = upstashEngine(env)): Promise<number> {
  const claimed = (await sql`
    update runs set dispatched_at = now()
    where id in (
      select id from runs
      where status = 'queued' and mode = 'background' and engine_run_id is null and dispatched_at is not null
        and dispatched_at < now() - make_interval(secs => ${STRANDED_AFTER_SECONDS})
      order by created_at asc limit 20 for update skip locked
    )
    returning id`) as unknown as { id: string }[];
  let rescued = 0;
  for (const { id } of claimed) {
    try {
      if (!(await handToRunner(sql, env, id, { engine, lookFirst: true }))) continue;
      await announceRunStarted(sql, env, id);
      rescued++;
    } catch (error) {
      console.warn("[runs] stranded run could not be handed to the runner", { runId: id, error: error instanceof Error ? error.message : String(error) });
    }
  }
  return rescued;
}

/**
 * Gives free slots of a workflow to the runs waiting for them, oldest first. Called when a run of the workflow ends and
 * by a sweep that catches what a missed call left behind. Returns how many started.
 */
export async function dispatchQueued(sql: Sql, env: Bindings, workflowId: string): Promise<number> {
  let started = 0;
  for (let round = 0; round < 50; round++) {
    const [, claimed] = await sql.transaction([
      sql`select pg_advisory_xact_lock(hashtext(${workflowId}))`,
      sql`
        with next as (
          select id from runs where workflow_id = ${workflowId}::uuid and test is null and status = 'queued' and dispatched_at is null
          order by created_at asc limit 1 for update skip locked
        ), active as (
          select count(*)::int as c from runs where workflow_id = ${workflowId}::uuid and test is null and dispatched_at is not null and status in ('queued', 'running')
        )
        update runs set dispatched_at = now()
        where id = (select id from next) and (select c from active) < coalesce((select max_active_runs from workflows where id = ${workflowId}::uuid), 2147483647)
        returning id`,
    ]);
    const row = claimed[0] as { id: string } | undefined;
    if (!row) break;
    if (!(await handToRunner(sql, env, row.id))) continue;
    await announceRunStarted(sql, env, row.id);
    started++;
  }
  return started;
}
