// Node `core.run_workflow` (milestone 69 of the app): a run (the caller) starts a run of another workflow of its workspace
// and waits for it.
//   - `handleCallWorkflow`: the runner asks for the run, one per attempt of the node (`runs.cause_node_run_id`, `cause_attempt`).
//   - `reportToCaller`: that run ended, so the waiting attempt gets its callback. It only says which run; the runner reads
//     the output from the database, so its size does not matter here.
//   - `cancelCalledRuns`: a run nobody waits for any more is cancelled. The app does it (`/api/internal/cancel-called-runs`):
//     it already stops the engine of a run and clears its realtime entries.

import { recordCallback } from "./callbacks";
import { hasCredits } from "./credits";
import { signBody } from "./crypto";
import { causeChain, chainBlocks } from "./events";
import { inputSchemaOf } from "./fire";
import { validateInput, type InputProblem } from "./input-schema";
import { startRun, type Bindings, type Sql } from "./runs";

export type CallWorkflowMessage = { runId: string; nodeRunId: string; attempt: number; workflowId: string; input: Record<string, unknown> };

/** Why no run was started; the runner makes it the node's error under the same code. */
export type CallRefusal = "WORKFLOW_NOT_FOUND" | "WORKFLOW_NOT_ACTIVE" | "INVALID_INPUT" | "LOOP_DETECTED" | "QUEUE_FULL" | "CREDITS_EXHAUSTED" | "RUN_NOT_STARTED";

export type CallWorkflowAnswer =
  | { outcome: "started"; run: { id: string; no: number; queued: boolean }; workflow: { id: string; name: string } }
  | { outcome: "refused"; code: CallRefusal; workflow: { id: string; name: string } | null; problems?: InputProblem[] };

type CallerRow = { run_no: number; test: unknown; workspace_id: string; workflow_id: string; env: string; workflow_slug: string; workflow_name: string; node_id: string; node_label: string | null };

/** `{{ trigger.body }}` of the run: who started it, like the `source` of a custom event. Its data is its input. Pure. */
export function calledRunBody(message: Pick<CallWorkflowMessage, "runId">, caller: CallerRow) {
  return {
    source: {
      run: { id: message.runId, no: Number(caller.run_no), test: caller.test != null },
      workflow: { id: caller.workflow_id, slug: caller.workflow_slug, name: caller.workflow_name },
      node: { id: caller.node_id, label: caller.node_label },
    },
  };
}

const isTaken = (error: unknown) => (error as { code?: unknown } | null)?.code === "23505";

/** Starts the run an attempt asks for. Null when that attempt is not waiting (its run ended, or it is not the latest). */
export async function handleCallWorkflow(sql: Sql, env: Bindings, message: CallWorkflowMessage): Promise<CallWorkflowAnswer | null> {
  const loadCaller = async () =>
    (await sql`
      select r.no as run_no, r.test, r.workspace_id, r.workflow_id, r.env, w.slug as workflow_slug, w.name as workflow_name, nr.node_id, nr.label as node_label
      from attempts a join node_runs nr on nr.id = a.node_run_id join runs r on r.id = nr.run_id join workflows w on w.id = r.workflow_id
      where nr.id = ${message.nodeRunId}::uuid and r.id = ${message.runId}::uuid and a.attempt = ${message.attempt}
        and nr.attempt_count = a.attempt and a.finished_at is null and nr.status = 'running' and r.status = 'running'`)[0] as unknown as CallerRow | undefined;
  const caller = await loadCaller();
  if (!caller) return null;

  const [workflow] = await sql`
    select id, name, status, current_version_id, max_active_runs, queue_cap from workflows
    where id = ${message.workflowId}::uuid and workspace_id = ${caller.workspace_id}::uuid`;
  if (!workflow) return { outcome: "refused", code: "WORKFLOW_NOT_FOUND", workflow: null };
  const about = { id: String(workflow.id), name: String(workflow.name) };

  // The attempt's step ran again (its answer was lost): the run it already started.
  const already = async (): Promise<CallWorkflowAnswer | null> => {
    const [run] = await sql`select id, no, dispatched_at from runs where cause_node_run_id = ${message.nodeRunId}::uuid and cause_attempt = ${message.attempt}`;
    return run ? { outcome: "started", run: { id: String(run.id), no: Number(run.no), queued: run.dispatched_at == null }, workflow: about } : null;
  };
  const before = await already();
  if (before) return before;

  const refuse = (code: CallRefusal, problems?: InputProblem[]): CallWorkflowAnswer => ({ outcome: "refused", code, workflow: about, ...(problems ? { problems } : {}) });
  if (chainBlocks(await causeChain(sql, message.runId), about.id)) return refuse("LOOP_DETECTED");
  if (workflow.status !== "active" || !workflow.current_version_id) return refuse("WORKFLOW_NOT_ACTIVE");
  if (!(await hasCredits(sql, env, caller.workspace_id))) return refuse("CREDITS_EXHAUSTED");
  const versionId = String(workflow.current_version_id);
  const problems = validateInput(await inputSchemaOf(sql, versionId), message.input);
  if (problems.length) return refuse("INVALID_INPUT", problems);

  try {
    const inserted = await startRun(sql, env, {
      workspaceId: caller.workspace_id,
      workflowId: about.id,
      workflowVersionId: versionId,
      triggerId: null,
      triggerType: "workflow",
      input: message.input,
      triggerData: { body: calledRunBody(message, caller), headers: {}, query: {} },
      causeRunId: message.runId,
      calledBy: { nodeRunId: message.nodeRunId, attempt: message.attempt },
      env: caller.env,
      concurrency: { workflowId: about.id, whenFull: "queue", max: workflow.max_active_runs === null ? null : Number(workflow.max_active_runs), queueCap: Number(workflow.queue_cap) },
    });
    if (inserted) return { outcome: "started", run: { id: inserted.runId, no: inserted.no, queued: !inserted.dispatched }, workflow: about };
  } catch (error) {
    // The same attempt asked twice at the same moment: the other call made the run.
    if (isTaken(error)) {
      const made = await already();
      if (made) return made;
    }
    console.warn("[called-runs] the run could not be started", error instanceof Error ? error.message : error);
    return refuse("RUN_NOT_STARTED");
  }
  // Not created: the caller ended meanwhile, or the queue is full.
  return (await loadCaller()) ? refuse("QUEUE_FULL") : null;
}

/** The run ended: wakes the attempt that waits for it, if one does. Throws when it could not be woken, to be tried again. */
export async function reportToCaller(sql: Sql, env: Bindings, runId: string): Promise<boolean> {
  const [run] = await sql`
    select cause_node_run_id, cause_attempt from runs
    where id = ${runId}::uuid and cause_node_run_id is not null and status in ('succeeded', 'failed', 'cancelled')`;
  if (!run) return false;
  const outcome = await recordCallback(sql, env, { nodeRunId: String(run.cause_node_run_id), attempt: Number(run.cause_attempt), received: { body: { runId }, headers: {} } });
  if (outcome === "notify_failed") throw new Error(`The run waiting for ${runId} could not be woken.`);
  return outcome !== "not_waiting";
}

/** What the app cancels: every run a run started and waited for, or the run of one attempt. */
export type CalledRunsTarget = { runId: string } | { nodeRunId: string; attempt: number };

/** What the ingress signs before the timestamp and the body, as the app checks it (`lib/runs/constants.ts`). */
const PURPOSE = "cancel-called-runs";

/** Asks the app to cancel the runs of the target that are still live. Throws unless it answers 2xx, to be tried again. */
export async function cancelCalledRuns(env: Bindings, target: CalledRunsTarget, fetcher: typeof fetch = fetch): Promise<void> {
  const appUrl = env.APP_URL?.trim().replace(/\/$/, "");
  const tokens = [env.INGRESS_API_TOKEN, env.INGRESS_API_TOKEN_NEXT].filter((token): token is string => Boolean(token));
  if (!appUrl || !tokens.length) throw new Error("called runs: APP_URL and INGRESS_API_TOKEN are needed");
  const body = JSON.stringify(target);
  const timestamp = String(Math.floor(Date.now() / 1000));
  const signature = (await Promise.all(tokens.map((token) => signBody(token, `${PURPOSE}.${timestamp}.${body}`)))).join(",");
  const response = await fetcher(`${appUrl}/api/internal/cancel-called-runs`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-xaas-timestamp": timestamp, "x-xaas-signature": signature },
    body,
    signal: AbortSignal.timeout(25_000),
  });
  if (!response.ok) throw new Error(`called runs: the app answered ${response.status}`);
}

/** A run ended, however it did: cancels the runs its nodes were waiting for. */
export async function cancelRunsCalledBy(sql: Sql, env: Bindings, runId: string): Promise<boolean> {
  const [live] = await sql`
    select 1 as found from runs c left join runs p on p.id = c.cause_run_id
    where c.cause_run_id = ${runId}::uuid and c.cause_node_run_id is not null and c.status in ('queued', 'running')
      and (p.id is null or p.status not in ('queued', 'running')) limit 1`;
  if (!live) return false;
  await cancelCalledRuns(env, { runId });
  return true;
}

/** How long the end of the wait must be past before the sweep steps in: the usual way (`run-finished`) had its time. */
const ORPHAN_AFTER_SECONDS = 120;

/**
 * The sweep: live runs whose attempt no longer waits (a message was lost, or the caller ended just as it asked for the
 * run). Returns how many attempts were passed to the app.
 */
export async function cancelOrphans(sql: Sql, env: Bindings): Promise<number> {
  const orphans = (await sql`
    select c.cause_node_run_id, c.cause_attempt
    from runs c
      left join runs p on p.id = c.cause_run_id
      left join node_runs nr on nr.id = c.cause_node_run_id
      left join attempts a on a.node_run_id = nr.id and a.attempt = c.cause_attempt
    where c.cause_node_run_id is not null and c.status in ('queued', 'running')
      and (a.id is null or a.finished_at is not null or nr.status <> 'running' or p.status not in ('queued', 'running'))
      and greatest(c.created_at, least(a.finished_at, nr.finished_at, p.finished_at)) < now() - make_interval(secs => ${ORPHAN_AFTER_SECONDS})
    order by c.created_at limit 20`) as unknown as { cause_node_run_id: string; cause_attempt: number }[];
  let passed = 0;
  for (const orphan of orphans) {
    try {
      await cancelCalledRuns(env, { nodeRunId: orphan.cause_node_run_id, attempt: Number(orphan.cause_attempt) });
      passed++;
    } catch (error) {
      console.warn("[called-runs] an orphan could not be cancelled", error instanceof Error ? error.message : error);
    }
  }
  return passed;
}
