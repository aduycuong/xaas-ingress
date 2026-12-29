// Ingress Worker: every way a run is started from outside goes through here.
//   POST /wh/:token                          webhook trigger: starts a run in the background (token in the URL, plus its authentication)
//   POST /api/:token/start                   API trigger: starts a run in the background (same)
//   POST /api/:token/start + X-Xaas-Run-At   keeps the call as a scheduled run, started at that time (milestone 21)
//   POST /api/:token/call                    API trigger: runs the workflow in the request and answers with its result (milestone 29)
//   GET  /api/:token/runs/:runId             state and result of a run of an API trigger (`?wait=`; same authentication)
//   GET|DELETE /api/:token/scheduled-runs/:id read or cancel such a scheduled run (same authentication)
//   POST /internal/triggers/:id/fire         QStash schedule of a cron trigger (Upstash signature)
//   POST /internal/scheduled-runs/:id/fire   QStash message of a scheduled run, at its time (Upstash signature)
//   POST /internal/events/run-finished       QStash message from the runner (or the app) when a run ends (Upstash signature)
//   POST /internal/events/run-node           QStash message from the runner: the run reached another node (at most every 5 s per run)
//   POST /internal/events/emit               node `core.emit_event` of a run: start the `custom` triggers of the name (signed by the runner)
//   POST /internal/runs/call-workflow        node `core.run_workflow` of a run: start the run it waits for (signed by the runner)
//   POST /internal/runs/cancel-called        an attempt of that node gave up: cancel its run (signed by the runner)
//   POST /internal/events/system             a platform event of a workspace (`credits.low`): its `custom` triggers (signed by the app)
//   POST /internal/events/email              the app saved an email of an email inbox: its `email.received` triggers (bearer INGRESS_API_TOKEN)
//   email()                                  Cloudflare Email Routing of the inbox domain (`*@xaas.im`): see email-inbox.ts
//   POST /internal/callbacks/deliver         QStash: one attempt to POST an event of a run to a status callback (Upstash signature)
//   POST /triggers/:id/fire                  "Fire now" from the xaas-workflows app (bearer token)
//   POST /dispatch-queued                    the app's sweep: start queued runs whose workflow has a free slot, and hand over
//                                            runs that took a slot but never reached the runner, end those whose engine is gone (bearer token)
//   POST /runs                               manual run from the xaas-workflows app (bearer token)
//   POST /callbacks/:nodeRunId/:attempt      result of an async node (signed URL the runner gave the node)
//   POST /hooks/telegram/:botId              updates of a bot whose connection emits events (secret_token of setWebhook)
//   GET  /hooks/facebook                     verification of the Facebook app's Page webhook (verify token)
//   POST /hooks/facebook                     Page webhook deliveries: comments, Messenger, leads (X-Hub-Signature-256)
//   GET|POST /hooks/facebook-app/:appId/:token  the same for a Page through the person's own Meta app (token in the URL)
//   GET|POST /v1/folders|files|uploads/...   file API: workspace files with the key of an authentication, passed to the app (file-api.ts)
// Database access is plain SQL: the tables are owned and migrated by the xaas-workflows app.

import { Receiver } from "@upstash/qstash";
import { Hono, type Context } from "hono";
import { CALL_BUDGET_MS, callAnswer, failUnstartedCall, isCallable, isKeyTaken, parseIdempotencyKey, runCall, runOfKey } from "./call";
import { sameSecret } from "./crypto";
import { connect, databaseUrl, type Sql } from "./db";
import { cancelCalledRuns, cancelOrphans, handleCallWorkflow } from "./called-runs";
import { handleCallback } from "./callbacks";
import { emitConnectionEvent, facebookAppWebhookToken, facebookEvents, facebookSignatureValid, learnTelegramChat, sha256Hex, telegramChatOf, telegramEvent, touchSubscription } from "./connection-events";
import { emitSignatureValid, handleEmit, handleSystemEvent, SYSTEM_EVENTS, type SystemEvent } from "./emit";
import { emitInboxEmail, receiveEmail } from "./email-inbox";
import { handleRunFinished } from "./events";
import { handleFileApi } from "./file-api";
import { fireWithFile, handleFileEvent, readFileMessage } from "./file-events";
import { authenticate, calledOn, fireTrigger, insertCallRun, isApiTrigger, loadTriggerById, loadTriggerByToken, logTriggerEvent, prepareFire, refuse, type Call, type FireOutcome, type TriggerRow } from "./fire";
import { cancelScheduledRun, fireScheduledRun, parseRunAt, readScheduledRun, scheduleCall } from "./scheduled";
import { announceRunStarted, deliverRunEvent, scheduleDeliveries } from "./deliveries";
import { statusUrlOf, waitForRunResult } from "./results";
import { hasCredits } from "./credits";
import { stopEngine, sweepEngine } from "./engine";
import { dispatchQueued, environmentExists, rescueStranded, startRun, type Bindings, type NewRun } from "./runs";

/** Largest request body accepted. The body becomes the run input. */
const MAX_BODY_BYTES = 256 * 1024;

/** Longest `?wait=` of `GET /api/:token/runs/:runId`, in seconds. */
const MAX_WAIT_SECONDS = 30;

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

/** Parses a request body as a JSON object; an empty body is `{}`. */
type ParsedBody = { ok: true; value: Record<string, unknown> } | { ok: false; error: string; status: 400 | 413 };

function parseJsonObject(raw: string): ParsedBody {
  if (raw.length > MAX_BODY_BYTES) return { ok: false, error: "payload_too_large", status: 413 };
  if (!raw.trim()) return { ok: true, value: {} };
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    return { ok: false, error: "invalid_json", status: 400 };
  }
  if (!isRecord(value)) return { ok: false, error: "body_must_be_a_json_object", status: 400 };
  return { ok: true, value };
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** Verifies the Upstash signature of a QStash delivery and returns the body, or a response to send back. */
async function verifiedQstashBody(c: { env: Bindings; req: { header(name: string): string | undefined; text(): Promise<string> } }): Promise<{ body: string } | { error: string; status: 401 | 503 }> {
  const { QSTASH_CURRENT_SIGNING_KEY: currentSigningKey, QSTASH_NEXT_SIGNING_KEY: nextSigningKey } = c.env;
  if (!currentSigningKey || !nextSigningKey) return { error: "qstash_not_configured", status: 503 };
  const signature = c.req.header("upstash-signature");
  if (!signature) return { error: "missing_signature", status: 401 };
  const body = await c.req.text();
  const valid = await new Receiver({ currentSigningKey, nextSigningKey }).verify({ signature, body }).catch(() => false);
  return valid ? { body } : { error: "invalid_signature", status: 401 };
}

function hasApiToken(env: Bindings, header: string | undefined): boolean {
  const tokens = [env.INGRESS_API_TOKEN, env.INGRESS_API_TOKEN_NEXT].filter((token): token is string => Boolean(token));
  return tokens.some((token) => sameSecret(header ?? "", `Bearer ${token}`));
}

/** The HTTP answer for what firing a trigger did. `statusUrl`: an API trigger's call, where the caller reads the result. */
function answer(outcome: FireOutcome, statusUrl?: (runId: string) => string): { body: Record<string, unknown>; status: 200 | 202 | 401 | 402 | 409 | 422 | 429 } {
  if (outcome.kind === "started") return { body: { status: outcome.queued ? "queued" : "accepted", runId: outcome.runId, no: outcome.no, ...(statusUrl ? { statusUrl: statusUrl(outcome.runId) } : {}) }, status: 202 };
  if (outcome.kind === "rejected") {
    if (outcome.reason === "filter_not_matched") return { body: { status: "ignored", reason: outcome.reason }, status: 200 };
    if (outcome.reason === "invalid_input") return { body: { status: "rejected", reason: outcome.reason, problems: outcome.problems }, status: 422 };
    return { body: { status: "rejected", reason: outcome.reason }, status: outcome.status === 422 ? 422 : outcome.status };
  }
  return { body: { status: "skipped", reason: outcome.reason }, status: 409 };
}

const app = new Hono<{ Bindings: Bindings; Variables: { sql: Sql } }>();

// One database handle per request, closed once the request is done (a Worker cannot reuse a socket across requests).
// The handler is also kept alive with `waitUntil`: when the caller hangs up (the app gives up after its timeout, a
// webhook client goes away), Cloudflare cancels the request, and a run already written but not yet handed to the runner
// would be left behind. With it the work goes on, for up to 30 seconds after the caller left.
app.use(async (c, next) => {
  const sql = connect(databaseUrl(c.env));
  c.set("sql", sql);
  const work = next();
  c.executionCtx.waitUntil(work.catch(() => undefined));
  try {
    await work;
  } finally {
    c.executionCtx.waitUntil(sql.end());
  }
});

app.get("/health", (c) => c.json({ ok: true }));

app.onError((error, c) => {
  console.error("[ingress]", c.req.method, c.req.path, error);
  // 500 makes QStash retry a delivery.
  return c.json({ error: "could_not_start_run" }, 500);
});

// The file API (milestone 24 of the app): the key of an authentication, its rate limit, then the app does the work.
app.on(["GET", "POST"], "/v1/*", (c) => handleFileApi(c.var.sql, c.env, c.req.raw));

type CallContext = Context<{ Bindings: Bindings; Variables: { sql: Sql } }>;

/** A call of a trigger that passed its authentication, or the answer to send back. */
async function acceptCall(c: CallContext, route: "wh" | "api"): Promise<{ trigger: TriggerRow; token: string; url: URL; call: Call & { authenticationId: string | null } } | Response> {
  const sql = c.var.sql;
  const token = c.req.param("token") ?? "";
  const trigger = calledOn(await loadTriggerByToken(sql, token), route);
  if (!trigger) return c.json({ error: "not_found" }, 404);

  // The raw text is what a signature covers: read it once, check it, then parse.
  const raw = await c.req.text();
  if (raw.length > MAX_BODY_BYTES) return c.json({ error: "payload_too_large" }, 413);
  const url = new URL(c.req.url);
  const { problem, authenticationId } = await authenticate(sql, c.env, trigger, { method: "POST", path: url.pathname, rawBody: raw, headers: c.req.raw.headers });
  if (problem) {
    await logTriggerEvent(sql, trigger, "rejected", problem, null);
    return c.json({ error: problem }, 401);
  }
  const body = parseJsonObject(raw);
  if (!body.ok) return c.json({ error: body.error }, body.status);

  const query = Object.fromEntries(url.searchParams);
  // An API trigger may name its environment (`?env=staging`); both may name where its run's events go (`X-Xaas-Callback-Url`).
  const call = { body: body.value, headers: c.req.raw.headers, query, source: "webhook" as const, env: route === "api" ? (query.env ?? null) : null, callbackUrl: c.req.header("x-xaas-callback-url") ?? null, authenticationId };
  return { trigger, token, url, call };
}

// Webhook triggers only: the run is started in the background and its result is not returned.
app.post("/wh/:token", async (c) => {
  const accepted = await acceptCall(c, "wh");
  if (accepted instanceof Response) return accepted;
  if (c.req.header("x-xaas-run-at") !== undefined) return c.json({ error: "run_at_needs_an_api_trigger" }, 400);
  const { body: out, status } = answer(await fireTrigger(c.var.sql, c.env, accepted.trigger, accepted.call));
  return c.json(out, status);
});

// An API trigger starts a run in the background; the caller reads its result with `statusUrl`.
app.post("/api/:token/start", async (c) => {
  const sql = c.var.sql;
  const accepted = await acceptCall(c, "api");
  if (accepted instanceof Response) return accepted;
  const { trigger, token, url, call } = accepted;

  // `X-Xaas-Run-At`: the call is checked now, then kept and started once at that time.
  const runAtHeader = c.req.header("x-xaas-run-at");
  if (runAtHeader !== undefined) {
    const runAt = parseRunAt(runAtHeader);
    if (!runAt.ok) return c.json({ status: "rejected", reason: runAt.error }, 422);
    const prepared = await prepareFire(sql, trigger, call, c.env);
    if (prepared.kind !== "ready") {
      const { body: out, status } = answer(prepared);
      return c.json(out, status);
    }
    const origin = c.env.PUBLIC_URL?.replace(/\/$/, "") || url.origin;
    const scheduled = await scheduleCall(sql, c.env, trigger, { prepared, body: call.body, runAt: runAt.at, authenticationId: call.authenticationId, origin });
    return c.json({ status: "scheduled", scheduledRunId: scheduled.id, runAt: scheduled.runAt.toISOString(), statusUrl: `${url.origin}/api/${token}/scheduled-runs/${scheduled.id}` }, 202);
  }

  const { body: out, status } = answer(await fireTrigger(sql, c.env, trigger, call), (runId) => statusUrlOf(url.origin, token, runId));
  return c.json(out, status);
});

// An API trigger runs its workflow inside this request and answers with the result (`call.ts`).
app.post("/api/:token/call", async (c) => {
  const sql = c.var.sql;
  const deadline = Date.now() + CALL_BUDGET_MS;
  const accepted = await acceptCall(c, "api");
  if (accepted instanceof Response) return accepted;
  const { trigger, token, url, call } = accepted;
  if (c.req.header("x-xaas-run-at") !== undefined) return c.json({ error: "run_at_needs_start" }, 400);
  const idempotency = parseIdempotencyKey(c.req.header("idempotency-key"));
  if (!idempotency.ok) return c.json({ error: "invalid_idempotency_key" }, 400);
  if (!c.env.RUNNER || !c.env.CALLBACK_SIGNING_KEY) return c.json({ error: "call_not_configured" }, 503);

  const refused = (outcome: FireOutcome) => {
    const { body: out, status } = answer(outcome);
    return c.json(out, status);
  };
  const prepared = await prepareFire(sql, trigger, call, c.env);
  if (prepared.kind !== "ready") return refused(prepared);

  /** The run a repeated key already started: its result, waited for while the time lasts. */
  const repeated = async () => {
    if (!idempotency.key) return null;
    const known = await runOfKey(sql, trigger.id, idempotency.key, { body: call.body, env: prepared.runEnv });
    if (!known) return null;
    if (!known.same) return c.json({ status: "rejected", reason: "idempotency_key_reused" }, 422);
    const statusUrl = statusUrlOf(url.origin, token, known.runId);
    const result = await waitForRunResult(sql, { triggerId: trigger.id, runId: known.runId, statusUrl, seconds: Math.max(0, Math.floor((deadline - Date.now()) / 1000)) });
    if (!result) return null;
    const { body: out, status } = callAnswer({ runId: result.runId, no: result.no, statusUrl }, result);
    return c.json(out, status);
  };
  const before = await repeated();
  if (before) return before;

  if (!trigger.call_enabled) return refused(await refuse(sql, trigger, prepared, { kind: "skipped", reason: "call_not_enabled" }));
  if (!(await isCallable(sql, prepared.versionId))) return refused(await refuse(sql, trigger, prepared, { kind: "skipped", reason: "workflow_not_callable" }));

  let created: Awaited<ReturnType<typeof insertCallRun>>;
  try {
    created = await insertCallRun(sql, trigger, prepared, { authenticationId: call.authenticationId, idempotencyKey: idempotency.key });
  } catch (error) {
    const other = isKeyTaken(error) ? await repeated() : null;
    if (other) return other;
    throw error;
  }
  if (created.kind !== "created") return refused(created);

  const { runId, no } = created;
  const running = runCall(c.env, runId, deadline - Date.now());
  // The run goes on for a while when the caller hangs up.
  c.executionCtx.waitUntil(running);
  const [outcome] = await Promise.all([running, announceRunStarted(sql, c.env, runId)]);
  if (!outcome) await failUnstartedCall(sql, runId);
  const { body: out, status } = callAnswer({ runId, no, statusUrl: statusUrlOf(url.origin, token, runId) }, outcome);
  return c.json(out, status);
});

// The state and result of a run an API trigger started. `?wait=<1-30>` holds the answer until the run ends or that many
// seconds pass. Same authentication as a call: bearer, or HMAC over `<timestamp>.GET.<path>.` (an empty body; `authenticate`).
app.get("/api/:token/runs/:runId", async (c) => {
  const sql = c.var.sql;
  const token = c.req.param("token");
  const runId = c.req.param("runId");
  const trigger = await loadTriggerByToken(sql, token);
  if (!trigger || !isApiTrigger(trigger) || !UUID.test(runId)) return c.json({ error: "not_found" }, 404);
  const url = new URL(c.req.url);
  const { problem } = await authenticate(sql, c.env, trigger, { method: "GET", path: url.pathname, rawBody: "", headers: c.req.raw.headers });
  if (problem) return c.json({ error: problem }, 401);

  const wait = url.searchParams.get("wait");
  const seconds = wait === null ? 0 : Number(wait);
  if (!Number.isInteger(seconds) || seconds < 0 || seconds > MAX_WAIT_SECONDS) return c.json({ error: `wait_must_be_0_to_${MAX_WAIT_SECONDS}` }, 400);
  const result = await waitForRunResult(sql, { triggerId: trigger.id, runId, statusUrl: statusUrlOf(url.origin, token, runId), seconds });
  if (!result) return c.json({ error: "not_found" }, 404);
  return c.json(result);
});

// A scheduled run of an API trigger, read or cancelled by its caller with the trigger's authentication (HMAC signs an empty body).
app.on(["GET", "DELETE"], "/api/:token/scheduled-runs/:id", async (c) => {
  const sql = c.var.sql;
  const token = c.req.param("token");
  const id = c.req.param("id");
  const trigger = await loadTriggerByToken(sql, token);
  if (!trigger || !isApiTrigger(trigger) || !UUID.test(id)) return c.json({ error: "not_found" }, 404);
  const url = new URL(c.req.url);
  const { problem } = await authenticate(sql, c.env, trigger, { method: c.req.method, path: url.pathname, rawBody: "", headers: c.req.raw.headers });
  if (problem) return c.json({ error: problem }, 401);

  const withRun = <T extends { runId?: string }>(view: T) => (view.runId ? { ...view, runStatusUrl: statusUrlOf(url.origin, token, view.runId) } : view);
  if (c.req.method === "DELETE") {
    const result = await cancelScheduledRun(sql, c.env, trigger.id, id);
    if (result.cancelled) return c.json({ status: "cancelled", scheduledRunId: id });
    if (!result.view) return c.json({ error: "not_found" }, 404);
    // Too late: it started, did not start, or was cancelled already.
    return c.json({ error: "not_cancellable", ...withRun(result.view) }, 409);
  }
  const view = await readScheduledRun(sql, trigger.id, id);
  if (!view) return c.json({ error: "not_found" }, 404);
  return c.json(withRun(view));
});

app.post("/internal/scheduled-runs/:id/fire", async (c) => {
  const checked = await verifiedQstashBody(c);
  if ("error" in checked) return c.json({ error: checked.error }, checked.status);
  const id = c.req.param("id");
  // Gone or malformed: 200, a retry would not change it.
  if (!UUID.test(id)) return c.json({ status: "ignored" });
  return c.json(await fireScheduledRun(c.var.sql, c.env, id));
});

app.post("/internal/triggers/:id/fire", async (c) => {
  const checked = await verifiedQstashBody(c);
  if ("error" in checked) return c.json({ error: checked.error }, checked.status);

  const triggerId = c.req.param("id");
  if (!UUID.test(triggerId)) return c.json({ status: "not_found" });
  const sql = c.var.sql;
  const trigger = await loadTriggerById(sql, triggerId);
  // A trigger that is gone answers 200: a retry would not change the outcome.
  if (!trigger) return c.json({ status: "not_found" });
  return c.json(await fireTrigger(sql, c.env, trigger, { body: {}, source: "schedule" }));
});

app.post("/internal/events/run-finished", async (c) => {
  const checked = await verifiedQstashBody(c);
  if ("error" in checked) return c.json({ error: checked.error }, checked.status);
  let message: { runId?: unknown; callbackOnly?: unknown };
  try {
    message = JSON.parse(checked.body) as typeof message;
  } catch {
    return c.json({ error: "invalid_json" }, 400);
  }
  const runId = message.runId;
  if (typeof runId !== "string" || !UUID.test(runId)) return c.json({ error: "runId_must_be_a_uuid" }, 400);
  return c.json(await handleRunFinished(c.var.sql, c.env, runId, { ingressOrigin: new URL(c.req.url).origin, callbackOnly: message.callbackOnly === true }));
});

// One attempt to POST the result of a run to its callback URL (`results.ts`); QStash retries a 502.
// The runner reports that a run reached another node (or started waiting): `run.node` to the status callbacks that
// follow nodes, carrying where the run is when this message arrives. Nothing once the run has ended (`run.finished` says it).
app.post("/internal/events/run-node", async (c) => {
  const checked = await verifiedQstashBody(c);
  if ("error" in checked) return c.json({ error: checked.error }, checked.status);
  let runId: unknown;
  try {
    runId = (JSON.parse(checked.body) as { runId?: unknown }).runId;
  } catch {
    return c.json({ error: "invalid_json" }, 400);
  }
  if (typeof runId !== "string" || !UUID.test(runId)) return c.json({ error: "runId_must_be_a_uuid" }, 400);
  const sql = c.var.sql;
  const [run] = await sql`select status from runs where id = ${runId}::uuid`;
  if (!run || run.status !== "running") return c.json({ status: "not_running" });
  const sent = await scheduleDeliveries(sql, c.env, { runId, event: "run.node", origin: c.env.PUBLIC_URL || new URL(c.req.url).origin });
  return c.json({ status: "ok", sent });
});

app.post("/internal/callbacks/deliver", async (c) => {
  const checked = await verifiedQstashBody(c);
  if ("error" in checked) return c.json({ error: checked.error }, checked.status);
  let deliveryId: unknown;
  try {
    deliveryId = (JSON.parse(checked.body) as { deliveryId?: unknown }).deliveryId;
  } catch {
    return c.json({ error: "invalid_json" }, 400);
  }
  // A message of the result callback before milestone 19 (`callbackId`) has nothing left to deliver.
  if (typeof deliveryId !== "string" || !UUID.test(deliveryId)) return c.json({ skipped: "not_a_delivery" });
  const retried = Number(c.req.header("upstash-retried") ?? "0");
  const delivery = await deliverRunEvent(c.var.sql, c.env, { deliveryId, ingressOrigin: c.env.PUBLIC_URL || new URL(c.req.url).origin, retried: Number.isFinite(retried) ? retried : 0 });
  return c.json(delivery.body, delivery.status);
});

// A run's node `core.emit_event` (milestone 20), signed by the runner with CALLBACK_SIGNING_KEY. The answer (what each
// listening trigger did) is the node's output. Its payload may be 256 KB, so the body may be a little bigger than a call's.
app.post("/internal/events/emit", async (c) => {
  if (!c.env.CALLBACK_SIGNING_KEY) return c.json({ error: "signing_key_not_configured" }, 503);
  const raw = await c.req.text();
  if (raw.length > MAX_BODY_BYTES + 16 * 1024) return c.json({ error: "payload_too_large" }, 413);
  if (!(await emitSignatureValid(c.env.CALLBACK_SIGNING_KEY, c.req.header("x-xaas-timestamp"), c.req.header("x-xaas-signature"), raw))) return c.json({ error: "invalid_signature" }, 401);
  let message: Record<string, unknown>;
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!isRecord(parsed)) return c.json({ error: "body_must_be_a_json_object" }, 400);
    message = parsed;
  } catch {
    return c.json({ error: "invalid_json" }, 400);
  }
  const { runId, nodeRunId, event, payload } = message;
  if (typeof runId !== "string" || !UUID.test(runId) || typeof nodeRunId !== "string" || !UUID.test(nodeRunId)) return c.json({ error: "ids_must_be_uuids" }, 400);
  if (typeof event !== "string" || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,99}$/.test(event)) return c.json({ error: "invalid_event_name" }, 400);
  if (!isRecord(payload)) return c.json({ error: "payload_must_be_a_json_object" }, 400);
  const answer = await handleEmit(c.var.sql, c.env, { runId, nodeRunId, event, payload });
  return answer ? c.json(answer) : c.json({ error: "not_found" }, 404);
});

/** The JSON body of a call the runner signed with CALLBACK_SIGNING_KEY (`emitSignatureValid`), or the answer that refuses it. */
async function runnerMessage(c: Context<{ Bindings: Bindings; Variables: { sql: Sql } }>): Promise<{ message: Record<string, unknown> } | { refusal: Response }> {
  if (!c.env.CALLBACK_SIGNING_KEY) return { refusal: c.json({ error: "signing_key_not_configured" }, 503) };
  const raw = await c.req.text();
  if (raw.length > MAX_BODY_BYTES + 16 * 1024) return { refusal: c.json({ error: "payload_too_large" }, 413) };
  if (!(await emitSignatureValid(c.env.CALLBACK_SIGNING_KEY, c.req.header("x-xaas-timestamp"), c.req.header("x-xaas-signature"), raw))) return { refusal: c.json({ error: "invalid_signature" }, 401) };
  try {
    const message: unknown = JSON.parse(raw);
    return isRecord(message) ? { message } : { refusal: c.json({ error: "body_must_be_a_json_object" }, 400) };
  } catch {
    return { refusal: c.json({ error: "invalid_json" }, 400) };
  }
}

const isUuid = (value: unknown): value is string => typeof value === "string" && UUID.test(value);
const isAttempt = (value: unknown): value is number => typeof value === "number" && Number.isInteger(value) && value >= 1;

// A run's node `core.run_workflow` (milestone 69) asks for the run of another workflow it then waits for.
app.post("/internal/runs/call-workflow", async (c) => {
  const read = await runnerMessage(c);
  if ("refusal" in read) return read.refusal;
  const { runId, nodeRunId, attempt, workflowId, input } = read.message;
  if (!isUuid(runId) || !isUuid(nodeRunId) || !isUuid(workflowId)) return c.json({ error: "ids_must_be_uuids" }, 400);
  if (!isAttempt(attempt)) return c.json({ error: "attempt_must_be_a_positive_integer" }, 400);
  if (!isRecord(input)) return c.json({ error: "input_must_be_a_json_object" }, 400);
  const answer = await handleCallWorkflow(c.var.sql, c.env, { runId, nodeRunId, attempt, workflowId, input });
  return answer ? c.json(answer) : c.json({ error: "not_waiting" }, 409);
});

// An attempt of that node stopped waiting (its max wait is over) while its run goes on.
app.post("/internal/runs/cancel-called", async (c) => {
  const read = await runnerMessage(c);
  if ("refusal" in read) return read.refusal;
  const { nodeRunId, attempt } = read.message;
  if (!isUuid(nodeRunId) || !isAttempt(attempt)) return c.json({ error: "invalid_target" }, 400);
  await cancelCalledRuns(c.env, { nodeRunId, attempt });
  return c.json({ ok: true });
});

// A platform event about a workspace (milestone 32.11: `credits.low`, `credits.exhausted`), signed by the app with
// CALLBACK_SIGNING_KEY: start the workspace's `custom` triggers of that name.
app.post("/internal/events/system", async (c) => {
  if (!c.env.CALLBACK_SIGNING_KEY) return c.json({ error: "signing_key_not_configured" }, 503);
  const raw = await c.req.text();
  if (raw.length > 64 * 1024) return c.json({ error: "payload_too_large" }, 413);
  if (!(await emitSignatureValid(c.env.CALLBACK_SIGNING_KEY, c.req.header("x-xaas-timestamp"), c.req.header("x-xaas-signature"), raw))) return c.json({ error: "invalid_signature" }, 401);
  let message: Record<string, unknown>;
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!isRecord(parsed)) return c.json({ error: "body_must_be_a_json_object" }, 400);
    message = parsed;
  } catch {
    return c.json({ error: "invalid_json" }, 400);
  }
  const { workspaceId, event, id, payload } = message;
  if (typeof workspaceId !== "string" || !UUID.test(workspaceId)) return c.json({ error: "workspace_id_must_be_a_uuid" }, 400);
  if (typeof event !== "string" || !(SYSTEM_EVENTS as readonly string[]).includes(event)) return c.json({ error: "unknown_event" }, 400);
  if (typeof id !== "string" || !/^[A-Za-z0-9._:-]{1,120}$/.test(id)) return c.json({ error: "invalid_id" }, 400);
  if (!isRecord(payload)) return c.json({ error: "payload_must_be_a_json_object" }, 400);
  return c.json(await handleSystemEvent(c.var.sql, c.env, { workspaceId, event: event as SystemEvent, id, payload }));
});

// The app saved an email that reached an email inbox (milestone 44): start the inbox's `email.received` triggers.
app.post("/internal/events/email", async (c) => {
  if (!hasApiToken(c.env, c.req.header("authorization"))) return c.json({ error: "unauthorized" }, 401);
  const raw = await c.req.text();
  if (raw.length > 1024 * 1024) return c.json({ error: "payload_too_large" }, 413);
  const body = parseJsonObject(raw);
  if (!body.ok) return c.json({ error: body.error }, body.status);
  const { connectionId, key, receivedAt, data } = body.value;
  if (typeof connectionId !== "string" || !UUID.test(connectionId)) return c.json({ error: "connectionId_must_be_a_uuid" }, 400);
  if (typeof key !== "string" || !/^[A-Za-z0-9:-]{1,120}$/.test(key)) return c.json({ error: "invalid_key" }, 400);
  const at = typeof receivedAt === "string" ? new Date(receivedAt) : new Date();
  if (Number.isNaN(at.getTime())) return c.json({ error: "invalid_received_at" }, 400);
  if (!isRecord(data)) return c.json({ error: "data_must_be_a_json_object" }, 400);
  return c.json(await emitInboxEmail(c.var.sql, c.env, { connectionId, key, receivedAt: at, data }));
});

app.post("/internal/events/file", async (c) => {
  const checked = await verifiedQstashBody(c);
  if ("error" in checked) return c.json({ error: checked.error }, checked.status);
  const body = parseJsonObject(checked.body);
  if (!body.ok) return c.json({ error: body.error }, body.status);
  const message = readFileMessage(body.value);
  if (typeof message === "string") return c.json({ error: message }, 400);
  return c.json(await handleFileEvent(c.var.sql, c.env, message));
});

app.post("/triggers/:id/fire-file", async (c) => {
  if (!hasApiToken(c.env, c.req.header("authorization"))) return c.json({ error: "unauthorized" }, 401);
  const triggerId = c.req.param("id");
  if (!UUID.test(triggerId)) return c.json({ error: "trigger_id_must_be_a_uuid" }, 400);
  const body = parseJsonObject(await c.req.text());
  if (!body.ok) return c.json({ error: body.error }, body.status);
  const fileId = body.value.fileId;
  if (typeof fileId !== "string" || !UUID.test(fileId)) return c.json({ error: "fileId_must_be_a_uuid" }, 400);
  const triggeredBy = typeof body.value.triggeredBy === "string" && UUID.test(body.value.triggeredBy) ? body.value.triggeredBy : null;
  const sql = c.var.sql;
  const trigger = await loadTriggerById(sql, triggerId);
  if (!trigger || trigger.type !== "event") return c.json({ error: "not_found" }, 404);
  const outcome = await fireWithFile(sql, c.env, trigger, fileId, triggeredBy);
  if (!outcome) return c.json({ error: "file_not_found" }, 404);
  const { body: out, status } = answer(outcome);
  return c.json(out, status);
});

app.post("/triggers/:id/fire", async (c) => {
  if (!hasApiToken(c.env, c.req.header("authorization"))) return c.json({ error: "unauthorized" }, 401);
  const triggerId = c.req.param("id");
  if (!UUID.test(triggerId)) return c.json({ error: "trigger_id_must_be_a_uuid" }, 400);
  const body = parseJsonObject(await c.req.text());
  if (!body.ok) return c.json({ error: body.error }, body.status);
  const triggeredBy = typeof body.value.triggeredBy === "string" && UUID.test(body.value.triggeredBy) ? body.value.triggeredBy : null;
  const input = isRecord(body.value.input) ? body.value.input : {};

  const sql = c.var.sql;
  const trigger = await loadTriggerById(sql, triggerId);
  if (!trigger) return c.json({ error: "not_found" }, 404);
  const env = typeof body.value.env === "string" && body.value.env ? body.value.env : null;
  const { body: out, status } = answer(await fireTrigger(sql, c.env, trigger, { body: input, source: "api", triggeredBy, env }));
  return c.json(out, status);
});

app.post("/callbacks/:nodeRunId/:attempt", async (c) => {
  const nodeRunId = c.req.param("nodeRunId");
  const attempt = Number(c.req.param("attempt"));
  const exp = Number(c.req.query("exp"));
  const sig = c.req.query("sig") ?? "";
  if (!UUID.test(nodeRunId) || !Number.isInteger(attempt) || attempt < 1 || !Number.isInteger(exp) || !sig) return c.json({ error: "invalid_callback_url" }, 400);
  const answer = await handleCallback(c.var.sql, c.env, {
    nodeRunId,
    attempt,
    exp,
    sig,
    body: await c.req.text(),
    contentType: c.req.header("content-type") ?? "",
    headers: c.req.raw.headers,
  });
  return c.json(answer.body, answer.status);
});

app.post("/hooks/telegram/:botId", async (c) => {
  const botId = c.req.param("botId");
  if (!/^\d{1,20}$/.test(botId)) return c.json({ error: "not_found" }, 404);
  const sql = c.var.sql;
  const [subscription] = await sql`select secret_hash from connection_subscriptions where provider = 'telegram' and external_id = ${botId}`;
  // Unknown bot or wrong secret: 401 tells Telegram (and anyone guessing) nothing more.
  const given = c.req.header("x-telegram-bot-api-secret-token") ?? "";
  if (!subscription?.secret_hash || !given || !sameSecret(await sha256Hex(given), subscription.secret_hash)) return c.json({ error: "unauthorized" }, 401);
  const raw = await c.req.text();
  const body = parseJsonObject(raw);
  // Telegram retries what it could not deliver; a body it will send the same way again is answered 200.
  if (!body.ok) return c.json({ ok: true, ignored: body.error });

  await touchSubscription(sql, "telegram", botId);
  const chat = telegramChatOf(body.value);
  if (chat) await learnTelegramChat(sql, botId, chat);
  const event = telegramEvent(botId, body.value);
  if (!event) return c.json({ ok: true, ignored: "not_an_event" });
  // A failure answers 500 (onError), and Telegram delivers the update again.
  return c.json({ ok: true, ...(await emitConnectionEvent(sql, c.env, event)) });
});

app.get("/hooks/facebook", (c) => {
  const token = c.env.FACEBOOK_WEBHOOK_VERIFY_TOKEN;
  if (c.req.query("hub.mode") !== "subscribe" || !token || !sameSecret(c.req.query("hub.verify_token") ?? "", token)) return c.text("forbidden", 403);
  return c.text(c.req.query("hub.challenge") ?? "");
});

app.post("/hooks/facebook", async (c) => {
  const secret = c.env.FACEBOOK_APP_SECRET;
  if (!secret) return c.json({ error: "facebook_not_configured" }, 503);
  const raw = await c.req.text();
  if (raw.length > MAX_BODY_BYTES * 4) return c.json({ error: "payload_too_large" }, 413);
  if (!(await facebookSignatureValid(raw, c.req.header("x-hub-signature-256"), secret))) return c.json({ error: "invalid_signature" }, 401);
  const body = parseJsonObject(raw);
  if (!body.ok) return c.json({ ok: true, ignored: body.error });

  const sql = c.var.sql;
  const events = facebookEvents(body.value, c.env.FACEBOOK_APP_ID);
  for (const page of new Set(events.map((event) => event.account))) await touchSubscription(sql, "facebook-page", page);
  let fired = 0;
  let duplicates = 0;
  // One failing event answers 500 and Facebook sends the whole delivery again: the events already handled are skipped then.
  for (const event of events) {
    const result = await emitConnectionEvent(sql, c.env, event);
    fired += result.fired;
    if (result.duplicate) duplicates++;
  }
  return c.json({ ok: true, events: events.length, duplicates, fired });
});

// A person's own Meta app (provider `facebook-app`): its webhook URL carries a token derived from the App ID, since
// Facebook signs with that app's secret, which the ingress does not hold. The token is also the verify token.
async function ownAppAllowed(env: Bindings, appId: string, token: string): Promise<string | null> {
  const key = env.TRIGGERS_ENCRYPTION_KEY;
  if (!/^\d{5,25}$/.test(appId) || !key) return null;
  return sameSecret(token, await facebookAppWebhookToken(appId, key)) ? appId : null;
}

app.get("/hooks/facebook-app/:appId/:token", async (c) => {
  const appId = await ownAppAllowed(c.env, c.req.param("appId"), c.req.param("token"));
  if (!appId || c.req.query("hub.mode") !== "subscribe" || !sameSecret(c.req.query("hub.verify_token") ?? "", c.req.param("token"))) return c.text("forbidden", 403);
  return c.text(c.req.query("hub.challenge") ?? "");
});

app.post("/hooks/facebook-app/:appId/:token", async (c) => {
  const appId = await ownAppAllowed(c.env, c.req.param("appId"), c.req.param("token"));
  if (!appId) return c.json({ error: "unauthorized" }, 401);
  const raw = await c.req.text();
  if (raw.length > MAX_BODY_BYTES * 4) return c.json({ error: "payload_too_large" }, 413);
  const body = parseJsonObject(raw);
  if (!body.ok) return c.json({ ok: true, ignored: body.error });

  const sql = c.var.sql;
  const events = facebookEvents(body.value, appId, true);
  for (const account of new Set(events.map((event) => event.account))) await touchSubscription(sql, "facebook-app", account);
  let fired = 0;
  let duplicates = 0;
  for (const event of events) {
    const result = await emitConnectionEvent(sql, c.env, event);
    fired += result.fired;
    if (result.duplicate) duplicates++;
  }
  return c.json({ ok: true, events: events.length, duplicates, fired });
});

app.post("/dispatch-queued", async (c) => {
  if (!hasApiToken(c.env, c.req.header("authorization"))) return c.json({ error: "unauthorized" }, 401);
  const sql = c.var.sql;
  // Workflows with runs waiting for a slot.
  const waiting = (await sql`select distinct workflow_id from runs where status = 'queued' and dispatched_at is null and test is null limit 200`) as unknown as { workflow_id: string }[];
  let started = 0;
  for (const { workflow_id } of waiting) started += await dispatchQueued(sql, c.env, workflow_id);
  // Runs that took a slot but never reached the runner (the request handing them over died or got no answer).
  const rescued = await rescueStranded(sql, c.env);
  // Runs a node `core.run_workflow` started and no longer waits for (milestone 69).
  const orphans = await cancelOrphans(sql, c.env);
  // Live runs whose engine stopped without ending them.
  const lost = await sweepEngine(c.env).catch((error) => {
    console.warn("[runs] the engine sweep failed", error instanceof Error ? error.message : error);
    return 0;
  });
  return c.json({ workflows: waiting.length, started, rescued, orphans, lost });
});

// The app cancels a run: no further step of it starts. The app ends the run in the database itself.
app.post("/runs/:id/stop", async (c) => {
  if (!hasApiToken(c.env, c.req.header("authorization"))) return c.json({ error: "unauthorized" }, 401);
  const id = c.req.param("id");
  if (!isUuid(id)) return c.json({ error: "id_must_be_a_uuid" }, 400);
  await stopEngine(c.env, id);
  return c.json({ ok: true });
});

app.post("/runs", async (c) => {
  if (!c.env.INGRESS_API_TOKEN && !c.env.INGRESS_API_TOKEN_NEXT) return c.json({ error: "api_token_not_configured" }, 503);
  if (!hasApiToken(c.env, c.req.header("authorization"))) return c.json({ error: "unauthorized" }, 401);

  const body = parseJsonObject(await c.req.text());
  if (!body.ok) return c.json({ error: body.error }, body.status);

  const workflowId = body.value.workflowId;
  const input = body.value.input ?? {};
  if (typeof workflowId !== "string" || !UUID.test(workflowId)) return c.json({ error: "workflowId_must_be_a_uuid" }, 400);
  if (!isRecord(input)) return c.json({ error: "input_must_be_a_json_object" }, 400);
  // The raw call data a test run of the editor gives to `{{ trigger… }}` (a real run from the app has none); optional.
  const triggerData = body.value.triggerData ?? null;
  if (triggerData !== null && !isRecord(triggerData)) return c.json({ error: "triggerData_must_be_a_json_object" }, 400);

  // Who started it, which run it repeats, which environment and (to repeat a run) which version; all optional.
  const optionalUuid = (value: unknown) => (typeof value === "string" && UUID.test(value) ? value : value === undefined || value === null ? null : false);
  const triggeredBy = optionalUuid(body.value.triggeredBy);
  const retryOf = optionalUuid(body.value.retryOf);
  const versionId = optionalUuid(body.value.workflowVersionId);
  if (triggeredBy === false || retryOf === false || versionId === false) return c.json({ error: "ids_must_be_uuids" }, 400);
  // A test run of the draft (from the editor): `{ nodeId?, outputRefs? }` (`outputs` from an older app). It uses a draft version, so the workflow need not be published.
  const test = body.value.test ?? null;
  if (test !== null && (!isRecord(test) || (test.nodeId !== undefined && typeof test.nodeId !== "string") || (test.outputs !== undefined && !isRecord(test.outputs)) || (test.outputRefs !== undefined && !isRecord(test.outputRefs)))) return c.json({ error: "test_must_be_an_object" }, 400);
  if (test && !versionId) return c.json({ error: "test_needs_a_draft_version" }, 400);
  // Tests in the editor default to staging, every other run to production; any environment of the workspace may be asked for.
  const env = typeof body.value.env === "string" && body.value.env ? body.value.env : test ? "staging" : "production";

  const sql = c.var.sql;
  const [workflow] = await sql`select workspace_id, current_version_id, max_active_runs, queue_cap from workflows where id = ${workflowId}`;
  if (!workflow) return c.json({ error: "not_found" }, 404);
  if (!(await environmentExists(sql, workflow.workspace_id, env))) return c.json({ error: "unknown_environment" }, 400);
  if (!workflow.current_version_id && !test) return c.json({ error: "workflow_not_published" }, 409);
  // No credits left: no run. An editor test still starts: it pays no node run fee, and a built-in key call is refused on its own.
  if (!test && !(await hasCredits(sql, c.env, workflow.workspace_id))) return c.json({ error: "credits_exhausted" }, 402);
  if (versionId) {
    const [version] = await sql`select 1 as ok from workflow_versions where id = ${versionId} and workflow_id = ${workflowId} and status = ${test ? "draft" : "published"}`;
    if (!version) return c.json({ error: "version_not_found" }, 404);
  }

  const inserted = await startRun(sql, c.env, {
    workspaceId: workflow.workspace_id,
    workflowId,
    workflowVersionId: versionId ?? workflow.current_version_id,
    test: test as NewRun["test"],
    triggerId: null,
    triggerType: retryOf ? "retry" : "manual",
    input,
    triggerData,
    triggeredBy,
    retryOf,
    env,
    // A run from the Run button (or a retry) takes a slot of the workflow and always queues; an editor test takes none.
    concurrency: test ? undefined : { workflowId, whenFull: "queue", max: workflow.max_active_runs === null ? null : Number(workflow.max_active_runs), queueCap: Number(workflow.queue_cap) },
  });
  if (!inserted) return c.json({ error: "queue_full" }, 429);
  return c.json({ status: inserted.dispatched ? "accepted" : "queued", runId: inserted.runId }, 202);
});

export default {
  fetch: app.fetch,
  // Cloudflare Email Routing: an email to an inbox address (milestone 44). One database handle for it, closed after.
  async email(message: ForwardableEmailMessage, env: Bindings, ctx: ExecutionContext) {
    const sql = connect(databaseUrl(env));
    try {
      // Kept alive like a request (see the middleware above): the run of the email must not die with the delivery.
      const work = receiveEmail(sql, env, message);
      ctx.waitUntil(work.catch(() => undefined));
      await work;
    } finally {
      ctx.waitUntil(sql.end());
    }
  },
} satisfies ExportedHandler<Bindings>;
