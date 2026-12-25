import assert from "node:assert/strict";
import { test } from "node:test";
import { calledRunBody, cancelCalledRuns, cancelOrphans, cancelRunsCalledBy, handleCallWorkflow, reportToCaller } from "./called-runs";
import { signBody } from "./crypto";
import type { Bindings, Sql } from "./runs";

type Row = Record<string, unknown>;

/** Answers each query with the rows of the first pattern found in its text; keeps the texts asked. */
function fakeSql(answers: [RegExp, Row[]][]) {
  const asked: string[] = [];
  const sql = ((strings: TemplateStringsArray) => {
    const text = strings.join("?");
    asked.push(text);
    return Promise.resolve(answers.find(([pattern]) => pattern.test(text))?.[1] ?? []);
  }) as unknown as Sql;
  return { sql, asked };
}

const ENV = { APP_URL: "https://app.test/", INGRESS_API_TOKEN: "one", INGRESS_API_TOKEN_NEXT: "two" } as unknown as Bindings;
const MESSAGE = { runId: "r1", nodeRunId: "nr1", attempt: 1, workflowId: "wf2", input: {} };
const CALLER = { run_no: 12, test: null, workspace_id: "ws", workflow_id: "wf1", env: "staging", workflow_slug: "main", workflow_name: "Main", node_id: "call_1", node_label: "Call" };
const TARGET = { id: "wf2", name: "Shared", status: "active", current_version_id: "v2", max_active_runs: null, queue_cap: 1000 };
const caller: [RegExp, Row[]] = [/from attempts a join node_runs/, [CALLER]];
const target = (over: Row = {}): [RegExp, Row[]] => [/from workflows\s+where id/, [{ ...TARGET, ...over }]];
const chain = (...ids: string[]): [RegExp, Row[]] => [/with recursive chain/, ids.map((workflow_id) => ({ workflow_id }))];

test("the run reads who started it, like the source of a custom event", () => {
  assert.deepEqual(calledRunBody(MESSAGE, CALLER), {
    source: { run: { id: "r1", no: 12, test: false }, workflow: { id: "wf1", slug: "main", name: "Main" }, node: { id: "call_1", label: "Call" } },
  });
});

test("an attempt that no longer waits starts nothing", async () => {
  assert.equal(await handleCallWorkflow(fakeSql([]).sql, ENV, MESSAGE), null);
});

test("refused: another workspace's workflow, a loop, not published or paused, an input that does not fit", async () => {
  const codeOf = async (answers: [RegExp, Row[]][]) => {
    const answer = await handleCallWorkflow(fakeSql(answers).sql, ENV, MESSAGE);
    return answer?.outcome === "refused" ? answer.code : answer;
  };
  assert.equal(await codeOf([caller]), "WORKFLOW_NOT_FOUND");
  assert.equal(await codeOf([caller, target(), chain("wf1", "wf2")]), "LOOP_DETECTED");
  assert.equal(await codeOf([caller, target({ status: "paused" }), chain("wf1")]), "WORKFLOW_NOT_ACTIVE");
  assert.equal(await codeOf([caller, target({ current_version_id: null }), chain("wf1")]), "WORKFLOW_NOT_ACTIVE");
  const schema: [RegExp, Row[]] = [/inputSchema/, [{ schema: { type: "object", required: ["name"], properties: { name: { type: "string" } } } }]];
  const answer = await handleCallWorkflow(fakeSql([caller, target(), chain("wf1"), schema]).sql, ENV, MESSAGE);
  assert.equal(answer?.outcome === "refused" && answer.code, "INVALID_INPUT");
  assert.ok(answer?.outcome === "refused" && answer.problems?.length);
});

test("an attempt that asks again gets the run it already started", async () => {
  const { sql, asked } = fakeSql([caller, target(), [/from runs where cause_node_run_id/, [{ id: "r2", no: 13, dispatched_at: null }]]]);
  assert.deepEqual(await handleCallWorkflow(sql, ENV, MESSAGE), { outcome: "started", run: { id: "r2", no: 13, queued: true }, workflow: { id: "wf2", name: "Shared" } });
  assert.ok(!asked.some((text) => text.includes("insert into runs")));
});

test("a run nobody called reports nothing; one whose caller stopped waiting neither", async () => {
  assert.equal(await reportToCaller(fakeSql([]).sql, ENV, "r2"), false);
  assert.equal(await reportToCaller(fakeSql([[/select cause_node_run_id/, [{ cause_node_run_id: "nr1", cause_attempt: 1 }]]]).sql, ENV, "r2"), false);
});

test("cancel: signed for the app with its own purpose, one signature per token; a failure throws", async () => {
  const calls: { url: string; init: RequestInit }[] = [];
  const fetcher = (async (url: string, init: RequestInit) => (calls.push({ url, init }), new Response("{}"))) as unknown as typeof fetch;
  await cancelCalledRuns(ENV, { nodeRunId: "nr1", attempt: 2 }, fetcher);
  assert.equal(calls[0].url, "https://app.test/api/internal/cancel-called-runs");
  assert.equal(calls[0].init.body, '{"nodeRunId":"nr1","attempt":2}');
  const headers = calls[0].init.headers as Record<string, string>;
  const signed = `cancel-called-runs.${headers["x-xaas-timestamp"]}.${calls[0].init.body}`;
  assert.equal(headers["x-xaas-signature"], `${await signBody("one", signed)},${await signBody("two", signed)}`);
  await assert.rejects(cancelCalledRuns(ENV, { runId: "r1" }, (async () => new Response("", { status: 500 })) as unknown as typeof fetch), /answered 500/);
  await assert.rejects(cancelCalledRuns({} as Bindings, { runId: "r1" }, fetcher), /APP_URL/);
});

test("the app is not asked when a run left no called run live, nor when the sweep finds no orphan", async () => {
  assert.equal(await cancelRunsCalledBy(fakeSql([]).sql, {} as Bindings, "r1"), false);
  assert.equal(await cancelOrphans(fakeSql([]).sql, {} as Bindings), 0);
});
