import assert from "node:assert/strict";
import { test } from "node:test";
import type { CreditRedis } from "./credit-store";
import { hasCredits } from "./credits";
import type { Sql } from "./db";

/** A Redis whose every script answers `answer` (or throws when it is an Error). */
const redisAnswering = (answer: unknown): CreditRedis => ({
  createScript: () => ({
    exec: async () => {
      if (answer instanceof Error) throw answer;
      return answer as never;
    },
  }),
});
const sql = (() => {
  throw new Error("the balance is in Redis");
}) as unknown as Sql;

test("a run starts only with a balance above 0; without Redis it is not checked", async () => {
  assert.equal(await hasCredits(sql, {}, "w", redisAnswering(["ok", 5])), true);
  assert.equal(await hasCredits(sql, {}, "w", redisAnswering(["ok", 0])), false);
  assert.equal(await hasCredits(sql, {}, "w", redisAnswering(["ok", -3_000_000])), false);
  assert.equal(await hasCredits(sql, {}, "w", null), true);
  assert.equal(await hasCredits(sql, {}, "w", redisAnswering(new Error("down"))), true);
});
