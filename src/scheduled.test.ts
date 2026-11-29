import assert from "node:assert/strict";
import { test } from "node:test";
import { parseRunAt } from "./scheduled";

const now = Date.parse("2026-11-29T10:00:00Z");

test("X-Xaas-Run-At takes an ISO time with Z or an offset", () => {
  const at = parseRunAt("2026-12-05T14:30:00+07:00", now);
  assert.ok(at.ok);
  assert.equal(at.ok && at.at.toISOString(), "2026-12-05T07:30:00.000Z");
  assert.ok(parseRunAt("2026-11-29T10:05Z", now).ok);
  assert.ok(parseRunAt("2026-11-29T10:05:00.123+0000", now).ok);
});

test("a time without its zone, or not a time, is refused", () => {
  for (const value of ["2026-12-05T14:30:00", "2026-12-05", "tomorrow", "1765000000", "2026-13-45T99:00:00Z"]) {
    const result = parseRunAt(value, now);
    assert.deepEqual(result, { ok: false, error: "invalid_run_at" }, value);
  }
});

test("at least 1 minute and at most 365 days ahead", () => {
  assert.deepEqual(parseRunAt("2026-11-29T10:00:30Z", now), { ok: false, error: "run_at_too_soon" });
  assert.deepEqual(parseRunAt("2026-11-29T09:00:00Z", now), { ok: false, error: "run_at_too_soon" });
  assert.ok(parseRunAt("2026-11-29T10:01:00Z", now).ok);
  assert.ok(parseRunAt("2027-11-29T10:00:00Z", now).ok);
  assert.deepEqual(parseRunAt("2027-11-29T10:00:01Z", now), { ok: false, error: "run_at_too_far" });
});
