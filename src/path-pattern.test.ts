import assert from "node:assert/strict";
import { test } from "node:test";
import { matchesPathPattern, pathPatternVariables, resolvePathPattern } from "./path-pattern";

test("* stays inside one folder, ** crosses folders, empty matches everything", () => {
  assert.equal(matchesPathPattern("inbox/*.pdf", "inbox/a.pdf"), true);
  assert.equal(matchesPathPattern("inbox/*.pdf", "inbox/2026/a.pdf"), false);
  assert.equal(matchesPathPattern("inbox/*.pdf", "inbox/a.csv"), false);
  assert.equal(matchesPathPattern("inbox/**/*.pdf", "inbox/a.pdf"), true);
  assert.equal(matchesPathPattern("inbox/**/*.pdf", "inbox/2026/11/a.pdf"), true);
  assert.equal(matchesPathPattern("inbox/**", "inbox/x/y.txt"), true);
  assert.equal(matchesPathPattern("inbox/**", "other/y.txt"), false);
  assert.equal(matchesPathPattern("*.csv", "list.csv"), true);
  assert.equal(matchesPathPattern("*.csv", "lists/list.csv"), false);
  assert.equal(matchesPathPattern("report-?.pdf", "report-1.pdf"), true);
  assert.equal(matchesPathPattern("/inbox/*.pdf", "inbox/a.pdf"), true);
  assert.equal(matchesPathPattern("", "anything/at/all.bin"), true);
  assert.equal(matchesPathPattern(null, "a.txt"), true);
});

test("characters of a name match themselves (dots, brackets, plus)", () => {
  assert.equal(matchesPathPattern("data/report (1).csv", "data/report (1).csv"), true);
  assert.equal(matchesPathPattern("data/a+b.csv", "data/aab.csv"), false);
  assert.equal(matchesPathPattern("data/*.csv", "data/xcsv"), false);
});

test("{{ vars.NAME }} is replaced by the variable's value before the glob is read", () => {
  assert.deepEqual(pathPatternVariables("{{ vars.ROOT }}/{{vars.YEAR}}/*.pdf {{ vars.ROOT }}"), ["ROOT", "YEAR"]);
  assert.deepEqual(pathPatternVariables("inbox/*.pdf"), []);
  assert.equal(resolvePathPattern("{{ vars.ROOT }}/*.pdf", { ROOT: "inbox/2026" }), "inbox/2026/*.pdf");
  assert.equal(resolvePathPattern("{{vars.ROOT}}/{{ vars.YEAR }}/*.pdf", { ROOT: "inbox/", YEAR: 2026 }), "inbox/2026/*.pdf");
  assert.equal(resolvePathPattern("{{ vars.GLOB }}", { GLOB: "lists/**/*.csv" }), "lists/**/*.csv");
  assert.equal(resolvePathPattern("inbox/*.pdf", {}), "inbox/*.pdf");
  assert.equal(resolvePathPattern(null, {}), "");
});

test("a variable without a value, empty or not text matches no file", () => {
  assert.equal(resolvePathPattern("{{ vars.ROOT }}/*.pdf", {}), null);
  assert.equal(resolvePathPattern("{{ vars.ROOT }}/*.pdf", { ROOT: "" }), null);
  assert.equal(resolvePathPattern("{{ vars.ROOT }}/*.pdf", { ROOT: { a: 1 } }), null);
  // Only upper case names are variables: anything else stays as written (and the app refuses it).
  assert.equal(resolvePathPattern("{{ vars.root }}/*.pdf", {}), "{{ vars.root }}/*.pdf");
});
