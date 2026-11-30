import assert from "node:assert/strict";
import { test } from "node:test";
import { keyIdOf, signEnvelope } from "./file-api";

test("signs the envelope like the app checks it (keep in sync with xaas-workflows/lib/file-api/utils/file-api.test.ts)", async () => {
  const vector = "sha256=b2f25ed5d3cf2c538a616587e7a3885ae4b70aa37106eb30ef5ca3be4e41fd39";
  assert.equal(await signEnvelope(["test-token"], "1800000000", '{"x":1}'), vector);
  // While rotating, one signature per token: the app accepts any of them.
  const both = await signEnvelope(["old-token", "test-token"], "1800000000", '{"x":1}');
  assert.equal(both.split(",").length, 2);
  assert.equal(both.split(",")[1], vector);
});

test("the key id a call names", () => {
  assert.equal(keyIdOf(new Headers({ authorization: "Bearer xa_ab12cd.secret-part" })), "xa_ab12cd");
  assert.equal(keyIdOf(new Headers({ authorization: "Bearer nope" })), null);
  assert.equal(keyIdOf(new Headers({ "x-xaas-key-id": "xa_ab12cd" })), "xa_ab12cd");
  assert.equal(keyIdOf(new Headers({ "x-xaas-key-id": "XA_AB12CD" })), null);
  assert.equal(keyIdOf(new Headers()), null);
});
