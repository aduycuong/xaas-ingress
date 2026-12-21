import assert from "node:assert/strict";
import { test } from "node:test";
import { MAX_EVENT_FILES, payloadOf, readFileMessage } from "./file-events";

const ID = "0192f0c1-2b3c-7d4e-8f5a-6b7c8d9e0f1a";

test("a message about one file, as before milestone 64: its content changed", () => {
  assert.deepEqual(readFileMessage({ fileId: ID, event: "file.updated", causeRunId: null }), { fileIds: [ID], event: "file.updated", causeRunId: null, changed: ["content"], changeId: null });
});

test("one change of several files, with what it touched and its id", () => {
  assert.deepEqual(readFileMessage({ fileIds: [ID, ID], event: "file.updated", causeRunId: ID, changed: ["properties"], changeId: ID }), { fileIds: [ID, ID], event: "file.updated", causeRunId: ID, changed: ["properties"], changeId: ID });
});

test("a wrong message is refused", () => {
  assert.equal(readFileMessage({ event: "file.updated" }), "fileId_must_be_a_uuid");
  assert.equal(readFileMessage({ fileIds: [], event: "file.updated" }), "fileIds_must_be_uuids");
  assert.equal(readFileMessage({ fileIds: Array(MAX_EVENT_FILES + 1).fill(ID), event: "file.updated" }), "fileIds_must_be_uuids");
  assert.equal(readFileMessage({ fileId: ID, event: "file.gone" }), "unknown_event");
  assert.equal(readFileMessage({ fileId: ID, event: "file.updated", changed: ["name"] }), "unknown_change");
  assert.equal(readFileMessage({ fileId: ID, event: "file.updated", changeId: "x" }), "changeId_must_be_a_uuid");
});

test("the payload says what changed; the change id only when there is one", () => {
  const file = { id: ID, workspace_id: ID, folder: "a", name: "b.json", size: 2, mime_type: "application/json", origin: "user", content_version: 3, run_id: null, run_no: null };
  const plain = payloadOf("file.updated", file);
  assert.deepEqual([plain.changed, "change_id" in plain, plain.file.path, plain.file.version], [["content"], false, "a/b.json", 3]);
  assert.deepEqual(payloadOf("file.updated", file, { changed: ["properties"], changeId: ID }).change_id, ID);
});
