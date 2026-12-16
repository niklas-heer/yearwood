import test from "node:test";
import assert from "node:assert/strict";
import worker from "./worker.mjs";

const origin = "https://yearwood.nheer.io";
const request = (event, headers = {}, options = {}) =>
  new Request(origin + "/_events/" + event, {
    method: "POST",
    headers: {
      Origin: origin,
      "Sec-Fetch-Site": "same-origin",
      "X-Site-Event": "1",
      ...headers,
    },
    ...options,
  });

test("only fixed same-origin events reach the counter service", async () => {
  const calls = [];
  const env = {
    COUNTERS: {
      record: (...args) => {
        calls.push(args);
        return true;
      },
    },
    EVENT_LIMIT: { limit: () => ({ success: true }) },
  };
  for (const invalid of [
    request("unknown"),
    request("view?ref=ignored"),
    request("view", { Origin: "https://other.example" }),
    request("view", { "Sec-Fetch-Site": "cross-site" }),
    request("view", { "X-Site-Event": "0" }),
    request("view", {}, { method: "GET" }),
    request("view", {}, { body: "ignored" }),
    request("view", { "Content-Length": "0" }, { body: "ignored" }),
    request("view", { DNT: "1" }),
    request("view", { "Sec-GPC": "1" }),
    request("view", { "User-Agent": "crawler" }),
    new Request("https://localhost/_events/view", request("view")),
  ])
    await worker.fetch(invalid, env);
  assert.deepEqual(calls, []);
  for (const event of [
    "view",
    "engage",
    "play",
    "complete",
    "compare",
    "copy",
    "github",
    "docs",
    "release",
  ]) {
    const response = await worker.fetch(request(event), env);
    assert.equal(response.status, 204);
    assert.deepEqual(calls.pop(), [event]);
  }
  // workerd exposes an empty POST as a stream with Content-Length: 0.
  const empty = request(
    "view",
    { "Content-Length": "0" },
    { body: new Uint8Array() },
  );
  assert.ok(empty.body);
  await worker.fetch(empty, env);
  assert.deepEqual(calls.pop(), ["view"]);

  env.EVENT_LIMIT.limit = () => ({ success: false });
  await worker.fetch(request("view"), env);
  assert.deepEqual(calls, []);
  assert.equal((await worker.fetch(request("play"), {})).status, 503);
});
