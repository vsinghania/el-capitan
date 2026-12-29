const assert = require("node:assert/strict");
const test = require("node:test");
const { readDispatch } = require("./dispatch.js");

function fixture(pages) {
  const requests = [];
  const bru = {
    interpolate: (template) => template.replace("{{brokerApiUrl}}", "http://example.invalid/api").replace("{{brokerApiUser}}", "fixture").replace("{{brokerApiPassword}}", "fixture"),
    sendRequest: async (request) => {
      requests.push(request);
      return { data: (pages.shift() || []).map((notification) => ({ payload: JSON.stringify(notification) })) };
    },
    sleep: async () => {},
  };
  return { bru, requests };
}

test("reads and requeues the notification without acknowledging it", async () => {
  const { bru, requests } = fixture([[{ task_id: "task", dispatch_id: "dispatch" }]]);
  assert.equal(await readDispatch(bru, "queue", "task"), "dispatch");
  assert.equal(requests[0].data.ackmode, "ack_requeue_true");
});

test("rejects an unexpected task even if the expected notification is present", async () => {
  const { bru, requests } = fixture([[{ task_id: "task", dispatch_id: "dispatch" }, { task_id: "other", dispatch_id: "foreign" }]]);
  await assert.rejects(readDispatch(bru, "queue", "task"), /Unexpected task notification/);
  assert.equal(requests[0].data.ackmode, "ack_requeue_true");
});

test("waits for a new dispatch and ignores the previous retry notification", async () => {
  const old = { task_id: "task", dispatch_id: "old" };
  const next = { task_id: "task", dispatch_id: "next" };
  const { bru } = fixture([[old], [old, next, next]]);
  assert.equal(await readDispatch(bru, "queue", "task", "old"), "next");
});
