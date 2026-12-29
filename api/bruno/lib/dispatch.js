const POLL_LIMIT = 40;
const POLL_DELAY_MS = 500;
const PEEK_COUNT = 20;

// Inspect a private fixture queue without acknowledging anything. HTTP claims exercise
// the lease contract, not RabbitMQ acknowledgement; the real SDK integration tests
// cover the latter. The retry may still have its original notification in the queue.
async function readDispatch(bru, queue, taskId, previousDispatchId) {
  const request = {
    method: "POST",
    url: bru.interpolate("{{brokerApiUrl}}") + "/queues/%2F/" + encodeURIComponent(queue) + "/get",
    auth: { username: bru.interpolate("{{brokerApiUser}}"), password: bru.interpolate("{{brokerApiPassword}}") },
    data: { count: PEEK_COUNT, ackmode: "ack_requeue_true", encoding: "auto" },
  };
  if (JSON.stringify(request).includes("{{")) {
    throw new Error("Set BROKER_API_URL, BROKER_API_USER and BROKER_API_PASSWORD in api/bruno/.env");
  }
  for (let poll = 0; poll < POLL_LIMIT; poll += 1) {
    const messages = await getMessages(bru, request);
    const dispatches = new Set();
    for (const message of messages) {
      const notification = JSON.parse(message.payload);
      if (notification.task_id !== taskId) {
        throw new Error("Unexpected task notification in the private fixture queue");
      }
      if (typeof notification.dispatch_id !== "string" || notification.dispatch_id.length === 0) {
        throw new Error("The notification has no dispatch ID");
      }
      if (notification.dispatch_id !== previousDispatchId) dispatches.add(notification.dispatch_id);
    }
    if (dispatches.size > 1) throw new Error("Multiple distinct dispatches found for the same task");
    if (dispatches.size === 1) return dispatches.values().next().value;
    await bru.sleep(POLL_DELAY_MS);
  }
  throw new Error("No new notification for the task arrived in its ready queue");
}

// Reports only the status, because the client's error includes the credentials.
async function getMessages(bru, request) {
  let status;
  try {
    const response = await bru.sendRequest(request);
    return response.data;
  } catch (error) {
    status = error.status || (error.response && error.response.status);
  }
  if (status === 404) return [];
  throw new Error("The RabbitMQ management API request failed" + (status ? " with HTTP " + status : ""));
}

module.exports = { readDispatch };
