const POLL_LIMIT = 40;
const POLL_DELAY_MS = 500;

// Takes the next notification of a task from its ready queue, as a worker does, and
// returns the dispatch ID. The queue appears with its first notification.
async function takeDispatch(bru, queue, taskId) {
  const request = {
    method: "POST",
    url: bru.interpolate("{{brokerApiUrl}}") + "/queues/%2F/" + encodeURIComponent(queue) + "/get",
    auth: { username: bru.interpolate("{{brokerApiUser}}"), password: bru.interpolate("{{brokerApiPassword}}") },
    data: { count: 1, ackmode: "ack_requeue_false", encoding: "auto" },
  };
  if (JSON.stringify(request).includes("{{")) {
    throw new Error("Set BROKER_API_URL, BROKER_API_USER and BROKER_API_PASSWORD in api/bruno/.env");
  }
  for (let poll = 0; poll < POLL_LIMIT; poll += 1) {
    const [message] = await getMessages(bru, request);
    if (message) {
      const notification = JSON.parse(message.payload);
      if (notification.task_id === taskId) return notification.dispatch_id;
    } else {
      await bru.sleep(POLL_DELAY_MS);
    }
  }
  throw new Error("No notification for the task arrived in its ready queue");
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

module.exports = { takeDispatch };
