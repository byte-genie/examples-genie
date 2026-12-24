---
title: Tasks and polling
description: Choose the right status endpoint for each operation and handle asynchronous results.
---

When a request returns HTTP 202, store its `task_id`. Poll with the same account. Each new request creates a separate task, so keep the operation and ID together.

| Request                                                 | How to retrieve the result                                                                                               |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| Formalize, confirm or reason over a policy              | Always asynchronous. [Read a policy task](/reference/policy-task/).                                                      |
| Build or verify a model, ask a question or generate SQL | Synchronous by default. Append `?async=true` to receive a task ID. [Read an analytics task](/reference/analytics-task/). |
| List datasets or models, inspect a model                | Read the HTTP 200 response directly.                                                                                     |

## Analytics example

Use the task ID returned by an asynchronous analytics request. Retrieve the result within one hour.

```bash
TASK_ID='YOUR_ANALYTICS_TASK_ID'
curl -sS --fail-with-body "https://api.byte-genie.com/v1/tasks/$TASK_ID" \
  -H "X-API-Key: $BYTEGENIE_API_KEY"
```

## What to do with each status

- **accepted** or **running** — Wait a few seconds before polling again. Increase the interval on long tasks.
- **completed** — Read `result`. Check the operation’s own outcome before using it. A completed question may still need clarification.
- **failed** — Inspect `error` and the optional `code`. Correct the request before resubmitting it.

A local timeout does not cancel a task. Keep the ID so you can resume polling. Avoid repeating a creation or confirmation request if the first result is unknown.

See [the Python polling helper](/examples/) for timeouts and retry intervals.
