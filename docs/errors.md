---
title: Troubleshooting
description: Diagnose unsuccessful requests, missing results and questions that need clarification.
---

Check the HTTP status first. For a background job, also check the task status and the outcome inside `result`. The API may return `error` or `detail`, depending on the operation.

| HTTP code       | Next step                                                                                               |
| --------------- | ------------------------------------------------------------------------------------------------------- |
| 400             | Check required fields, JSON types and unexpected fields. Use one credential.                            |
| 401             | Check the [authentication header](/authentication/) and refresh an expired token.                       |
| 404             | Check the ID, account and [task endpoint](/tasks/). An expired analytics task also returns 404.         |
| 422             | Check the field constraints, model rules and whether the requested SQL target can express the question. |
| 429             | Wait and retry later. Limit concurrent submissions.                                                     |
| 502, 503 or 504 | Retain the task ID. Resume polling if possible before retrying an operation that saves data.            |

## The request succeeded but there is no answer

For a policy, inspect `answer.conditions`. For business intelligence, inspect `questions`, `missing_facts` and `assumptions`. Add the missing information and ask a more precise question. A missing value is not zero.

## Get help

[Contact ByteGenie](https://www.byte-genie.com/contact/) with the HTTP method, route, time in UTC, task ID and a redacted error summary. Exclude credentials and confidential source data.
