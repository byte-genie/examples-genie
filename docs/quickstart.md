---
title: Quickstart
description: Turn a loyalty policy into rules, review the result and calculate points with the ByteGenie API.
---

How many points should a Gold member earn on a $150 purchase? Start with two sentences from a loyalty policy. ByteGenie will extract the rules so you can check them before asking a question.

You need a [ByteGenie API key](https://www.byte-genie.com/contact/?request=api-key#contact-form) and a terminal with cURL. Prefer Python? [Run the same example with Python](/examples/#loyalty-points).

## 1. Check your connection

[Set your API key](/authentication/) in `BYTEGENIE_API_KEY`. Run this read-only request first.

```bash
curl -sS --fail-with-body https://api.byte-genie.com/v1/semantic-models \
  -H "X-API-Key: $BYTEGENIE_API_KEY"
```

A successful response contains a `models` array. An empty array is fine. This example needs no existing model or dataset.

## 2. Submit the policy

The remaining requests process data in your ByteGenie account and may count toward usage. Use the sample text for your first run.

```bash
API=https://api.byte-genie.com/principio
curl -sS --fail-with-body "$API/policies/formalize" \
  -H "X-API-Key: $BYTEGENIE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"source":"Customers earn 2 points per dollar spent. Gold members earn double points."}'
```

HTTP 202 means the task was accepted. The service returns a new `task_id` for each operation. Keep this terminal open.

## 3. Review the extracted rules

Define this helper once. Replace `TASK_ID` with the ID from step 2.

```bash
policy_task() {
  curl -sS --fail-with-body "$API/monitoring/logs/task/$1" \
    -H "X-API-Key: $BYTEGENIE_API_KEY"
}
policy_task TASK_ID
```

Repeat the last line every few seconds while the status is `accepted` or `running`. If it fails, [check the error](/errors/). When it completes, save `result.policy_id` and inspect `result.definition`.

Check that the base rate is **2 points per dollar** and that **only Gold members** receive double points. If the interpretation is wrong, revise the text and repeat step 2.

## 4. Confirm the reviewed policy

This step saves the rules for reuse. Substitute the policy ID from step 3, keeping the quotation marks.

```bash
POLICY_ID='YOUR_POLICY_ID'
curl -sS --fail-with-body "$API/policies/confirm" \
  -H "X-API-Key: $BYTEGENIE_API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"policy_id\":\"$POLICY_ID\"}"
```

Run `policy_task TASK_ID` with the **new** task ID. Wait for `completed` and check that `result.confirmed` is `true`.

## 5. Ask a question

```bash
curl -sS --fail-with-body "$API/policies/reason" \
  -H "X-API-Key: $BYTEGENIE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"policy_id":"'"$POLICY_ID"'","question":"How many points does a Gold member earn on a $150 purchase?"}'
```

Use `policy_task TASK_ID` again with the latest ID. Read `result.answer.status`, then check the value, conditions and calculation steps.

**Expected result** for this sample is **600 points**. The purchase earns 150 × 2 = 300 base points, then Gold doubles that to 600. Ask again for a standard member to check that the result drops to 300.

[Explore policy reasoning](/policies/) or [build a business ontology from data](/ontology/).

