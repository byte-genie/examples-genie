---
title: Business ontology
description: Build a semantic model from an existing dataset and check how it connects tables and business rules.
---

A business ontology connects concepts such as orders, customers and refunds. ByteGenie represents those concepts in a **semantic model** with fields, relationships and business rules.

## Choose a dataset

[List your datasets](/reference/list-datasets/). Pick a registered dataset containing order amounts and refunds. Use a version from its `versions` array. If the list is empty, ask your account administrator to make a dataset available.

## Define net sales

In this example, `orders` and version `1` are illustrative. Replace both with values from your account and adapt the rule to the actual columns.

```bash
curl -sS --fail-with-body 'https://api.byte-genie.com/v1/semantic-models?async=true' \
  -H "X-API-Key: $BYTEGENIE_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"name":"Sales","dataset_id":"orders","version":1,"rules":"Net sales equal gross sales minus refunds."}'
```

This creates a saved model. [Poll for completion](/tasks/) and keep `result.model_id`. Omit `version` to use the latest. To supply your own schema, see [Build a semantic model](/reference/build-model/).

## Inspect the relationships

[Inspect the model](/reference/get-model/) and review its tables, keys and approved relationships. Check what each row represents. If an order has three refund rows, joining the tables directly could count the gross sale three times. Check the join keys and aggregation before relying on totals.

## Verify business rules

[Verify the model](/reference/verify-model/) with a rule such as “Total refunds for an order cannot exceed its gross sale.” Send `{}` to reuse associated rules. Check the verification outcome inside `result.status` separately from the job status. Investigate any assumptions or inconsistencies before using the model.

Next, [ask a question about net sales](/analytics/).
