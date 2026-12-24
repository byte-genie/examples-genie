---
title: Business intelligence
description: Ask questions about a semantic model or generate SQL for your own execution environment.
---

Use [List semantic models](/reference/list-models/) to find a model you can access. [Inspect its fields](/reference/get-model/) before asking about a metric. If you have no models yet, [build one from a dataset](/ontology/).

## Calculate an answer

For a model with a net sales definition, specify the reporting period and any exclusions. Replace the example model ID.

```bash
curl -sS --fail-with-body 'https://api.byte-genie.com/v1/bi/ask?async=true' \
  -H "X-API-Key: $BYTEGENIE_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model_id":"sales_example","question":"What were net sales in March 2026?"}'
```

[Poll the analytics task](/reference/analytics-task/). When it completes, look at `result.status`.

- **solved** — Check `interpretation` and `assumptions`. Read scalar answers from `value` and table answers from `rows`. Tables contain at most 1,000 rows. Check `truncated` before computing totals.
- **needs_clarification** — Read `questions`. Specify the metric or timeframe and resubmit.
- **conditional**, **conflicting**, **unresolved** or **no_solution** — Inspect conditions and missing facts. Resolve uncertainty before sharing the result.

Assumptions are disabled by default. Set `allow_assumptions` to `true` only if you intend to review inferred definitions.

## Generate SQL instead

[Generate SQL](/reference/plan-data/) accepts the same model and question. It returns a plan for you to execute locally. Choose `wren` for a Wren model query or `superset` for a query intended for Superset SQL Lab.

Check that the status is `ready`, inspect the SQL and its dialect, then run it with your own data permissions. If a complete query cannot be generated, narrow the question.

## Add a chart request

For [questions](/reference/ask-data/) and [plans](/reference/plan-data/), use `presentation_guidance` to describe the desired chart, for example “Show a monthly bar chart with a separate bar for each region.” Inspect `chart_specs`, `dashboard_spec` and `related_results` when present. The response describes the visualization for your client to render.

[Try the Python sales example](/examples/#sales-analysis)
