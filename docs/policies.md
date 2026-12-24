---
title: Policy reasoning
description: Extract rules from a policy document and apply the reviewed version to new cases.
---

Imagine a support team answering a question about a loyalty reward. The customer wants the calculation and the rule behind it. Register the policy once, then use its ID for each case.

## From document to reusable rules

1. [Formalize the policy](/reference/formalize-policy/). Send plain text in `source`. Extract the relevant text from a PDF first. Include definitions, exceptions, dates and any rounding rules that affect this decision.
2. [Read the task](/reference/policy-task/). On completion, inspect `definition.rules` and `definition.quantities`. Check inputs, outputs, formulas, assumptions and lookup tables against the source.
3. [Confirm the policy](/reference/confirm-policy/) only after review. Check the returned policy ID and confirmation flag. Keep the ID alongside the document version in your application.
4. [Ask a question](/reference/reason-over-policy/) with that ID. For repeatable calculations, pass known values in `fields` using the names in the reviewed definition. Use `question` for the decision you need.

## Check a boundary case

Suppose a policy says “Gold members earn double points on purchases over $100.” Test the same customer at $100 and $101. The first purchase should earn the base rate. If both earn double, review how the threshold was interpreted.

## Interpret a response

Read `result.answer` after the task completes.

| Status                        | What to check                                                    |
| ----------------------------- | ---------------------------------------------------------------- |
| `answered`                    | Show `value` together with `inputs` and `steps` when available.  |
| `clarification`               | Use `conditions` to ask for missing information.                 |
| `conditional`                 | Explain which conditions must hold before using the value.       |
| `conflicting`                 | Resolve contradictory facts or rules with the policy owner.      |
| `unresolved` or `no_solution` | Revisit the inputs and policy coverage before making a decision. |

When a policy changes, formalize and review the new text. Preserve earlier policy IDs for historical cases.

[Run the loyalty example](/quickstart/) · [View the policy API](/reference/formalize-policy/)
