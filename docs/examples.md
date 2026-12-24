---
title: Runnable examples
description: Run a loyalty policy or ask a question about sales using only the Python standard library.
---

Use Python 3.10 or later and [set your API key](/authentication/). The scripts use the REST API directly. Requests may count toward account usage. No SDK installation is required.

```bash
git clone https://github.com/byte-genie/examples-genie.git
cd examples-genie
```

## Loyalty points

[Read the script](https://github.com/byte-genie/examples-genie/blob/main/examples/loyalty.py) before running it. It submits a short sample policy, prints the extracted definition and waits for your approval before saving the rules and asking a question.

```bash
python3 examples/loyalty.py
```

A $150 purchase earns 300 base points. With the Gold multiplier applied, expect 600. If the definition is wrong, decline confirmation and correct the source.

## Business ontology

[List your datasets](https://github.com/byte-genie/examples-genie/blob/main/examples/ontology.py) first. Replace the sample dataset, version and business rule with values appropriate to your data. The second command prompts before creating a saved model and verifying it.

```bash
python3 examples/ontology.py
python3 examples/ontology.py orders --version 1 --name Sales --rules "Net sales equal gross sales minus refunds." --verify
```

Check the model ID, relationships and verification outcome. Use the resulting ID in the sales example.

## Sales analysis

[Read the script](https://github.com/byte-genie/examples-genie/blob/main/examples/sales.py). With no arguments, it lists your semantic models. Choose one that includes sales and refunds, or [build a model](/ontology/).

```bash
python3 examples/sales.py
python3 examples/sales.py YOUR_MODEL_ID "What were net sales in March 2026?"
```

Add `--plan` to produce SQL for review instead of calculating an answer.

```bash
python3 examples/sales.py YOUR_MODEL_ID "What were net sales in March 2026?" --plan
```

Review the outcome and assumptions. The script never executes the generated SQL on your machine.

## Handling long requests

The [shared Python helper](https://github.com/byte-genie/examples-genie/blob/main/examples/client.py) polls the appropriate status endpoint, stops on failure and prints the task ID so you can resume a timed-out request. See [Tasks and polling](/tasks/) for details.
