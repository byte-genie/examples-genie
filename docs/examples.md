---
title: Runnable examples
description: Run a loyalty policy or ask a question about sales using only the Python standard library.
---

Use Python 3.10 or later and [set your API key](/authentication/). The scripts use the REST API directly. Requests may count toward account usage. No SDK installation is required.

<a href="/downloads/bytegenie-examples.zip" download>Download all Python examples (.zip)</a> or run these commands in a new directory.

```bash
curl -fSLO https://docs.byte-genie.com/downloads/bytegenie-examples.zip
python3 -m zipfile -e bytegenie-examples.zip bytegenie-examples
cd bytegenie-examples
```

## Loyalty points

<a href="/downloads/loyalty.py.txt">Read the script</a> before running it. It submits a short sample policy, prints the extracted definition and waits for your approval before saving the rules and asking a question.

```bash
python3 examples/loyalty.py
```

A $150 purchase earns 300 base points. With the Gold multiplier applied, expect 600. If the definition is wrong, decline confirmation and correct the source.

## Business ontology

<a href="/downloads/ontology.py.txt">List your datasets</a> first. Replace the sample dataset, version and business rule with values appropriate to your data. The second command prompts before creating a saved model and verifying it.

```bash
python3 examples/ontology.py
python3 examples/ontology.py orders --version 1 --name Sales --rules "Net sales equal gross sales minus refunds." --verify
```

Check the model ID, relationships and verification outcome. Use the resulting ID in the sales example.

## Sales analysis

<a href="/downloads/sales.py.txt">Read the script</a>. With no arguments, it lists your semantic models. Choose one that includes sales and refunds, or [build a model](/ontology/).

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

The <a href="/downloads/client.py.txt">shared Python helper</a> polls the appropriate status endpoint, stops on failure and prints the task ID so you can resume a timed-out request. See [Tasks and polling](/tasks/) for details.
