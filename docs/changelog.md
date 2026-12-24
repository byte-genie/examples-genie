---
title: Changelog
description: Track documentation coverage and migrate examples from the earlier ByteGenie site.
---

## Public API guide

This edition covers policy reasoning, business ontology and business intelligence. The [API reference](/reference/) lists the supported operations documented here. Its downloadable OpenAPI version identifies the document revision.

## Migrating older examples

- Use an [API key in an environment variable](/authentication/) instead of a credentials file. Your identity comes from the credential.
- Start with [policy reasoning](/policies/) for document rules. Send extracted text to the service and review the result before confirming it.
- For tabular questions, [build a semantic model](/ontology/) and [ask a question](/analytics/) using its ID.
- Keep the task ID for each job and follow the [polling guide](/tasks/).

The earlier examples for company research, web search, model training, document extraction and usage tracking have no direct replacements in this guide. Their removal from the examples does not establish that a service has been discontinued.
