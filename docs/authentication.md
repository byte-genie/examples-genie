---
title: Authentication
description: Set up your API key or access token and make a read-only request.
---

[Request an API key](https://www.byte-genie.com/contact/?request=api-key#contact-form) for your ByteGenie account. Send requests from a trusted server or terminal over HTTPS to `https://api.byte-genie.com`.

## API key

For a local Bash session, read the key without printing it or saving its value in the command history.

```bash
read -rs -p "ByteGenie API key: " BYTEGENIE_API_KEY
export BYTEGENIE_API_KEY
echo
```

In zsh, use `read -rs BYTEGENIE_API_KEY` instead of the first line, then run the export. In a deployed app, inject the variable from your secret manager. Keep credentials out of client-side JavaScript, notebooks, logs and Git.

```bash
curl -sS --fail-with-body https://api.byte-genie.com/v1/bi/datasets \
  -H "X-API-Key: $BYTEGENIE_API_KEY"
```

The response lists datasets available to this account. No username is required. When you finish, run `unset BYTEGENIE_API_KEY`.

## Access token

If you already have a ByteGenie access token, send it as a bearer token. Choose one credential per request.

```bash
curl -sS --fail-with-body https://api.byte-genie.com/v1/bi/datasets \
  -H "Authorization: Bearer $BYTEGENIE_ACCESS_TOKEN"
```

Use the same account when retrieving results. If a request returns 401, confirm that the credential is present and current. [Troubleshoot a request](/errors/).

