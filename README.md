# ByteGenie developer documentation

[Quickstart](docs/quickstart.md) · [API reference](https://docs.byte-genie.com/reference/) · [Authentication](docs/authentication.md) · [Troubleshooting](docs/errors.md)

Explore the ByteGenie REST API with Python 3.10+ and the standard library. Set `BYTEGENIE_API_KEY` in your environment. Running examples sends data to ByteGenie and may count toward usage.

| Example | Start here | Behaviour |
| --- | --- | --- |
| [Loyalty policy](examples/loyalty.py) | `python3 examples/loyalty.py` | Extracts rules, asks for review, then confirms and applies the policy. |
| [Business ontology](examples/ontology.py) | `python3 examples/ontology.py` | Lists datasets. Use `--help` for model creation and verification. |
| [Sales analysis](examples/sales.py) | `python3 examples/sales.py` | Lists models. Supply a model ID and question to calculate an answer or plan SQL. |

See the [example walkthroughs](docs/examples.md). Every ID and value in the reference is illustrative. Never commit secrets or customer data.

## Develop the site

Use Node.js 22.14+ with npm, Python 3.10+ and Bash.

```sh
npm ci
npm start
```

Edit guides in `docs/`. Edit the curated operations and examples in `api/public.mjs`. Restart the dev server to regenerate search and reference files after editing content. Generated files in `docs/reference/`, `src/generated/` and `static/openapi.json` are ignored.

```sh
npm test
python3 -m unittest discover -s tests
npm run build
npm run serve
```

The tests run offline with simulated responses and need no secrets. The build validates internal links and writes the static site to `build/`. See [release checks](RELEASING.md) before publishing.

The previous example set is preserved in Git history at `b5c4c25`. It describes a different generation of the API.
