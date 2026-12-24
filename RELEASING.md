# Documentation release checks

The documentation build runs locally and in CI. Neither publishes a site.

## Before release

1. Review the operation allowlist in `tests/contract.test.mjs` against the target deployment. Compare methods, payloads, credentials, error handling and task responses. The policy and analytics APIs have different status endpoints.
2. Run the offline tests and production build described in [README](README.md). Review the downloadable `openapi.json`, including its examples. Inspect the generated files for secrets and customer data.
3. Use an authorized test account for any live smoke test. Policy processing can incur usage. Confirming a policy and building a semantic model persist data. Record task IDs and check the actual results before release.
4. Verify the Python files in the download archive against the tested examples. Test search, keyboard navigation, both themes and copy buttons on desktop and mobile.

## Static hosting

The release artifact is the contents of `build/` only. Preserve the existing domain and TLS certificate. Retain a restorable previous release. Use a clean release prefix or isolated staging origin so old API pages and Sphinx source files cannot remain publicly reachable after cutover.

The site uses trailing-slash paths. Check direct navigation and refresh for nested routes. An S3 REST origin behind CloudFront may need an existing or separately approved request rewrite from a path ending in `/` to its `index.html`. Serve `404.html` for missing pages with HTTP 404. Preserve static files, including legacy HTML redirect stubs, with their correct content types.

Use short-lived caching for HTML, sitemap, robots, llms and the OpenAPI document. Only use immutable caching for fingerprinted assets. Check `/README.html`, `/api_documentation.html`, `/reference/ask-data/`, `/openapi.json` and `/sitemap.xml` on staging. The previous homepage may still be cached and refresh to `/README.html`. Keep that URL as a complete homepage. A redirect back to `/` can loop. Test both entry URLs with a clean browser and the previous homepage cached. Wait for the homepage to become interactive and confirm that no further document requests occur. Other legacy pages use HTML refresh.

After an approved release, verify the public pages and their canonical URLs. If the new paths fail, restore the previous release and cache behaviour.
