import { load } from 'cheerio';
import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { dirname } from 'node:path';
import assert from 'node:assert/strict';
import api from '../api/public.mjs';

const origin = 'https://docs.byte-genie.com';
const sitemap = load(readFileSync('build/sitemap.xml', 'utf8'), { xml: true });
const pages = sitemap('loc')
  .map((_, el) => sitemap(el).text())
  .get();
const fileFor = (path) =>
  'build' + path + (path.endsWith('/') ? 'index.html' : '');
const search = JSON.parse(readFileSync('src/generated/search.json', 'utf8'));
const operations = Object.values(api.paths).flatMap((methods) =>
  Object.values(methods),
);
for (const op of operations) {
  const url = '/reference/' + op.operationId + '/';
  assert(pages.includes(origin + url), url);
  assert(
    search.some((row) => row.href === url),
    url,
  );
}
const llms = [
  '# ByteGenie Docs',
  '',
  '> Developer guides and selected public REST operations for ByteGenie.',
  '',
  '## Guides and reference',
  '',
];
for (const url of pages) {
  const { pathname } = new URL(url);
  const $ = load(readFileSync(fileFor(pathname), 'utf8'));
  assert.equal($('link[rel="canonical"]').attr('href'), url);
  assert.equal($('h1').length, 1, pathname);
  assert($('meta[name="description"]').attr('content'), pathname);
  for (const a of $('a[href]').toArray()) {
    const target = new URL($(a).attr('href'), url);
    if (target.origin === origin)
      assert(
        existsSync(fileFor(target.pathname)),
        url + ' links to missing ' + target.pathname,
      );
  }
  llms.push('- [' + $('h1').first().text() + '](' + url + ')');
}
llms.push(
  '',
  '## Machine-readable reference',
  '',
  '- [OpenAPI JSON](' + origin + '/openapi.json)',
  '',
);
writeFileSync('build/llms.txt', llms.join('\n'));
writeFileSync(
  'build/robots.txt',
  'User-agent: *\nAllow: /\nSitemap: ' + origin + '/sitemap.xml\n',
);

// The previous homepage refreshes to README.html and may still be cached.
// Serve a complete page here. Canonicalize before Docusaurus starts, without
// requesting / again, even when the visitor enters through the old homepage.
const home = readFileSync('build/index.html', 'utf8');
const canonicalize = `<script>history.replaceState(history.state, "", "/" + location.search + location.hash);</script>`;
assert(home.includes('<head>'));
const legacyHome = home.replace('<head>', '<head>' + canonicalize);
writeFileSync('build/README.html', legacyHome);

// Sphinx pages linked from the previous site. Serve static fallbacks on object storage.
const redirects = {
  'intro.html': '/',
  'main.html': '/',
  'api_endpoint_examples.html': '/examples/',
  'api_documentation.html': '/reference/',
  'authentication/signup.html': '/authentication/',
  'genindex.html': '/reference/',
  'search.html': '/',
  'data_qa/README.html': '/analytics/',
  'data_qa/structured_data_qa.html': '/analytics/',
};
const retired = {
  company_research: [
    'README',
    'cement_company_analysis',
    'data_extraction',
    'document_processing',
    'document_sourcing',
  ],
  data_management: ['README', 'access_extracted_data', 'upload_files'],
  document_processing: [
    'README',
    'extract_and_filter_quants_from_pages',
    'extract_and_filter_text_from_pages',
    'extract_quants_and_estimate_kpis',
    'extract_quants_and_estimate_kpis_pipeline',
    'filter_relevant_pages',
    'filter_relevant_pages_pipeline',
    'long_pdf_processing',
    'short_pdf_processing',
    'short_pdf_processing_step_by_step',
    'upload_files',
  ],
  model_training: ['README', 'generate_training_data', 'train_llm'],
  usage_tracking: ['README', 'api_usage'],
  web_search: ['README', 'search_homepage'],
};
for (const [section, names] of Object.entries(retired))
  for (const name of names)
    redirects[section + '/' + name + '.html'] = '/changelog/';
for (const [page, target] of Object.entries(redirects)) {
  assert(pages.includes(origin + target), target);
  mkdirSync(dirname('build/' + page), { recursive: true });
  writeFileSync(
    'build/' + page,
    `<!doctype html><html lang="en"><head><meta charset="utf-8"><title>ByteGenie Docs</title><meta name="robots" content="noindex"><link rel="canonical" href="${origin}${target}"><meta http-equiv="refresh" content="0;url=${target}"></head><body><a href="${target}">Continue to ByteGenie Docs</a></body></html>`,
  );
}
// Check the final file so a future redirect stub cannot overwrite the homepage.
const entry = load(readFileSync('build/README.html', 'utf8'));
assert.equal(entry('meta[http-equiv="refresh" i]').length, 0);
assert.equal(entry('h1').text(), load(home)('h1').text());
assert.equal(entry('link[rel="canonical"]').attr('href'), origin + '/');

console.log(
  'Checked ' +
    pages.length +
    ' canonical pages, ' +
    operations.length +
    ' operations and ' +
    Object.keys(redirects).length +
    ' legacy redirects.',
);
