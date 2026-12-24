import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import { generateReference } from './reference.mjs';
execFileSync('python3', ['scripts/examples.py']);
fs.mkdirSync('src/generated', { recursive: true });
const index = generateReference();
index.push({
  title: 'API reference',
  href: '/reference/',
  group: 'Reference',
  note: 'All operations and downloadable OpenAPI JSON',
  keywords: 'OpenAPI specification schema download',
});
for (const file of fs
  .readdirSync('docs')
  .filter((name) => name.endsWith('.md'))) {
  const doc = fs.readFileSync('docs/' + file, 'utf8');
  const field = (key) => doc.match(new RegExp('^' + key + ': (.*)$', 'm'))?.[1];
  index.unshift({
    title: field('title'),
    href: '/' + file.slice(0, -3) + '/',
    group: 'Guide',
    note: field('description'),
    keywords: doc.replace(/\x60\x60\x60[^]*?\x60\x60\x60/g, '').slice(0, 6000),
  });
}
index.sort((a, b) =>
  a.href === '/quickstart/' ? -1 : b.href === '/quickstart/' ? 1 : 0,
);
fs.writeFileSync('src/generated/search.json', JSON.stringify(index));
