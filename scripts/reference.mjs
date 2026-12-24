import fs from 'node:fs';
import api from '../api/public.mjs';
const tick = String.fromCharCode(96);
const quote = (s) => tick + s + tick;
const page = (slug, title, description, content, position = 0) => `---
title: ${JSON.stringify(title)}
description: ${JSON.stringify(description)}
slug: /reference/${slug}
sidebar_position: ${position}
${position === 0 ? 'sidebar_label: Overview' : ''}
---

${content}
`;
const fence = (body) =>
  tick.repeat(3) +
  'json\n' +
  JSON.stringify(body, null, 2) +
  '\n' +
  tick.repeat(3);
function fields(schema, level = 0) {
  if (!schema?.properties || level > 2) return '';
  const rows = Object.entries(schema.properties).map(([name, field]) => {
    const notes = [];
    if (field.default !== undefined)
      notes.push('Default ' + quote(field.default) + '.');
    if (field.enum) notes.push(field.enum.map(quote).join(', ') + '.');
    if (field.maxLength)
      notes.push(
        'Up to ' + field.maxLength.toLocaleString('en-US') + ' characters.',
      );
    if (field.items?.properties)
      notes.push('See ' + quote(name) + ' fields below.');
    return (
      '| ' +
      quote(name) +
      ' | ' +
      (field.type || 'any') +
      ' | ' +
      (schema.required?.includes(name) ? 'Yes' : 'No') +
      ' | ' +
      [field.description, ...notes].filter(Boolean).join(' ') +
      ' |'
    );
  });
  const children = Object.entries(schema.properties)
    .filter(([, f]) => f.items?.properties)
    .map(
      ([name, f]) => '**' + name + ' fields**\n\n' + fields(f.items, level + 1),
    );
  return [
    '| Field | Type | Required | Description |',
    '| --- | --- | --- | --- |',
    ...rows,
    '',
    ...children,
  ].join('\n');
}
export function generateReference() {
  const dir = 'docs/reference/operations';
  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync('static/openapi.json', JSON.stringify(api, null, 2) + '\n');
  const index = [],
    groups = new Map();
  for (const [path, methods] of Object.entries(api.paths))
    for (const [verb, op] of Object.entries(methods)) {
      const method = verb.toUpperCase(),
        id = op.operationId,
        group = op.tags[0],
        title = op.summary;
      const spec = {
        path,
        method,
        id,
        params: op.parameters,
        body: op.requestBody?.content['application/json'],
      };
      const href = '/reference/' + id + '/';
      const policy = path.startsWith('/principio/');
      const read = op.responses[202]
        ? policy
          ? '[Read the policy task](/reference/policy-task/)'
          : '[Read the analytics task](/reference/analytics-task/)'
        : null;
      const pieces = [
        "import Operation from '@site/src/components/Operation';",
        '<div className="route"><span className="' +
          method +
          '">' +
          method +
          '</span><code>' +
          path.replace(/\{(\w+)\}/g, '&#123;$1&#125;') +
          '</code></div>',
        op.description,
        '[Authenticate](/authentication/) with your API key or bearer token.' +
          (read ? ' ' + read + ' after HTTP 202.' : ''),
        '## Request',
        '<Operation spec={' +
          JSON.stringify(spec).replaceAll('<', '\\u003c') +
          '} />',
      ];
      if (op.parameters.length)
        pieces.push(
          '## Parameters',
          ...op.parameters.map(
            (p) =>
              quote(p.name) +
              ' · ' +
              p.in +
              ' · ' +
              (p.required ? 'required' : 'optional') +
              ' — ' +
              p.schema.description,
          ),
        );
      if (spec.body) pieces.push('## JSON body', fields(spec.body.schema));
      pieces.push(
        '## Responses',
        'Illustrative responses use sample IDs and values. Your results depend on the account and inputs.',
      );
      for (const [status, entry] of Object.entries(op.responses)) {
        const media = entry.content?.['application/json'];
        if (media)
          pieces.push(
            '### ' + status + ' · ' + entry.description,
            fence(media.example),
          );
      }
      if (id === 'policy-task')
        pieces.push(
          'After formalization, read ' +
            quote('result.policy_id') +
            ' and ' +
            quote('result.definition') +
            '. Confirmation returns the ID and ' +
            quote('confirmed') +
            '. Reasoning returns ' +
            quote('result.answer') +
            '. [Interpret policy answers](/policies/).',
        );
      if (id === 'analytics-task')
        pieces.push(
          'On completion, ' +
            quote('result') +
            ' contains the synchronous response of the original operation. On failure, check ' +
            quote('error') +
            ' and ' +
            quote('code') +
            '. [Understand task states](/tasks/).',
        );
      if (id === 'ask-data' || id === 'plan-data')
        pieces.push('[Check answer statuses and clarifications](/analytics/).');
      pieces.push(
        '### Errors',
        ...Object.entries(op.responses)
          .filter(([k, r]) => !r.content && k !== 'default')
          .map(([k, r]) => '- **' + k + '** — ' + r.description),
        '[Troubleshoot requests](/errors/) · <a href="/openapi.json" download="bytegenie-openapi.json">OpenAPI specification</a>',
      );
      fs.writeFileSync(
        dir + '/' + id + '.mdx',
        page(
          id + '/',
          title,
          op.description,
          pieces.join('\n\n'),
          index.length + 1,
        ),
      );
      if (!groups.has(group)) groups.set(group, []);
      groups
        .get(group)
        .push(
          '<a href="' +
            href +
            '"><span className="' +
            method +
            '">' +
            method +
            '</span><b>' +
            title +
            '</b><code>{' +
            JSON.stringify(path) +
            '}</code></a>',
        );
      index.push({
        title,
        group,
        href,
        note: method + ' ' + path,
        keywords:
          op.description +
          ' ' +
          Object.keys(spec.body?.schema.properties || {}).join(' '),
      });
    }
  const content = [
    'Use ' +
      quote(api.servers[0].url) +
      ' as the base URL. Select an operation for cURL and Python examples.',
    '[Authentication](/authentication/) · [Tasks and polling](/tasks/) · <a href="/openapi.json" download="bytegenie-openapi.json">Download OpenAPI JSON</a>',
  ];
  for (const [group, links] of groups)
    content.push(
      '## ' + group,
      '<div className="ref-grid">\n' + links.join('\n') + '\n</div>',
    );
  fs.writeFileSync(
    'docs/reference/overview.mdx',
    page(
      '',
      'API reference',
      'Browse ByteGenie policy, semantic model and analytics endpoints.',
      content.join('\n\n'),
    ),
  );
  return index;
}
