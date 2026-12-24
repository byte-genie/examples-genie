import React, { useState } from 'react';
import CodeBlock from '@theme/CodeBlock';
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';
import { requestCode } from './snippets.mjs';

export default function Operation({ spec }) {
  const body = JSON.stringify(spec.body?.example, null, 2) || '';
  const [value, setValue] = useState(body);
  const [asyncMode, setAsync] = useState(false);
  const paths = spec.params.filter((p) => p.in === 'path');
  const defaults = Object.fromEntries(
    paths.map(({ name }) => [
      name,
      name === 'task_id' ? 'YOUR_TASK_ID' : 'YOUR_MODEL_ID',
    ]),
  );
  const [params, setParams] = useState(defaults);
  let code, error;
  try {
    if (
      Object.values(params).some(
        (id) => !id.trim() || id.includes('/') || id === '.' || id === '..',
      )
    )
      throw new Error('Enter a single resource ID.');
    if (spec.body) {
      const data = JSON.parse(value);
      if (value.length > 250000)
        throw new Error('Use a shorter sample for the preview.');
      if (!data || typeof data !== 'object' || Array.isArray(data))
        throw new Error('Enter a JSON object.');
      const missing = spec.body.schema.required?.filter(
        (key) => !(key in data),
      );
      if (missing?.length)
        throw new Error('Missing required fields — ' + missing.join(', '));
      if (
        Object.keys(data).some(
          (k) => !Object.hasOwn(spec.body.schema.properties, k),
        )
      )
        throw new Error('Use the fields listed in the JSON body table.');
    }
    code = requestCode(spec, params, value, asyncMode);
  } catch (e) {
    error =
      e instanceof SyntaxError
        ? 'Enter valid JSON to update the examples.'
        : e.message;
  }
  return (
    <>
      {(paths.length > 0 || spec.body) && (
        <details className="editor">
          <summary>Edit sample request</summary>
          <p>
            Use sample values only. Edits stay in this tab. Run the copied
            request in your own environment.
          </p>
          {paths.map(({ name }) => (
            <label key={name}>
              {name}
              <input
                type="text"
                value={params[name]}
                onChange={(e) =>
                  setParams({ ...params, [name]: e.target.value })
                }
              />
            </label>
          ))}
          {spec.body && (
            <label>
              JSON body
              <textarea
                spellCheck={false}
                rows={Math.min(12, body.split('\n').length + 1)}
                value={value}
                onChange={(e) => setValue(e.target.value)}
              />
            </label>
          )}
          <button
            type="button"
            onClick={() => {
              setParams(defaults);
              setValue(body);
              setAsync(false);
            }}
          >
            Reset sample
          </button>
        </details>
      )}
      {spec.params.some((p) => p.name === 'async') && (
        <label className="async">
          <input
            type="checkbox"
            checked={asyncMode}
            onChange={(e) => setAsync(e.target.checked)}
          />{' '}
          Request a task ID instead of waiting
        </label>
      )}
      {error ? (
        <p role="alert">{error}</p>
      ) : (
        <Tabs groupId="language">
          <TabItem label="cURL" value="curl">
            <CodeBlock language="bash">{code.curl}</CodeBlock>
          </TabItem>
          <TabItem label="Python" value="python">
            <CodeBlock language="python">{code.python}</CodeBlock>
          </TabItem>
        </Tabs>
      )}
    </>
  );
}
