import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import api from '../api/public.mjs';
import { requestCode } from '../src/components/snippets.mjs';
for (const [path, methods] of Object.entries(api.paths)) {
  for (const [method, operation] of Object.entries(methods)) {
    test(
      operation.operationId + ' snippets match the API without making requests',
      () => {
        const body = operation.requestBody?.content['application/json'];
        const params = { task_id: 'sample', model_id: 'sales' };
        for (const asyncMode of operation.parameters.some(
          (p) => p.in === 'query',
        )
          ? [false, true]
          : [false]) {
          const { curl, python } = requestCode(
            { method: method.toUpperCase(), path, body },
            params,
            JSON.stringify(body?.example),
            asyncMode,
          );
          const target =
            api.servers[0].url +
            path.replace('{task_id}', 'sample').replace('{model_id}', 'sales') +
            (asyncMode ? '?async=true' : '');
          assert(curl.includes(target));
          assert(python.includes(target));
          execFileSync('bash', ['-n'], { input: curl });
          execFileSync(
            'python3',
            ['-c', 'import ast,sys; ast.parse(sys.stdin.read())'],
            { input: python },
          );
        }
      },
    );
  }
}
test('single quotes in policy text stay inside the curl argument', () => {
  const input = JSON.stringify({ source: "A member's balance" });
  const { curl } = requestCode(
    { path: '/principio/policies/formalize', method: 'POST', body: true },
    {},
    input,
    false,
  );
  assert(curl.includes("'\\''"));
  execFileSync('bash', ['-n'], { input: curl });
});
