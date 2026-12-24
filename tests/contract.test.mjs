import test from 'node:test';
import assert from 'node:assert/strict';
import SwaggerParser from '@apidevtools/swagger-parser';
import Ajv from 'ajv';
import api from '../api/public.mjs';

const operations = Object.entries(api.paths).flatMap(([path, methods]) =>
  Object.entries(methods).map(([method, op]) => ({ method, path, op })),
);
test('OpenAPI validates and changes to the published surface require review', async () => {
  await SwaggerParser.validate(structuredClone(api));
  assert.deepEqual(
    operations.map(({ method, path }) => method + ' ' + path).sort(),
    [
      'post /principio/policies/formalize',
      'post /principio/policies/confirm',
      'post /principio/policies/reason',
      'get /principio/monitoring/logs/task/{task_id}',
      'get /v1/bi/datasets',
      'get /v1/semantic-models',
      'get /v1/semantic-models/{model_id}',
      'post /v1/semantic-models',
      'post /v1/semantic-models/{model_id}/verify',
      'post /v1/bi/ask',
      'post /v1/bi/plan',
      'get /v1/tasks/{task_id}',
    ].sort(),
  );
  assert.equal(
    new Set(operations.map(({ op }) => op.operationId)).size,
    operations.length,
  );
});
const validate = new Ajv({ strict: false });
for (const { method, path, op } of operations) {
  test(method + ' ' + path + ' examples', () => {
    for (const response of [op.requestBody, ...Object.values(op.responses)]) {
      const media = response?.content?.['application/json'];
      if (!media) continue;
      assert.ok(
        validate.validate(media.schema, media.example),
        validate.errorsText(),
      );
    }
  });
}

test('a pending policy task can have no result yet', () => {
  const schema =
    api.paths['/principio/monitoring/logs/task/{task_id}'].get.responses[200]
      .content['application/json'].schema;
  assert.ok(
    validate.validate(schema, {
      task_id: 'example',
      status: 'running',
      result: null,
      error: null,
    }),
    validate.errorsText(),
  );
});
