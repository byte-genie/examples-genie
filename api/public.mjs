// Explicit list of customer operations. Never import the server's route catalogue.
const text = (description, extra = {}) => ({
  type: 'string',
  description,
  ...extra,
});
const flag = (description, value = false) => ({
  type: 'boolean',
  description,
  default: value,
});
const obj = (properties = {}, required = [], description = '') => ({
  type: 'object',
  properties,
  ...(required.length ? { required } : {}),
  ...(description ? { description } : {}),
});
const list = (items, description) => ({ type: 'array', items, description });
const id = (description) =>
  text(description, {
    minLength: 1,
    maxLength: 256,
    pattern: '^[^,/\\\\\\s]+$',
  });
const integer = { type: 'integer' };
const strings = list({ type: 'string' }, 'Text values.');
const record = { type: 'object', additionalProperties: true };
const modelId = id('ID from a semantic model you can access.');
const policyId = text(
  'ID returned by formalization. Keep it with the reviewed version.',
  { pattern: '^[a-zA-Z0-9_-]{1,128}$' },
);
const question = text(
  'Ask one business question. Include the period, units and filters.',
  { minLength: 1, maxLength: 8192 },
);
const rules = text('Business rules in plain language.', {
  maxLength: 16384,
  default: '',
});
const agent = {
  agent_type: text(
    'Optional provider type enabled for your account. Omit to use the service default.',
  ),
  agent_model: text(
    'Optional model available to that provider. Omit to use the service default.',
  ),
};
const query = {
  model_id: modelId,
  question,
  allow_assumptions: flag(
    'Allow inferred definitions. Review returned assumptions before relying on the answer.',
  ),
  sql_target: text('Select the SQL target.', {
    enum: ['wren', 'superset'],
    default: 'wren',
  }),
  presentation_guidance: text(
    'Optional chart or dashboard instructions. A request can produce multiple related results.',
    { minLength: 1, maxLength: 2000 },
  ),
};
const modelFields = {
  model_id: modelId,
  name: text('Display name.', { nullable: true }),
  revision: text('Revision fingerprint.'),
  status: text('Model state.', { nullable: true }),
  updated_at: { description: 'Last update time, when available.' },
  has_connection: {
    type: 'boolean',
    description: 'Whether dataset bindings are present.',
  },
};
const summary = obj(modelFields, ['model_id']);
const model = obj(
  {
    ...modelFields,
    tables: list(
      record,
      'Logical tables with columns, measures and key decisions when available.',
    ),
    relationships: list(
      record,
      'Approved relationships between logical tables.',
    ),
  },
  ['model_id'],
);
const column = obj(
  {
    name: id('Column name.'),
    type: id('Source data type.'),
    nullable: flag('Allow missing values.', true),
  },
  ['name', 'type'],
);
const table = obj(
  {
    name: id('Table name.'),
    columns: list(column, 'At least one column.'),
    primary_key: strings,
  },
  ['name', 'columns'],
);
table.properties.columns.minItems = 1;
const linkKeys = [
  'fromTable',
  'fromColumn',
  'toTable',
  'toColumn',
  'cardinality',
];
const link = obj(Object.fromEntries(linkKeys.map((k) => [k, id(k)])), linkKeys);
const inputs = {
  name: text('Name the model for the business area it covers.', {
    minLength: 1,
    maxLength: 128,
  }),
  dataset_id: id('Choose an existing dataset from the dataset list.'),
  version: {
    type: 'integer',
    description:
      'Dataset version. Omit to use the latest. Zero is a valid version.',
  },
  rules,
  tables: list(
    table,
    'Optional logical tables. Omit for automatic discovery. Do not combine explicit tables with provider overrides.',
  ),
  relationships: list(
    link,
    'Links between explicit tables. Supply only with tables.',
  ),
  agent_type: {
    ...agent.agent_type,
    maxLength: 128,
    pattern: '^[a-zA-Z0-9_-]+$',
  },
  agent_model: {
    ...agent.agent_model,
    maxLength: 256,
    pattern: '^[^\\s-][^\\s]*$',
  },
};
const analysis = {
  model_id: modelId,
  revision: modelFields.revision,
  interpretation: { description: 'How the service understood the question.' },
  assumptions: strings,
  questions: list(
    { type: 'string' },
    'Resolve these before resubmitting a more specific question.',
  ),
  chart_specs: list(record, 'Chart definitions, if requested.'),
  dashboard_spec: record,
  related_results: list(record, 'Results for related dashboard questions.'),
};
const askResult = obj(
  {
    ...analysis,
    status: text('Check before reading answers.', {
      enum: [
        'solved',
        'needs_clarification',
        'conditional',
        'conflicting',
        'unresolved',
        'no_solution',
      ],
    }),
    answers: list(
      {
        oneOf: [
          obj(
            {
              kind: { type: 'string', enum: ['value'] },
              value: { description: 'A scalar answer.' },
              conditions: strings,
            },
            ['kind', 'value'],
          ),
          obj(
            {
              kind: { type: 'string', enum: ['table'] },
              rows: list(record, 'Up to 1,000 rows.'),
              truncated: { type: 'boolean' },
            },
            ['kind', 'rows', 'truncated'],
          ),
        ],
      },
      'Scalar or table answers. Check conditions and truncation.',
    ),
    missing_facts: strings,
    sql: {
      ...record,
      description:
        'Optional SQL details when requested. Some queries have no standalone statement.',
    },
  },
  ['status', 'model_id'],
);
const planResult = obj(
  {
    ...analysis,
    status: text('Only ready plans include SQL.', {
      enum: ['ready', 'needs_clarification'],
    }),
    sql: text('Generated query for the selected target.'),
    dialect: text('SQL dialect when available.'),
  },
  ['status', 'model_id'],
);
const verification = obj(
  {
    model_id: modelId,
    status: text(
      'Verification outcome. Job completion alone does not establish validity.',
    ),
    original_verification: {},
    adapted_verification: {},
  },
  ['model_id', 'status'],
);
const taskId = text(
  'Copy the task_id returned by the corresponding operation.',
);
const accepted = obj(
  { status: { type: 'string', enum: ['accepted'] }, task_id: taskId },
  ['status', 'task_id'],
);
const task = (policy) =>
  obj(
    {
      ...(policy ? { task_id: taskId } : {}),
      status: text('Wait for completed or failed.', {
        enum: policy
          ? ['accepted', 'running', 'completed', 'failed']
          : ['running', 'completed', 'failed'],
      }),
      result: {
        type: 'object',
        nullable: true,
        description:
          'On completion, read the result for the operation that created this task.',
        anyOf: policy
          ? [
              { type: 'object', nullable: true, enum: [null] },
              obj(
                {
                  policy_id: policyId,
                  definition: obj({
                    summary: { type: 'string' },
                    quantities: list(
                      record,
                      'Inputs, derived values and outputs.',
                    ),
                    rules: list(record, 'Extracted rules.'),
                    tables: list(record, 'Policy tables.'),
                    references: list(record, 'Lookups.'),
                    assumptions: {},
                  }),
                },
                ['policy_id', 'definition'],
              ),
              obj({ policy_id: policyId, confirmed: { type: 'boolean' } }, [
                'confirmed',
                'policy_id',
              ]),
              obj(
                {
                  answer: obj(
                    {
                      status: {
                        type: 'string',
                        enum: [
                          'answered',
                          'clarification',
                          'conditional',
                          'conflicting',
                          'unresolved',
                          'no_solution',
                        ],
                      },
                      value: {},
                      steps: list(record, 'Calculation steps.'),
                      inputs: record,
                      conditions: strings,
                      explanation: { type: 'string' },
                    },
                    ['status'],
                  ),
                },
                ['answer'],
              ),
            ]
          : [model, verification, askResult, planResult],
      },
      error: text('Failure message when available.', { nullable: true }),
      ...(!policy ? { code: integer } : {}),
    },
    ['status'],
  );
const api = {
  openapi: '3.0.3',
  info: {
    title: 'ByteGenie API',
    version: '1.0.0',
    description:
      'Selected public operations for policies, semantic models and business intelligence. The version refers to this document.',
  },
  servers: [{ url: 'https://api.byte-genie.com' }],
  security: [{ ApiKey: [] }, { AccessToken: [] }],
  components: {
    securitySchemes: {
      ApiKey: { type: 'apiKey', in: 'header', name: 'X-API-Key' },
      AccessToken: { type: 'http', scheme: 'bearer' },
    },
  },
  paths: {},
};
const json = (schema, example) => ({ 'application/json': { schema, example } });
const receipt = { status: 'accepted', task_id: '0123456789abcdef'.repeat(3) };
const policyReceipt = {
  status: 'accepted',
  task_id: 'task_1700000000000_demo000001',
};
function add(
  tag,
  operationId,
  summary,
  description,
  path,
  body,
  example,
  response,
  sample,
  asyncMode = false,
) {
  const method = body ? 'post' : 'get';
  const parameters = Array.from(path.matchAll(/\{(\w+)\}/g), ([, name]) => ({
    in: 'path',
    name,
    required: true,
    schema: name === 'model_id' ? modelId : taskId,
  }));
  if (asyncMode)
    parameters.push({
      in: 'query',
      name: 'async',
      schema: flag(
        'Use async=true to receive a task ID and poll for completion.',
      ),
    });
  const responses = {};
  if (response)
    responses[200] = {
      description: 'Successful request',
      content: json(response, sample),
    };
  if (!response || asyncMode)
    responses[202] = {
      description: 'Accepted for processing',
      content: json(accepted, response ? receipt : policyReceipt),
    };
  responses[401] = { description: 'Missing or invalid credentials.' };
  if (body)
    responses[400] = {
      description: 'Invalid request or conflicting credentials.',
    };
  if (parameters.some((p) => p.in === 'path') || asyncMode)
    responses[404] = { description: 'Resource unavailable or task expired.' };
  if (body)
    responses[422] = {
      description: 'Invalid fields or unsupported operation for this input.',
    };
  if (asyncMode)
    responses[429] = {
      description: 'No free asynchronous worker. Wait before retrying.',
    };
  responses.default = {
    description:
      'Unexpected error. Inspect the HTTP status and error or detail field.',
  };
  const operation = {
    operationId,
    tags: [tag],
    summary,
    description,
    parameters,
    responses,
  };
  if (body)
    operation.requestBody = {
      required: true,
      content: json({ ...body, additionalProperties: false }, example),
    };
  (api.paths[path] ??= {})[method] = operation;
}
const policies = 'Policy reasoning',
  models = 'Business ontology',
  bi = 'Business intelligence';
const examplePolicy =
  'Customers earn 2 points per dollar spent. Gold members earn double points.';
const policy_id = 'loyalty_example';
add(
  policies,
  'formalize-policy',
  'Formalize a policy',
  'Turn policy text into a definition for review. Poll the policy task and inspect result.definition before confirming.',
  '/principio/policies/formalize',
  obj(
    {
      source: text('Plain text from the policy document.', {
        minLength: 1,
        maxLength: 200000,
      }),
      ...agent,
    },
    ['source'],
  ),
  { source: examplePolicy },
);
add(
  policies,
  'confirm-policy',
  'Confirm a policy',
  'Register a reviewed policy for reuse. Confirm only after checking the extracted rules. Wait for result.confirmed to be true.',
  '/principio/policies/confirm',
  obj({ policy_id: policyId }, ['policy_id']),
  { policy_id },
);
add(
  policies,
  'reason-over-policy',
  'Ask a policy question',
  'Apply a confirmed policy to a specific case. Poll for result.answer and inspect its status and conditions.',
  '/principio/policies/reason',
  obj(
    {
      policy_id: policyId,
      question: { ...question, maxLength: 12000 },
      fields: { ...record, description: 'Known inputs by field name.' },
      previous: {
        ...record,
        nullable: true,
        description: 'Optional context from a prior question.',
      },
      guidance: text('Additional domain guidance.'),
      ...agent,
    },
    ['policy_id', 'question'],
  ),
  {
    policy_id,
    question: 'How many points does a Gold member earn on a $150 purchase?',
  },
);
add(
  policies,
  'policy-task',
  'Read a policy task',
  'Use the task ID from a policy operation. The result depends on which step you submitted.',
  '/principio/monitoring/logs/task/{task_id}',
  null,
  null,
  task(true),
  {
    task_id: policyReceipt.task_id,
    status: 'completed',
    result: { policy_id, confirmed: true },
  },
);
const dataset_id = 'orders',
  model_id = 'sales_example';
const sales = { model_id, name: 'Sales', has_connection: true };
add(
  models,
  'list-datasets',
  'List datasets',
  'Find the dataset IDs and versions your account can use to build a model.',
  '/v1/bi/datasets',
  null,
  null,
  obj(
    {
      datasets: list(
        obj(
          {
            dataset_id: inputs.dataset_id,
            latest_version: integer,
            versions: list(integer, 'Available versions.'),
          },
          ['dataset_id', 'latest_version', 'versions'],
        ),
        'Registered datasets.',
      ),
    },
    ['datasets'],
  ),
  { datasets: [{ dataset_id, latest_version: 1, versions: [0, 1] }] },
);
add(
  models,
  'build-model',
  'Build a semantic model',
  'Discover tables and relationships in a registered dataset, or provide a logical schema. This creates a saved model.',
  '/v1/semantic-models',
  obj(inputs, ['name', 'dataset_id']),
  {
    name: 'Sales',
    dataset_id,
    version: 1,
    rules: 'Net sales equal gross sales minus refunds.',
  },
  model,
  {
    ...sales,
    tables: [
      { name: 'orders', columns: [{ name: 'refunds', dataType: 'decimal' }] },
    ],
    relationships: [],
  },
  true,
);
add(
  models,
  'list-models',
  'List semantic models',
  'Find the IDs and revisions of your existing semantic models.',
  '/v1/semantic-models',
  null,
  null,
  obj({ models: list(summary, 'Models available to you.') }, ['models']),
  { models: [sales] },
);
add(
  models,
  'get-model',
  'Inspect a semantic model',
  'Check available fields, keys and approved relationships before writing a question.',
  '/v1/semantic-models/{model_id}',
  null,
  null,
  model,
  {
    ...sales,
    tables: [{ name: 'orders', primary_key: ['order_id'] }],
    relationships: [],
  },
);
add(
  models,
  'verify-model',
  'Verify a semantic model',
  'Check the model against supplied rules or send an empty JSON object to use its associated rules. A model without either returns 422.',
  '/v1/semantic-models/{model_id}/verify',
  obj({ rules }),
  { rules: 'Refunds cannot exceed gross sales.' },
  verification,
  { model_id, status: 'verified' },
  true,
);
const q = { model_id, question: 'What were net sales in March 2026?' };
add(
  bi,
  'ask-data',
  'Ask a data question',
  'Get a calculated answer or a clarification request. Check the outcome, assumptions and missing facts.',
  '/v1/bi/ask',
  obj(
    {
      ...query,
      include_sql: flag('Include available SQL details in the answer.'),
    },
    ['model_id', 'question'],
  ),
  q,
  askResult,
  {
    model_id,
    status: 'solved',
    answers: [{ kind: 'value', value: 8500, conditions: [] }],
    assumptions: [],
    missing_facts: [],
  },
  true,
);
add(
  bi,
  'plan-data',
  'Generate SQL',
  'Plan a query for execution in your own environment. Review the SQL and assumptions before running it.',
  '/v1/bi/plan',
  obj(query, ['model_id', 'question']),
  { ...q, sql_target: 'superset' },
  planResult,
  {
    model_id,
    status: 'ready',
    sql: "SELECT SUM(gross_sales - refunds) AS net_sales FROM orders WHERE order_date >= '2026-03-01' AND order_date < '2026-04-01'",
    assumptions: [],
  },
  true,
);
add(
  'Analytics tasks',
  'analytics-task',
  'Read an analytics task',
  'Use the same account that started the task. Retrieve the result within one hour. A missing or expired task returns 404.',
  '/v1/tasks/{task_id}',
  null,
  null,
  task(false),
  {
    status: 'completed',
    result: {
      model_id,
      status: 'solved',
      answers: [{ kind: 'value', value: 8500, conditions: [] }],
    },
  },
);
export default api;
