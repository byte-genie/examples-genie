const shell = (s) => "'" + s.replaceAll("'", "'\\''") + "'";
export function requestCode(spec, params, body, asyncMode) {
  const { path, method } = spec;
  const url =
    'https://api.byte-genie.com' +
    path.replace(/\{(\w+)\}/g, (_, name) => encodeURIComponent(params[name])) +
    (asyncMode ? '?async=true' : '');
  const data = spec.body ? JSON.stringify(JSON.parse(body), null, 2) : null;
  const curl = [
    'curl -sS --fail-with-body ' + shell(url),
    '  -H "X-API-Key: $BYTEGENIE_API_KEY"',
  ];
  if (data)
    curl.push("  -H 'Content-Type: application/json'", '  -d ' + shell(data));
  const python = [
    'import json, os',
    'from urllib.request import Request, urlopen',
    '',
    ...(data ? ['payload = ' + pythonLiteral(JSON.parse(data)), ''] : []),
    'request = Request(',
    '    ' + JSON.stringify(url) + ',',
    ...(data ? ['    data=json.dumps(payload).encode("utf-8"),'] : []),
    '    headers={',
    '        "X-API-Key": os.environ["BYTEGENIE_API_KEY"],',
    ...(data ? ['        "Content-Type": "application/json",'] : []),
    '    },',
    '    method="' + method + '",',
    ')',
    'with urlopen(request, timeout=120) as response:',
    '    print(json.load(response))',
  ];
  return { curl: curl.join(' \\\n'), python: python.join('\n') };
}

// Preserve JSON strings verbatim when translating data to Python literals.
function pythonLiteral(value, depth = 0) {
  if (value === null) return 'None';
  if (typeof value === 'boolean') return value ? 'True' : 'False';
  if (typeof value !== 'object') return JSON.stringify(value);
  const array = Array.isArray(value);
  const [open, close] = array ? ['[', ']'] : ['{', '}'];
  const entries = Object.entries(value);
  if (!entries.length) return open + close;
  const pad = '    '.repeat(depth);
  const lines = entries.map(
    ([key, item]) =>
      pad +
      '    ' +
      (array ? '' : JSON.stringify(key) + ': ') +
      pythonLiteral(item, depth + 1) +
      ',',
  );
  return [open, ...lines, pad + close].join('\n');
}
