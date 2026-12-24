const shell = (s) => "'" + s.replaceAll("'", "'\\''") + "'";
export function requestCode(spec, params, body, asyncMode) {
  const { path, method } = spec;
  const url =
    'https://api.byte-genie.com' +
    path.replace(/\{(\w+)\}/g, (_, name) => encodeURIComponent(params[name])) +
    (asyncMode ? '?async=true' : '');
  const data = spec.body ? JSON.stringify(JSON.parse(body)) : null;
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
    'request = Request(',
    '    ' + JSON.stringify(url) + ',',
    ...(data ? ['    data=' + JSON.stringify(data) + '.encode("utf-8"),'] : []),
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
