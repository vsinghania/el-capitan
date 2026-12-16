import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

export const open_api = JSON.parse(readFileSync(new URL('../../../api/openapi.json', import.meta.url), 'utf8'));

export function canonicalOperations(path_pattern) {
  const operations = [];
  for (const [path, routes] of Object.entries(open_api.paths)) {
    if (!path_pattern.test(path)) continue;
    const route_pattern = new RegExp('^' + path.replace(/\{[^}]+\}/g, '[^/]+') + '$');
    for (const method of ['get', 'post', 'put', 'patch', 'delete']) {
      const operation = routes[method];
      if (!operation) continue;
      operations.push({
        id: operation.operationId,
        method: method.toUpperCase(),
        path_pattern: route_pattern,
        parameters: [...(routes.parameters ?? []), ...(operation.parameters ?? [])].map(resolve),
        request: operation.requestBody?.content?.['application/json']?.schema,
        responses: Object.fromEntries(Object.entries(operation.responses)
          .filter(([status]) => /^2\d\d$/.test(status)).map(([status, response]) => [status, resolve(response)]))
      });
    }
  }
  return operations;
}

export function assertCanonicalExchange(operations, url, init, status, response_has_body, observed) {
  const operation = operations.find(candidate => candidate.method === init.method &&
    candidate.path_pattern.test(url.pathname));
  assert.ok(operation, `Undocumented endpoint ${init.method} ${url.pathname}`);
  assert.ok(Object.hasOwn(operation.responses, status), `Unexpected HTTP ${status} for ${operation.id}`);
  assert.equal(Boolean(operation.responses[status].content?.['application/json']), response_has_body);
  for (const name of url.searchParams.keys()) {
    assert.ok(operation.parameters.some(param => param.in === 'query' && param.name === name), name);
  }
  for (const parameter of operation.parameters) {
    if (!parameter.required) continue;
    if (parameter.in === 'header') assert.ok(init.headers.has(parameter.name), parameter.name);
    if (parameter.in === 'query') assert.ok(url.searchParams.has(parameter.name), parameter.name);
  }
  if (operation.request) {
    const schema = resolve(operation.request);
    const body = JSON.parse(init.body);
    for (const field of Object.keys(body)) {
      assert.ok(Object.hasOwn(schema.properties, field), `${operation.id}.${field}`);
    }
    for (const field of schema.required ?? []) {
      assert.ok(Object.hasOwn(body, field), `${operation.id}.${field}`);
    }
  }
  observed.add(`${operation.id}:${status}`);
}

export function assertCompleteCoverage(operations, observed) {
  const expected = operations.flatMap(({ id, responses }) => Object.keys(responses).map(status => `${id}:${status}`));
  assert.deepEqual([...observed].sort(), expected.sort());
}

function resolve(value) {
  if (value.$ref) {
    return value.$ref.slice(2).split('/').reduce((object, key) => object[key], open_api);
  }
  return value;
}
