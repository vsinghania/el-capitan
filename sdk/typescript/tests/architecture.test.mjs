import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { join, relative, resolve, sep } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';
import * as sdk from '../dist/index.js';

const root = fileURLToPath(new URL('../src/', import.meta.url));
const capabilities = new Set(['task_definition', 'workflow_definition', 'task', 'workflow_run', 'suspension', 'schedule']);
const private_modules = new Set(['transport', 'protocol']);
const public_http_modules = new Set(['public_api_client.ts', 'public_request.ts', 'retry_policy.ts']);
const files = readdirSync(root, { recursive: true, withFileTypes: true })
  .filter(entry => entry.isFile() && entry.name.endsWith('.ts'))
  .map(entry => join(entry.parentPath, entry.name));

test('TypeScript import graph preserves capability and package boundaries', () => {
  const graph = new Map();
  for (const path of files) {
    const source = ts.createSourceFile(path, readFileSync(path, 'utf8'), ts.ScriptTarget.Latest, true);
    const owner = relative(root, path).split(sep)[0];
    const edges = [];
    inspect(source);
    graph.set(path, edges);

    function inspect(node) {
      if (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) {
        const specifier = node.moduleSpecifier?.text;
        if (specifier) dependency(specifier, node);
      }
      if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword) {
        assert.fail(`${path} uses a dynamic import`);
      }
      if (ts.isImportTypeNode(node) && ts.isLiteralTypeNode(node.argument) && ts.isStringLiteral(node.argument.literal)) {
        dependency(node.argument.literal.text, node);
      }
      if (ts.isVariableStatement(node) && node.parent === source) {
        assert.ok(node.declarationList.flags & ts.NodeFlags.Const, `${path} has mutable module state`);
      }
      if (ts.isPropertyDeclaration(node) && node.modifiers?.some(value => value.kind === ts.SyntaxKind.StaticKeyword)) {
        assert.ok(node.modifiers.some(value => value.kind === ts.SyntaxKind.ReadonlyKeyword), `${path} has mutable static state`);
      }
      ts.forEachChild(node, inspect);
    }

    function dependency(specifier, node) {
      if (specifier.startsWith('node:') || specifier === 'amqplib') {
        const allowed = {
          amqplib: ['worker/broker/rabbit_broker.ts'],
          'node:crypto': ['common/operation_id.ts', 'stdlib/sha256_handler.ts'],
          'node:timers/promises': ['common/clock.ts']
        };
        assert.ok(allowed[specifier]?.includes(relative(root, path).split(sep).join('/')), `${path} imports ${specifier}`);
        return;
      }
      assert.ok(specifier.startsWith('.') && specifier.endsWith('.js'), `${path} imports ${specifier}`);
      const target = resolve(path, '..', specifier.replace(/\.js$/, '.ts'));
      assert.ok(files.includes(target), `${path} imports outside the SDK: ${specifier}`);
      edges.push(target);
      const target_module = relative(root, target).split(sep)[0];
      if (capabilities.has(owner)) {
        assert.ok(!['client', 'index.ts'].includes(target_module), `${path} imports the composition root`);
        if (target_module !== owner && capabilities.has(target_module)) {
          const shared_wire_formats = {
            task: ['../task_definition/task_definition_response.js'],
            workflow_definition: ['../task_definition/task_definition_response.js'],
            workflow_run: [
              '../task/task_response.js',
              '../workflow_definition/workflow_definition_request.js'
            ]
          };
          assert.ok((specifier.endsWith('.types.js') && node.importClause?.isTypeOnly) ||
            shared_wire_formats[owner]?.includes(specifier),
            `${path} imports capability implementation ${specifier}`);
        }
      }
      if (private_modules.has(owner)) {
        assert.ok(!capabilities.has(target_module) && !['client', 'index.ts'].includes(target_module),
          `${path} imports public client code`);
      }
      if (owner !== 'index.ts' && owner !== 'stdlib' && owner !== 'worker') assert.notEqual(target_module, 'worker');
      if (owner === 'worker') assert.notEqual(target_module, 'client');
      if (owner === 'protocol') assert.notEqual(target_module, 'transport');
      const filename = relative(root, path).split(sep).at(-1);
      if (owner === 'common' && ['clock.ts', 'operation_budget.ts'].includes(filename)) {
        assert.equal(target_module, 'common', `${path} imports beyond shared infrastructure: ${specifier}`);
      }
      const shared_http = owner === 'transport' && !public_http_modules.has(filename);
      if ((owner === 'worker' || shared_http) && target_module === 'transport') {
        assert.ok(!public_http_modules.has(relative(root, target).split(sep).at(-1)),
          `${path} imports public HTTP execution: ${specifier}`);
      }
      if (owner === 'index.ts') {
        assert.ok(!private_modules.has(target_module), `package exports ${specifier}`);
        if (target_module === 'worker') {
          assert.ok(/^\.\/worker\/(?:el_capitan_worker|worker_errors|worker_outcome|types\/worker\.types)\.js$/.test(specifier),
            `package exports a private worker module: ${specifier}`);
        }
      }
    }
  }
  const visited = new Set();
  const stack = new Set();
  for (const path of graph.keys()) visit(path);

  function visit(path) {
    assert.ok(!stack.has(path), `SDK contains a cycle at ${path}`);
    if (visited.has(path)) return;
    stack.add(path);
    for (const target of graph.get(path)) visit(target);
    stack.delete(path);
    visited.add(path);
  }
});

test('package exposes only the public entry point and pins the AMQP dependency', () => {
  assert.deepEqual(Object.keys(sdk).sort(), [
    'APIError', 'ConfigurationError', 'ExactJson', 'LosslessNumber', 'ProtocolError', 'RequestCancelledError',
    'RequestTimeoutError', 'RequestValidationError', 'TransportError', 'ElCapitanClient', 'ElCapitanSdkError',
    'ElCapitanWorker', 'WorkerOutcome', 'Sha256Handler', 'WorkerAuthenticationError', 'WorkerProtocolError',
    'CheckpointClosedError', 'CheckpointRejectedError', 'CheckpointUncertainError', 'PermanentTaskError'
  ].sort());
  const manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
  assert.deepEqual(Object.keys(manifest.exports), ['.']);
  assert.notEqual(manifest.private, true);
  assert.equal(manifest.publishConfig.access, 'public');
  assert.deepEqual(Object.keys(manifest.dependencies), ['amqplib']);
  assert.match(manifest.dependencies.amqplib, /^\d+\.\d+\.\d+$/);
});
