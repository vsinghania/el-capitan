import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { join, relative } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

const root = fileURLToPath(new URL('../src/', import.meta.url));

function findViolations(path, text) {
  const source = ts.createSourceFile(path, text, ts.ScriptTarget.Latest, true);
  const violations = [];
  inspect(source);
  return violations;

  function line(position) {
    return source.getLineAndCharacterOfPosition(position).line + 1;
  }

  function report(node, rule) {
    const { line: row, character } = source.getLineAndCharacterOfPosition(node.getStart(source));
    violations.push(`${path}:${row + 1}:${character + 1} ${rule}`);
  }

  function inspect(node) {
    if (ts.isFunctionLike(node)) {
      checkList(node, node.parameters, 'Use one parameter per line in multiline declarations');
    }
    if (ts.isCallExpression(node) || ts.isNewExpression(node)) {
      checkList(node, node.arguments, 'Use one argument per line in multiline calls');
    }
    if (ts.isObjectLiteralExpression(node)) {
      checkList(node, node.properties, 'Use one property per line in multiline object literals');
    }
    if (ts.isTypeLiteralNode(node) || ts.isInterfaceDeclaration(node)) {
      checkList(node, node.members, 'Use one member per line in multiline object types');
    }
    if (ts.isObjectBindingPattern(node)) {
      checkList(node, node.elements, 'Use one property per line in multiline object destructuring');
    }
    if (ts.isIfStatement(node)) {
      checkBody(node.thenStatement);
      if (node.elseStatement && !ts.isIfStatement(node.elseStatement)) {
        checkBody(node.elseStatement);
      }
    }
    if (ts.isIterationStatement(node, false)) {
      checkBody(node.statement);
    }
    ts.forEachChild(node, inspect);
  }

  function checkList(node, items, rule) {
    if (!items || items.length < 2) {
      return;
    }
    const children = node.getChildren(source);
    const index = children.findIndex(child =>
      child.kind === ts.SyntaxKind.SyntaxList && child.pos === items.pos && child.end === items.end
    );
    const opening = children[index - 1];
    const closing = children[index + 1];
    if (!opening || !closing || line(opening.getStart(source)) === line(closing.getStart(source))) {
      return;
    }
    for (let index = 1; index < items.length; index++) {
      if (line(items[index - 1].end - 1) === line(items[index].getStart(source))) {
        report(items[index], rule);
      }
    }
  }

  function checkBody(body) {
    if (!ts.isBlock(body)) {
      report(body, 'Use braces around conditional and loop bodies');
      return;
    }
    const first = body.statements[0];
    const last = body.statements.at(-1);
    if (first && (
      line(body.getStart(source)) === line(first.getStart(source)) ||
      line(last.end - 1) === line(body.end - 1)
    )) {
      report(body, 'Use multiline conditional and loop bodies');
    }
  }
}

test('handwritten SDK source follows structural formatting conventions', () => {
  const files = readdirSync(root, { recursive: true, withFileTypes: true })
    .filter(entry => entry.isFile() && entry.name.endsWith('.ts') && !entry.name.endsWith('.gen.ts'))
    .map(entry => join(entry.parentPath, entry.name))
    .sort();
  assert.ok(files.length > 0, 'Expected handwritten SDK sources');
  const violations = files.flatMap(path => findViolations(relative(root, path), readFileSync(path, 'utf8')));
  assert.equal(violations.length, 0, violations.join('\n'));
});

test('convention checks identify packed lists and compressed control flow', () => {
  const source = [
    'class Example {',
    '  constructor(',
    '    first: string, second: string',
    '  ) {}',
    '}',
    'const options = {',
    '  first: 1, second: 2',
    '};',
    'invoke(',
    '  options, () => new Example(',
    '    "a", "b"',
    '  )',
    ');',
    'type Pair = {',
    '  first: number; second: number;',
    '};',
    'const {',
    '  first, second',
    '} = options;',
    'if (first) run();',
    'else if (second) { stop(); }',
    'else stop();',
    'for (const item of items) consume(item);',
    'for (let index = 0; index < 2; index++) consume(index);',
    'for (const key in options) consume(key);',
    'while (ready) run();',
    'do { run(); } while (ready);'
  ].join('\n');

  assert.deepEqual(findViolations('fixture.ts', source), [
    'fixture.ts:3:20 Use one parameter per line in multiline declarations',
    'fixture.ts:7:13 Use one property per line in multiline object literals',
    'fixture.ts:10:12 Use one argument per line in multiline calls',
    'fixture.ts:11:10 Use one argument per line in multiline calls',
    'fixture.ts:15:18 Use one member per line in multiline object types',
    'fixture.ts:18:10 Use one property per line in multiline object destructuring',
    'fixture.ts:20:12 Use braces around conditional and loop bodies',
    'fixture.ts:21:18 Use multiline conditional and loop bodies',
    'fixture.ts:22:6 Use braces around conditional and loop bodies',
    'fixture.ts:23:27 Use braces around conditional and loop bodies',
    'fixture.ts:24:41 Use braces around conditional and loop bodies',
    'fixture.ts:25:28 Use braces around conditional and loop bodies',
    'fixture.ts:26:15 Use braces around conditional and loop bodies',
    'fixture.ts:27:4 Use multiline conditional and loop bodies'
  ]);
});

test('convention checks accept compact expressions and multiline bodies', () => {
  const source = `
interface Pair {
  readonly first: number;
  readonly second: number;
}
const { first, second } = { first: 1, second: 2 };
invoke(first, second);
invoke({
  first,
  second
});
if (first) {
  run();
} else if (second) {
  stop();
} else {
  wait();
}
while (ready) {
  run();
}
`;

  assert.deepEqual(findViolations('fixture.ts', source), []);
});
