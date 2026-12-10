# Workflow Engine TypeScript protocol

This private package provides generated HTTP and AMQP models and an exact JSON
number codec. It targets Node.js 22 or newer, ESM and strict TypeScript. The
HTTP client and worker are scheduled for D0.3 Phases 2 and 3.

From this directory:

```sh
npm ci
npm run generate
npm run typecheck
npm test
```

`npm run build` emits JavaScript and declarations in `dist/`. The protocol
types represent JSON numbers as `WireNumber`. The codec preserves their source
tokens, including integers above `Number.MAX_SAFE_INTEGER`, decimal fractions
and exponents. Call `toInt64()` to extract exact signed 64-bit values. Use
ordinary property presence checks to distinguish omitted properties and null.

The codec preserves numeric values and does not validate a document against
OpenAPI or enforce HTTP/AMQP transport limits. Consult the
[protocol development guide](../../docs/sdk-development.md) for those contracts.

[Apache License 2.0](LICENSE)
