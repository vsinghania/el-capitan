# TypeScript SDK guidelines

Organize production modules by capability. A root client composes the capability
clients and an instance-owned HTTP adapter. Keep public interfaces and
capability-local types separate from the internal wire models. Pass dependencies
through constructors at meaningful boundaries. Keep imports directional and
acyclic. Keep generation and runtime validation tied to the canonical API.

Use PascalCase for types and classes, camelCase for descriptive methods, and
snake_case for variables, properties and filenames. Use `xyz.types.ts` for
domain types and `xyz_interface.ts` for interfaces. Use two spaces, semicolons,
single quotes, and `.js` extensions in relative imports. Name numeric units in
fields and constants. Generated files follow the generator's conventions.

Prefer small cohesive classes, explicit static factories, typed request
objects, and descriptive methods. Keep behavior inside classes. Scripts,
tests and generated files may use standalone functions. Prefer async/await
with try/finally for resource ownership. Preserve strict compiler settings,
exact optional properties and checked indexed access. Use unknown at validation
boundaries and discriminated unions for exclusive request modes.

Keep configuration, credentials and optional consumer-provided logging on the
client instance. Use snake_case structured metadata and omit credentials and
payloads. The library has no global logger, server or storage framework,
singleton, or implicit background processes.

Write one-line imperative commit subjects with conventional prefixes.
