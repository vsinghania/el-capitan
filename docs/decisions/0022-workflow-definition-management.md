# ADR 0022 — Tenant-private workflow definitions

## Decision

Version workflow definitions independently per tenant and workflow name. Allocate
the next version by updating the logical definition row inside the transaction
that inserts the version, its nodes and its edges. Store registration keys in a
workflow-specific namespace. An identical retry returns the original version.
A new key allocates a version even when its content hash matches an existing one.

A node has a key unique to its graph, a persistent node identity, and an exact
pinned task definition version. A workflow tenant may pin its own private
contracts and system-owned global task contracts. Composite foreign keys keep
each edge within its tenant and workflow version and enforce the pinned task
version and owner. Workflow definitions are tenant-private.

The graph supports disconnected components and any number of roots and terminal
nodes. Kahn's algorithm rejects cycles. Explicit edges determine ancestry. Node
input mappings may read workflow input and transitive ancestor output. Workflow
output mappings may read workflow input and any declared node's output. The
mapping grammar consists of JSON, RFC 6901 pointers and explicit literal
wrappers. Reference results and literal contents are copied as JSON values.

Registration compiles workflow schemas and verifies graph shape, mappings and
explicit node policy overrides against the pinned defaults. The same validation
path accepts an anonymous graph in memory. Execution-time pointer traversal,
mapped payload validation and effective policy snapshots belong to run
admission and execution.

## Consequences

Migration 8 adds registry tables without altering the schema 7 task lifecycle.
The registry uses PostgreSQL alone. Schema references cannot load external
resources. Definition registration, exact lookup and resolution have explicit
size limits. No graph is scheduled or executed by these APIs.

[Canonical representation and HTTP contract](../../api/workflow-definitions-v1.md)
