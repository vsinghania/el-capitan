# ADR 0041 — Display names of logical definitions

Accepted. Extends [ADR 0016](0016-dynamic-task-definitions.md),
[ADR 0019](0019-global-task-definitions.md) and
[ADR 0022](0022-workflow-definition-management.md). Versions stay immutable.

## Context

Task and workflow definitions had only their identifier, such as `repository.parse`.
References, queues and cursors use it, so it cannot change, and it accepts only ASCII.
Consumers that show definitions to people kept their own table of labels or derived one
from the identifier.

## Decision

**The name belongs to the logical definition.** `display_name` is a nullable column on
`task_definitions` and `workflow_definitions`. Clients can change it at any time. Versions do
not store it. Every response shows the current value, also for old
versions and replays, so clients never see two names for one definition.

**It never identifies anything.** It is not unique, not a sort key and not accepted in a
reference. The engine does not derive one from the identifier, because only the owner
knows a good label. A missing name is absent in responses.

**One small rule for text.** Surrounding whitespace is removed, then 1 to 128 code points
without control characters are accepted. There is no Unicode normalization, so the stored
text is what the client sent. `internal/displayname` owns the rule and both registries, the
HTTP API and the CLI use it. PostgreSQL checks only the length.

**A supplied name is part of the request, not of the contract.** The registration
fingerprint is extended only when the member is present, with null distinct from
absent. Earlier fingerprints therefore stay valid. The content hash never changes, so
pins and workers are unaffected. A replay returns before it writes and cannot
undo a later rename.

**Registration and PATCH update the same row.** Registration sets the name in the
statement that allocates the version, which already locks the logical row. PATCH sets one
column under the same lock. A registration without a name keeps a concurrent rename, and a
PATCH keeps a concurrent version. When both supply a name, the later commit wins.

**Ownership follows the definition.** A tenant changes its own definitions and gets 404 for
others and for global ones, with no fallback between scopes. Operators change global
definitions through the admin API or CLI. The built-in installer names a definition only
when it creates version 1, so an operator's choice survives reinstallation.

## Consequences

- SDKs do not retry a PATCH, as with schedules. It has no idempotency key, and a delayed
  repeat could overwrite a newer name.
- Adding `display_name` to a registration that was already sent under the same key is a
  conflict. Use PATCH for existing definitions.
- Two clients that set names at the same time do not see a conflict. Labels do not
  need revision checks.
- Runs, tasks and schedules do not include display names. A client that needs one reads the
  definition.
- Schema 18 can be reversed, which deletes the names.

## Alternatives

- A name per version: a corrected label would need a new version, and old versions would
  keep the wrong one.
- Including it in the content hash: a label would change the executable contract.
- Leaving it out of the fingerprint: a changed request under the same key would look like
  a replay and silently ignore the new name.
- Applying the name on replay: a delayed retry would undo a rename.
