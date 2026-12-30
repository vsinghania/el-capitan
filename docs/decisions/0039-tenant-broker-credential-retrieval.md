# ADR 0039 — Tenant broker credential retrieval

Accepted. Replaces the rule of [ADR 0036](0036-tenant-provisioning.md) that broker
passwords are never stored. Its provisioning, lease and rotation decisions stay.

## Context

The engine returned a tenant's broker URL once and kept nothing. An operator had to
carry it to every worker by hand, again after each rotation. A lost response could
only be repaired by a rotation, which disconnects running workers.

## Decision

**The tenant reads its own credentials.** `GET /v1/tenants/me/broker-credentials`
returns the broker URL that was issued last to the tenant of the API key. It writes
nothing and does not call RabbitMQ, so it cannot rotate anything and works during a
management outage. The tenant keeps one broker user.

**A right on the key.** `can_read_broker_credentials` is false unless an operator sets
it when the key is issued. Existing keys do not gain it. An API key authenticates to
the engine and a broker URL to RabbitMQ. The right joins them, so it is explicit. It
is one column and not a role model. The worker protocol does not check it.

**Passwords are encrypted, not hashed.** RabbitMQ needs the original password. The
broker account stores it with AES-256-GCM and a random nonce. Tenant ID and username are
authenticated with it, so a ciphertext copied to another tenant or left over from an
earlier user cannot be decrypted. API keys stay hashes.

**The key belongs to the deployment.** `BROKER_CREDENTIALS_ENCRYPTION_KEY` is required
with the management settings and is never written to PostgreSQL. A database copy alone
gives no broker access. The engine does not start without the key, because it would
otherwise issue passwords that it cannot store.

**One commit per generation.** The attempt encrypts its password before it calls
RabbitMQ. The commit that makes the attempt's user current also writes the password,
and for a creation activates the tenant. Username and password therefore always
belong together, and an attempt that lost its lease writes neither.

**An unfinished change blocks reads.** A rotation deletes the old user before it
commits the new one. While `change_pending` is true the stored user may already be gone,
so a read returns 503 `broker_credentials_pending`. This also covers a rotation that
failed early and left the old user working. The engine cannot tell the difference
after a crash.

**No automatic adoption.** A tenant without a stored password gets 409
`broker_credentials_not_stored` until an operator rotates its credentials. A migration
could only obtain a password by replacing the user, which disconnects workers.

## Consequences

- A leaked key with the right gives broker access until the key is revoked and the
  broker credentials are rotated. Revoking the key alone does not change the password.
- The engine process and its environment can now recover every stored broker password.
  They already held a RabbitMQ administrator credential.
- There is one encryption key. After a change, the passwords stored before cannot be
  read until each tenant is rotated. Workers keep running, because RabbitMQ is not
  involved.
- A replayed creation still returns metadata only.
- A client that read just before a rotation holds revoked credentials and must read
  again. Workers do not do this by themselves.
- Schema 17 can be reversed. Its down migration deletes the stored passwords and rights.

## Alternatives

- Returning the credentials to every tenant key: gives existing keys access that
  nobody granted.
- Returning them on a replayed creation: only the operator can replay, and the response
  would no longer be safe to repeat.
- Creating a broker user per read or per key: a read would change RabbitMQ, and each
  user would need its own cleanup.
- Encryption in PostgreSQL with `pgcrypto`: sends the key to the database.
- A key management service or several active keys: more infrastructure than one
  deployment needs now. The first byte of each ciphertext names its format, so that a
  later version can add this.
- Reading the password from RabbitMQ: it stores only a hash.
