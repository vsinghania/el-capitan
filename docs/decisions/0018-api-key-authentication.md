# ADR 0018 — Tenant and operator API credentials

Status accepted for D0.2 Phase 1B.

Tenant and operator credentials use different prefixes, tables and
authentication paths. A token contains a public key ID and a random 256-bit
secret encoded as unpadded URL-safe Base64. PostgreSQL stores the SHA-256 hash
of the secret. The service compares hashes in constant time and validates
expiration and revocation in PostgreSQL on every authentication lookup.
A rejected credential gets the generic 401 response. A lookup failure closes
access and returns 503. Revocation applies to subsequent lookups on every
instance. Requests already authenticated may finish.

All tenant keys have the access of their owning tenant. All operator keys
have the same administrative access. Operator identity has no tenant
membership. Trusted database CLI access bootstraps and manages operator
credentials. Operator-authenticated HTTP and the CLI share the tenant and key
services. Names and expiration are provisioning metadata. Lists return
metadata, and revocation records its first timestamp. Creation emits the
credential once through CLI stdout or an HTTP response with
`Cache-Control: no-store`. Recover a lost creation response by finding and
revoking the key, then creating another.

Require TLS on non-loopback listeners, or terminate HTTPS at a trusted proxy
in front of a loopback listener. Use TLS for deployed clients. Tokens and
credential hashes stay out of application logs and metric labels.
The local Compose listener is covered by
[ADR 0029](0029-development-compose-server.md).

The Phase 1B trust model uses operator and tenant API keys. RBAC, scoped
permissions, user accounts, external identity providers and credential
caching are deferred. [Administration guide](../../api/administration-v1.md)
