# Log in with a token of your identity provider

A client can log in with a signed token (JWT) that your identity provider issued, instead of the
static token of [`auth init`](bolt-auth.md). The token only says **who** it is. What that login may
read and write still comes from the policy file, and no claim of the token changes it.

It is off by default, and static tokens keep working beside it.

```mermaid
flowchart LR
  P[Identity provider] -- signed token --> C[Client]
  P -. public keys .-> J[Your job or sidecar]
  J -- writes --> K[jwks.json]
  C -- "Bolt, scheme bearer" --> S[Brainwire]
  K -- "read again every 5 s" --> S
  F[policy.json] -- "jwt_subject: which login,<br/>and what it may do" --> S
```

The server never opens a connection to the provider. You bring it the keys as a file.

## Turn it on

**1. Get the provider's public keys** (its JWKS document) into a file:

```sh
curl -fsS https://idp.example.com/.well-known/jwks.json -o jwks.next && mv jwks.next jwks.json
```

**2. Say what a token must look like.** The first three settings go together, and need
`server.auth_file`. If one is missing, or the file is not valid, the server does not start.

```toml
[server]
auth_file = "/run/brainwire/policy.json"

[jwt]
jwks_file = "/run/brainwire/jwks.json"
issuer = "https://idp.example.com/"
audience = "brainwire"
```

| Key | Default | Environment variable | What it is |
| --- | --- | --- | --- |
| `jwt.jwks_file` | unset | `BRAINWIRE_JWT_JWKS_FILE` | The public keys. Unset is no token login |
| `jwt.issuer` | | `BRAINWIRE_JWT_ISSUER` | The `iss` of the token, character by character |
| `jwt.audience` | | `BRAINWIRE_JWT_AUDIENCE` | A value its `aud` must have. Use one that only this server has, so that a token made for another application does not work here |
| `jwt.claim` | `sub` | `BRAINWIRE_JWT_CLAIM` | The claim that names the login. Take one that people cannot change themselves at the provider |

**3. Name the subject in the policy.** A principal accepts tokens only when it has a `jwt_subject`,
the exact value of that claim:

```json
{"principals": [
  {"id": "alice", "jwt_subject": "7f3c9a52-alice",
   "graphs": {"tickets": "read"}, "instance_admin": false,
   "node_visibility": {"principals": ["user:tickets:alice"]}},
  {"id": "loader", "token_sha256": "SHA256_OF_ITS_STATIC_TOKEN",
   "graphs": {"tickets": "write"}, "instance_admin": false}
]}
```

- A token whose subject is only the `id` of a principal does not log in. Nobody becomes `admin` by
  taking that name at the provider.
- A principal has a `jwt_subject`, a `token_sha256` or both. Policy files from before need no change.
- Two principals with the same `jwt_subject` make the policy invalid.

**4. Connect.** Use [TLS](protected-transport.md): whoever sees a token can use it until it expires.

```python
from neo4j import GraphDatabase, bearer_auth
driver = GraphDatabase.driver("bolt+s://graph.example.com:7687", auth=bearer_auth(token))
```

```js
const driver = neo4j.driver('bolt+s://graph.example.com:7687', neo4j.auth.bearer(token));
```

For a program that outlives its token, give the driver a way to get the next one (`AuthManagers.bearer`
in Python, `neo4j.authTokenManagers.bearer` in JavaScript, `AuthTokenManagers.bearer` in Java) and
tell it when each token expires. It then changes the token without a new connection.

## What a token needs

- Signed with **RS256** (RSA of 2048 to 8192 bits, exponent 65537), **ES256** or **EdDSA**
  (Ed25519). The header names the key with `kid`, and its `alg` must be the one of that key.
- `iss`, `aud`, and `exp` in the future. `nbf` and `iat`, if there, may be 60 seconds ahead. There is
  no such margin on `exp`. Times are whole seconds.
- At most 16 KiB.

Keys the token brings along (`jwk`, `jku`, `x5u`) are ignored. A token with `crit`, with a claim
twice, or with a `typ` other than `JWT` or `at+jwt` is refused.

In the key file, keys for encryption or for other algorithms are left out. A private key, an RSA key
that is too short, a signing key without `kid`, or two with the same one, make the whole file invalid.

A refused client is only told `Neo.ClientError.Security.Unauthorized`, `authentication failed`. The
[audit log](audit-log.md) has the reason, without the token or its subject.

## When a session ends

| What happened | The next request gets | What drivers do |
| --- | --- | --- |
| The token expired | `Neo.ClientError.Security.TokenExpired` | Drop the connection. With a token manager they get a new token, and managed transactions (`executeRead`, `execute_read`) try again by themselves |
| Its key or `jwt_subject` left the files, or another part of the principal changed | `Neo.ClientError.Security.AuthorizationExpired` | Drop the connection and log in again |

The connection is closed after that answer.

- **An open transaction is rolled back**, also when the next request is its `COMMIT`. Let a token
  live longer than your longest transaction.
- **A statement that is already running ends first.** The rows it still has to send stop within a
  page of 1000. A `CALL { } IN TRANSACTIONS` goes on committing its batches until it ends.
- An idle connection is not closed by itself. It just cannot ask anything any more, except to log off
  and log on with a new token.

Expiry uses the clock of the server, so keep that clock right.

## Rotate the keys

Refresh the file from a scheduled job, more often than the provider changes its keys. The server
reads it every 5 seconds and nobody notices a change:

1. The provider publishes the new key beside the old one, and the job copies both.
2. The provider signs with the new key. Tokens of both work.
3. The provider removes the old key when its last tokens expired, and the job copies that.

**To stop a key at once**, take it out of the file: its sessions end at their next request. To stop
all tokens, write `{"keys":[]}`. To stop one person, take the `jwt_subject` out of the policy, or
remove the principal.

Write the new file beside the old one and rename it over it, as above. In a container, mount the
**directory**. A file that is missing or invalid changes nothing: the server warns, the audit log gets
a `keys` line with `refused`, and **the old keys stay in force**. Alert on that line.

In a [replicated cluster](quorum-replication.md) every server reads its own files, so bring them to
each one.

## What it does not do

- No OIDC discovery and no download of keys. The file is yours to refresh.
- No groups or roles of the token mapped to grants, and no principal made on the first login. Each
  login is an entry in the policy.
- No revocation of a single token before it expires. Use short lives, or remove the `jwt_subject`.
- No encrypted tokens (JWE), no opaque tokens, no shared secrets (HS256), no other algorithms.
- No browser login. The client gets its token from the provider by itself.
- The native clients (`shell --connect`, `probe`) log in with static tokens only.
- One issuer and one audience for each server.
