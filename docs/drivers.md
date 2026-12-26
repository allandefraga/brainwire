# Official Neo4j drivers

Brainwire speaks Bolt, so the official Neo4j drivers connect to it. This page lists what was
run against which driver, where Brainwire answers differently from Neo4j, and how to connect.
Sign-in uses the principal and token that [`brainwire auth init`](bolt-auth.md) creates, or a
[signed token](token-login.md) of your identity provider.

## What was tested

[`scripts/driver_compat.sh`](../scripts/driver_compat.sh) starts a server with authentication on
and runs one small program per language from [`tests/drivers/`](../tests/drivers). It runs in CI
on every change. Each program checks: connect and login, a wrong password, a signed token (`bearer`), auto-commit,
managed read and write transactions (with a retry), explicit commit and rollback, two open
results in one transaction, parameter and result types, node, relationship and path, summary
counters, the code of a syntax error, bookmarks, a `neo4j://` URL, and (when the script gives a
second, TLS server) `bolt+ssc://`.

| Driver | Versions | Tested | Notes |
| --- | --- | --- | --- |
| JavaScript `neo4j-driver` | 5.28.3, 6.3.2 | Yes | |
| Java `neo4j-java-driver` | 5.28.16, 6.5.0 | Yes | |
| Go `neo4j-go-driver` | v5.28.7, v6.4.0 | Yes | v5 cannot send a fixed-offset `DateTime` (it sends a zone named `""`, which Neo4j refuses too), so that one type is checked on v6 only. |
| Python `neo4j` | | Not in this suite | The [Python client](python-client.md) and other CI scripts use it, but the checks above were not run for it. |
| .NET, Rust, other drivers | | No | Not run. |

Not tested: asynchronous and reactive APIs, Bolt versions above 5.4, `bolt+s://` with a
certificate from a public authority (only `bolt+ssc://`, a self-signed one), and a cluster.

## What differs from Neo4j

These differences were seen when the same checks ran against Neo4j 5.26 Community and Brainwire.
"By design" means the guides describe it as a choice; the rest are gaps or different names.

| Area | Neo4j | Brainwire | Why |
| --- | --- | --- | --- |
| Bolt version | 5.8 | 5.4 | By design |
| Database name | `neo4j` is the default | The graph name, `default` unless you chose another. Asking for a graph that does not exist, or one the login has no grant for, fails with `Neo.ClientError.Security.Forbidden`, not `DatabaseNotFound`. | By design |
| Points | `Point` 2D and 3D parameters and results work | Refused with `Neo.ClientError.Statement.TypeError`. | Not supported |
| `neo4j://` routing | The table lists the cluster members | The table lists the one server, at the address the driver used. Reads and writes both go there. | By design |
| Schema | Labels appear when written | Declare a label with `CALL db.createLabel('X')` and a relationship type with `CALL db.createRelationshipType('R','A','B')` before you write them. Every node needs `entity_id`. | By design |
| Memory limits | `MemoryPoolOutOfMemoryError`, retryable | [Two codes](memory-defaults.md): `Neo.TransientError.General.MemoryPressure`, retryable, when the server is busy, and `Neo.ClientError.Statement.MemoryLimitExceeded`, not retryable, when one statement needs more than its limit. | Different code |
| Time limits | `TransactionTimedOutClientConfiguration` | `Neo.ClientError.Statement.ExecutionTimedOut`, not retryable. | Different code |
| Notifications | A cartesian product returns a notification | The list is empty. | Not supported |

## Connect

The token file `admin.json` has the fields `principal` and `credentials`. Use them as the user
and password. Replace `localhost:7687` with your address.

JavaScript:

```js
import neo4j from 'neo4j-driver';
const driver = neo4j.driver('bolt://localhost:7687', neo4j.auth.basic(principal, token));
const { records } = await driver.executeQuery('RETURN 1 AS v');
await driver.close();
```

Java:

```java
try (Driver driver = GraphDatabase.driver("bolt://localhost:7687", AuthTokens.basic(principal, token));
     Session session = driver.session()) {
  long v = session.run("RETURN 1 AS v").single().get("v").asLong();
}
```

Go (`github.com/neo4j/neo4j-go-driver/v6/neo4j`):

```go
driver, _ := neo4j.NewDriverWithContext("bolt://localhost:7687", neo4j.BasicAuth(principal, token, ""))
defer driver.Close(ctx)
res, err := neo4j.ExecuteQuery(ctx, driver, "RETURN 1 AS v", nil, neo4j.EagerResultTransformer)
```

With a [signed token](token-login.md) use `neo4j.auth.bearer(token)`, `AuthTokens.bearer(token)` or
`neo4j.BearerAuth(token)` instead of the basic one.

For TLS use `bolt+s://` with a certificate the client trusts, or `bolt+ssc://` to skip the check
on a self-signed one ([TLS guide](protected-transport.md)). `neo4j://` works too.

## Run it yourself

```sh
cargo build --bins
scripts/driver_compat.sh target/debug/brainwire
```

It needs `node`, a JDK with Maven, Go and `openssl`, and network access to the package
registries. It took about two minutes on a laptop with warm package caches.
