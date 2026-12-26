# Request decoding, idle connections and Python pools

Python commands below use the environment from [Python setup](python-package.md).

Brainwire independently limits encoded Bolt request payloads and PackStream
owned decoded storage. `server.max_message` bounds payload bytes; chunk framing
and NOOPs do not consume that payload budget. `server.max_decoded_message`
bounds owned strings/bytes and container backing storage during decoding before
request dispatch. A compact NULL list can cost substantially more decoded
storage than its wire representation. A message over the decoded limit fails like
a query, with `Neo.ClientError.Statement.MemoryLimitExceeded` and a text that names
the limit and the size: the open transaction rolls back and the session goes on
after RESET. Invalid or trailing bytes, and a message over `server.max_message`,
are fatal `Neo.ClientError.Request.Invalid` failures and close the session,
including pending transaction cleanup. A value nested deeper than 400 levels is a
failure of its query only.

Both defaults are 256 MiB per request. They say how large one request may be, not how
much memory the server uses: every byte of a request past its first 16 KiB, as it arrives
and decoded, comes from the shared `memory.ingress` pool, which all connections divide.

### One very large text

A property can hold a text of 100 MB or more. Three settings bound it:

| Setting | Why |
| --- | --- |
| `server.max_message`, `server.max_decoded_message` | The request that carries it (256 MiB each) |
| `server.max_query_text` | The statement whose text is longer (16 MiB), or whose tree does not fit `memory.query` |
| `memory.ingress` | Holds the request twice, as it arrived and decoded |
| `memory.query` | One statement that writes or returns it needs several times its size |

For texts of 100 MB, 1 GiB of `memory.query` and 512 MiB of `memory.ingress` are enough.

Before a client logs on, each of its messages is limited to 64 KiB. When all
`server.max_connections` places (256 by default, up to 10,000) are taken, the oldest connection that has not logged on is closed to make
room for a new one; a session that logged on is never closed for that. When all
of them are logged on, a new client gets the retryable failure
`Neo.TransientError.Request.NoThreadsAvailable` after the handshake, then the
connection closes. At most 16 clients at a time are told so, for up to 5 seconds
each; the others are closed at once. Many new
connections at once can still fill the server: keep the port on a trusted network.

### Health probes of a full server

A server with every place taken works, so its health probe must say so: an orchestrator that
hears "unhealthy" restarts it, and every client with it. Eight places on top of
`server.max_connections` are kept for the probe.

- Only a connection from the same computer or container (a loopback address) gets one, and only
  when the ordinary places are taken. That is where `brainwire probe` runs in the image, in
  Compose, in Swarm and in Kubernetes.
- It may do what a probe does and nothing else: say in HELLO that it is a probe, log on, and run
  `RETURN 1 AS ready`. Anything else gets the same `NoThreadsAvailable` answer as before.
- It lasts 10 seconds at most, and when all eight are in use the oldest one ends.
- They are not in `brainwire_connections_open`, which stays at or below the limit.

A probe that comes over the network, such as a `tcpSocket` probe of the kubelet, is not from
loopback and gets no such place. `tcpSocket` still passes on a full server, because the system
accepts the connection, but it proves less. Do not use a Bolt check from another host as a
liveness check. Behind a proxy on the same computer every client looks local: there a flood of
new connections can delay the probe, though it can do nothing else with these places.
If it [names the client](#the-real-client-behind-a-proxy) that is rarer, not impossible. Let the
orchestrator act on several failures in a row, as the manifests here do.

### Connections of one address

`server.max_connections_per_peer` limits how many connections one client address may have open,
so that one client with a wrong pool size cannot take every place. It is off (`0`) by default,
because many clients can share an address behind a proxy or NAT. One more connection gets the
retryable `Neo.TransientError.Request.NoThreadsAvailable`.

- Connections from the server's own computer or container are not counted.
- IPv6 addresses count by `/64`, which is what one host usually has.
- Behind a proxy every client has the address of the proxy. Set the limit only together with the
  next section.

```sh
export BRAINWIRE_SERVER_MAX_MESSAGE=8MiB
export BRAINWIRE_SERVER_MAX_DECODED_MESSAGE=64MiB
export BRAINWIRE_SERVER_IO_TIMEOUT_MS=300000
```

## Complete IO budgets

Authenticated connections have an absolute complete-request read budget and a
separate complete-response write budget. The default is 300,000 milliseconds
(300 seconds), configurable from 1 to 3,600,000 milliseconds. NOOPs and partial
bytes cannot renew the read budget. Successfully processed complete requests
and response delivery begin the next request budget. An idle explicit
transaction loses its connection and its pending changes roll back.

Handshake/authentication use their separate ten-second IO budgets. Synchronous
parsing and engine work can postpone enforcement; the IO timer is not a query
execution deadline, cancellation protocol or total connection lifetime limit.
Responses are encoded one frame at a time, but session results can still be
materialized in memory before network writes. The timeout does not prove an
aggregate result-memory or peak RSS bound.

## Python connection pools

A pooled socket can expire while the application is idle. Configure the official
Python Bolt driver to check connections idle for at least 30 seconds before
reuse. This is below the optional TLS proxy's 60-second inactivity timeout and
the native server's 300-second IO default. For a shorter configured timeout,
choose a liveness threshold below the earliest idle boundary in that path:

```python
from brainwire import connect

with connect(
    'bolt://127.0.0.1:7687', "default",
    auth=('reader', token),
    liveness_check_timeout=30,
    connection_timeout=5,
    max_transaction_retry_time=0,
) as graph:
    driver = graph.driver
    with driver.session(database='default') as session:
        print(session.run('RETURN 1 AS ok').single()['ok'])
```

For a protected TLS edge use `bolt+s` with strict CA/hostname validation as
shown in [protected transport](protected-transport.md). Liveness checks concern
connection reuse; they do not make writes idempotent or guarantee transparent
retry of every failure. Without that setting, the fixture records whether the
first reuse succeeds or fails, then explicitly opens a new connection after an
accepted connection error. It does not claim automatic recovery by default.

## Connections behind a proxy

A load balancer, firewall or NAT closes a connection that is silent for some time,
often one minute.

- **While a request runs or waits**, the server sends an empty chunk (`NOOP` in the
  Bolt protocol) every 10 seconds. Drivers skip it. It is sent only between messages,
  and every protocol version that the server offers allows it. A `NOOP` does not say
  how far the query is, and `server.query_timeout_ms` applies as before.
- **While a connection is idle**, the server sends no Bolt bytes. TCP keep-alive packets go out
  after a silent minute and every 10 seconds until the other side answers; after about two
  minutes without an answer the connection ends and its transaction rolls back. They keep a NAT
  or firewall from forgetting the connection, but most proxies do not count them. Set
  `liveness_check_timeout` of the driver below the limit of the proxy, so that the
  driver checks a connection before it uses it again. An open transaction in which the
  client is silent is also idle.

## The real client behind a proxy

Behind a load balancer the server sees the address of the load balancer, in the
[audit log](audit-log.md) and for the limit of an address. The PROXY protocol, version 2, lets
the proxy say who the client is. It is off by default. Turn it on for the addresses of your
proxies only:

```toml
[server]
proxy_protocol_from = ["10.0.4.0/24"]
max_connections_per_peer = 50   # optional
```

As a variable: `BRAINWIRE_SERVER_PROXY_PROTOCOL_FROM=10.0.4.0/24,10.0.5.0/24`.

Then turn it on in the proxy: `send-proxy-v2` on the `server` line of HAProxy, or the target
group attribute `proxy_protocol_v2.enabled` of an AWS Network Load Balancer. The header goes
before TLS, whether the proxy ends TLS or passes it on.

With a Network Load Balancer, also turn client IP preservation off
(`preserve_client_ip.enabled = false`). While it is on, connections arrive with the address of the
client and not of the load balancer. They then do not match `proxy_protocol_from`, and the server
closes them because of the header. For TCP and TLS target groups AWS has it on for targets
registered by instance and off for those registered by IP address. See
[target group attributes](https://docs.aws.amazon.com/elasticloadbalancing/latest/network/edit-target-group-attributes.html#client-ip-preservation).

- From these addresses the header is **required**. A connection without one, with version 1, or
  with one the server does not understand is closed and counted as `proxy_header`. Change the
  server and the proxy together.
- From any other address a header is an error, as before.
- Whoever connects from a listed address can claim to be any client. List only proxies that
  always send the header, and let nothing else run at those addresses. Never list the network of
  your clients.
- The name of the client is used for the audit log, the limit of an address and the log of the
  server. It gives no permission: logins work as before.
- If you list `127.0.0.1`, the health probe also needs the header:
  `brainwire probe --proxy-protocol`.

## Reproduce the owned qualification

Build a binary containing these connection settings before running. The short
fixture uses a fresh authenticated server with a 64 KiB decoded quota, 8 MiB
encoded quota and 200 ms IO budget. An 8,313-byte RUN containing 8,192 NULLs is
rejected before its CREATE; valid connections remain usable. NOOP and partial
byte drips expire; an idle explicit transaction's node/index changes disappear;
complete requests renew the budget; pool reuse with liveness succeeds. That
short fixture uses `liveness_check_timeout=1` and a 1.2-second pool pause, so the
liveness check runs after its accelerated 200 ms server expiry. The one-second
fixture value is separate from the ordinary 30-second configuration above.

```sh
python3 crates/server/tests/connection_limits.py --self-check
.venv-brainwire/bin/python crates/server/tests/connection_limits.py --binary target/release/brainwire
```

The optional default test starts another fresh server **without** overriding
`BRAINWIRE_SERVER_IO_TIMEOUT_MS`. It waits about 301 seconds, observes the raw
authenticated socket closing around the default 300-second boundary, and checks
pool reuse with and without liveness. It does not accelerate or mock the timer.

```sh
.venv-brainwire/bin/python crates/server/tests/connection_limits.py --binary target/release/brainwire --default-idle
```

The final candidate's [driver 5 receipt](../benchmarks/archive/2026-10-13-beta/connection-limits-driver5.json)
and [driver 6 receipt](../benchmarks/archive/2026-10-13-beta/connection-limits-driver6.json)
record unoverridden native expiry at 300.003 and 300.002 seconds respectively.
Both first reuses passed with fixture liveness enabled; both default pools failed
their first reuse and succeeded after an explicit new connection. Those receipts
qualify the real default timer, not the accelerated short cases. Binary SHA-256
was `1042c946cb85d6c6d5b234db85163f3478ab505f20b4fb896e3b8e515d963150`.

Receipts include binary SHA-256, driver/OS, observed expiry times, pool behavior,
final offline graph/index audit and cleanup result. The harness uses random
mode-0600 credentials in a private temporary directory, signals only its own
server and removes all owned sockets/store/logs after completion or failure.
No existing graph or deployment is accessed. See also
[termination recovery](termination-recovery.md).
