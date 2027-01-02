# Security

## Report a suspected vulnerability

Do not post exploit details, credentials or private data in a public issue.
Use the private [GitHub vulnerability reporting channel](https://github.com/allandefraga/brainwire/security/advisories/new)
to contact the maintainers. If it is unavailable, open an issue containing only
a request for a private security contact, without the vulnerability details.
Do not send a real database volume or live tokens.

A useful private report includes the affected version, deployment mode,
preconditions, expected impact and a minimal synthetic reproduction. There is
no guaranteed response or patch timeline.

## Deploy with an explicit trust boundary

- The [local demo](README.md#quickstart) deliberately disables authentication and
  publishes its port on host loopback. It is intended for local experiments.
- For shared access, configure [authentication and grants](docs/bolt-auth.md),
  use [protected containers](docs/protected-containers.md) and follow the
  [encrypted transport guide](docs/protected-transport.md). Enable native Bolt TLS with a matching private key and certificate chain.
  Clients must verify the server name. A renewed certificate is read without a restart.
- Give applications only their required graph and operation permissions. Keep
  administrator credentials separate from application and health credentials.
- Keep secret files private, redact logs before sharing and use synthetic data
  in issue reproductions. Never commit credentials or production datasets.
- Verify [backup and restoration](docs/checkpoints.md), resource limits and the
  [production readiness gates](docs/production-readiness-roadmap.md) for your
  workload. Experimental quorum does not establish production multi-host HA.

## What the build checks

- Every change is checked against the [RustSec advisories](https://rustsec.org): a dependency
  with a known vulnerability fails the build. Exceptions need a reason in `.cargo/audit.toml`.
- The actions of the build are pinned to exact commits, and dependencies to `Cargo.lock`.
- Release images are [signed and list their components](docs/container.md#check-the-image-before-you-run-it).

## Scope and known limits

Use the [release notes](CHANGELOG.md) to identify the build you run.
Older prereleases have no separate maintenance commitment.

- A service without a visibility policy can have graph-wide read access.
  Review [reader policies](docs/node-acl.md) before sharing credentials.
- Treat schema discovery as sensitive. Virtual mappings, attached graphs and
  some index diagnostics can expose metadata. Use separate graphs for strict isolation.
- Configure [online credential destinations](docs/warehouse-sources.md#credentials)
  before binding a secret. Restrict outbound
  connections to trusted endpoints at the network layer.

See [deployment limits](README.md#current-limits). The project does not
claim a completed independent security audit.
