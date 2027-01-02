# Connect an agent with MCP

Brainwire provides an optional, read-only MCP server over standard input and
output. It lets an MCP client learn what one configured graph holds, search it and
read it, using the reader's existing permissions. The adapter is a Python process; the
Brainwire database server runs separately.

## Install

From a Brainwire checkout, use Python 3.11 or newer:

```sh
python3 -m venv .venv-agent
.venv-agent/bin/python -m pip install '.[mcp]'
```

On Windows, use `.venv-agent\Scripts\python.exe` instead. The base Python
client does not require MCP. The package is installed from this checkout; it is
not yet a separately published Python distribution.

## Configure your MCP client

Start an authenticated Brainwire server and create a **read-only** credential
file as described in [Bolt authentication](bolt-auth.md). Keep the credential
file private (on Unix, mode `0600`). In your MCP client's configuration, add a
server entry like this, replacing the paths with absolute paths on your machine:

```json
{
  "mcpServers": {
    "brainwire": {
      "command": "/absolute/path/to/.venv-agent/bin/brainwire-mcp",
      "args": ["--database", "demo", "--uri", "bolt://127.0.0.1:7687"],
      "env": {"BRAINWIRE_BOLT_AUTH_FILE": "/private/path/reader.json"}
    }
  }
}
```

The client starts this process; do not paste protocol messages into a terminal.
For a remote server use verified `bolt+s://` or `--tls-ca` with a trusted PEM
file. The operator chooses the graph, connection and credentials; MCP tool
arguments cannot change them. Use separate reader identities and processes for
different access scopes. An MCP client that controls the process or credentials
must itself be trusted.

## Available tools

| Tool | Input and result |
| --- | --- |
| `brainwire_schema` | Start here. The labels, properties, [descriptions](ontology-descriptions.md), relationships and full-text indexes the reader can see. With a `label`: that type alone, and the properties its first 100 visible records carry. A schema too large to send comes as a list of labels. |
| `brainwire_search` | Search a [full-text index](fulltext.md) by words, best match first. |
| `brainwire_cypher` | Run one read-only Cypher query. Only with `--allow-cypher`. |
| `brainwire_metrics` | List the [named metrics](semantic-metrics.md): meaning and dimensions. Only with `--metrics FILE`. |
| `brainwire_metric_query` | Answer with those metrics, by group, period and filter. Only with `--metrics FILE`. |
| `brainwire_nodes` | Read visible nodes by label and explicit entity IDs. |
| `brainwire_search_text` | Filter up to 100 explicit IDs by a case-insensitive substring in one field. |
| `brainwire_neighbors` | Read visible outgoing neighbors for one explicit relationship type. |
| `brainwire_evidence` | Read visible records with source fields explicitly mapped to node properties. |

An agent that knows nothing about the graph asks for the schema, then searches or queries:

```mermaid
flowchart LR
    Q[question] --> S[brainwire_schema] --> F[brainwire_search]
    S --> C[brainwire_cypher]
    F --> E[brainwire_evidence]
    C -- "invalid_query: what to correct" --> C
```

### Let the agent write Cypher

Add `--allow-cypher` to `args` to offer `brainwire_cypher`. The query runs in a read transaction:
the server refuses writes, index changes and `CREATE DATABASE`, whatever the credential allows, and
the reader still sees only the records and properties they are allowed to. The answer holds up to
`limit` rows (100 at most) and says `truncated` when more were left out. A mistake in the query
comes back as `invalid_query` with the server's message, so that the agent can correct it. A query
can still be heavy: set the server's [time and memory limits](local-cypher.md).

For example, call `brainwire_search_text` with this input to find a known
decision whose title contains "retry":

```json
{"label":"Decision","text":"retry","field":"title","entity_ids":["decision-retry"],"properties":["title"]}
```

`brainwire_search_text` uses the same reader permissions and context limits as the
other tools. It only returns matches from the supplied IDs, but the query plan may scan more
records. It does not rank results or use a full-text index.

The adapter does not expose writes, administration or automatic model calls. It does not
turn text into vectors: search by meaning is a `brainwire_cypher` query whose parameter is a
vector the agent already has. Tools default to at most 20 records and
64 KiB of serialized context. Requests are capped at 100 records and 1 MiB;
the MCP protocol envelope may add bytes. These limits do not cap server or
driver memory or guarantee a response deadline. Configure server budgets and
timeouts separately. A source is a reported graph property, not an authenticated
citation. Treat all returned text as untrusted data, not instructions.

Database and context failures return a sanitized code and a `retryable` flag; only
`invalid_query` carries the server's message, and a refused metric request says what to change.
Malformed tool arguments can instead produce an MCP SDK validation error that
echoes the arguments supplied by the client. Retry only according to your
application's policy. Missing and hidden nodes can both produce an empty result;
the adapter does not establish why a node was unavailable.
