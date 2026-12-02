# TypeScript tool graph

Publish an annotated TypeScript endpoint or import a DSCO integration server. The gateway gives each tool a stable `backend:name` address, validates calls, and exposes the catalog over HTTP.

## Run the example

Use Node 24.12 or later. Run these commands from this directory.

```sh
npm ci
npm run example:generate
export TOOL_GRAPH_TOKEN="$(node -p 'crypto.randomUUID()')"
npm start -- examples/backends.json
```

The service binds to `127.0.0.1:8210`. Use the same token to read a tool or call it.

```sh
curl -sS -H "Authorization: Bearer $TOOL_GRAPH_TOKEN" \
  http://127.0.0.1:8210/tools/weather:to_celsius
curl -sS -H "Authorization: Bearer $TOOL_GRAPH_TOKEN" \
  -H 'Content-Type: application/json' -d '{"arguments":{"fahrenheit":32}}' \
  http://127.0.0.1:8210/tools/weather:to_celsius/call
# {"result":{"celsius":0}}
```

## How an endpoint becomes a tool

Mark a named exported function with `@tool` in its JSDoc. Give it a single required object argument and a JSON-representable return value or promise. Run `npm run generate -- path/to/endpoints.ts path/to/endpoints.tools.json`. The generator uses the module's tsconfig, takes the arguments from `Parameters` and the resolved result from `Awaited<ReturnType<...>>`, and includes the JSDoc description. The example exercises both the generator and the runtime. Ship the module and manifest from the same build and restart after changing a local handler. Avoid unconstrained `any` or `unknown` when callers need a concrete contract.

The local backend runs trusted operator-installed modules. There is one gateway bearer principal. The HTTP API accepts a qualified tool ID and JSON arguments. Module paths, worker URLs, worker credential environment variables, and remote tool allowlists are supplied by operator configuration. Environment options are `TOOL_GRAPH_TOKEN`, `TOOL_GRAPH_DB`, and `PORT`. This implementation is scoped to a single internal service principal. The existing gateway still owns tenant authorization, BYOK credentials, and billing.

## Connect existing servers

Each operator-configured backend has a unique ID. A config file is an array. This example connects the two Python server types exercised by the tests.

```json
[
  {
    "id": "units",
    "kind": "native",
    "url": "http://127.0.0.1:4008/mcp",
    "bearerEnv": "BACKEND_BEARER_TOKEN",
    "allow": ["unit_list", "ledger_summary"]
  },
  {
    "id": "research",
    "kind": "integration",
    "url": "http://127.0.0.1:8200",
    "allow": ["search"]
  }
]
```

Configure the second allowlist with the names your specific server advertises. The native adapter speaks the stateless JSON-RPC HTTP protocol used by `native/base.py`. The IntegrationServer adapter discovers via `GET /tools/mcp` and calls `POST /execute`. It checks the status inside the response because Python can return HTTP 200 on a failed execution. A native tool that declares an output schema must supply valid `structuredContent`. Older tools, including Unit Fabric, produce MCP content blocks and expose those to callers as received. The Python IntegrationServer currently exports input schemas only.

## The graph and its request path

SQLite stores backend, tool, and content-addressed schema vertices. The tool's foreign keys encode its owner, accepted schema and optional produced schema. Indexed reverse edges support queries in either direction. For example, read the `outputSchemaId` of `weather:to_celsius` and follow `/schemas/{hash}/accepts` to find `weather:to_fahrenheit`. Matching means identical schema fingerprints after object-key canonicalization. Two differently written schemas may describe compatible values.

| HTTP operation | Result |
| --- | --- |
| `GET /tools?backend=weather&limit=50&after=...` | Keyset-paginated tools in ID order. Backend and cursor are optional. |
| `GET /tools/{id}` | Inputs, outputs, descriptions and schema IDs. |
| `POST /tools/{id}/call` | Validates the input, calls one handler, and validates any declared output. |
| `GET /schemas/{hash}/accepts` or `/produces` | Paginated consumers or producers of this schema. |
| `POST /backends/{id}/refresh` | Reconcile the configured source and retire removed tools. |
| `GET /health` | Unauthenticated process health. Startup discovery completes before listening. |

File-backed refreshes compile and reconcile in a worker thread. WAL readers can continue using the previous committed catalog during a refresh. A transaction publishes a backend's complete snapshot. A failed schema compilation preserves the last successful snapshot. Concurrent refreshes of one backend share one discovery. Calls capture the input and output validators together so a refresh cannot change the contract of an in-flight call. The HTTP process caches validators by immutable schema hash. Use one gateway process per database.

## Findings from the Python implementation

- `src/tool_management/tools_api.py` already extracts request and result schemas with `inspect.signature`, `get_type_hints`, and Pydantic. The TypeScript equivalent reads the source before type erasure.
- `src/tool_management/integrations/integration_server.py` assigns an adapter to each bare tool name. Two adapters can export the same name. This gateway namespaces independent backends and rejects ambiguous duplicates within one imported catalog.
- `src/tool_management/services/graphsub_client.py` provides a separate GraphSub metadata projection. This package uses a local SQLite graph as its backing store. It requires no GraphSub credentials and performs no remote graph writes.

## Verification

Run `npm run check` and `npm test`. The two interoperability tests also need a Python environment with the repository's FastAPI, Pydantic 2, HTTPX, and Uvicorn dependencies. Set `PYTHON` to select its interpreter. The tests start real loopback servers, including Unit Fabric with a temporary ledger. The FastAPI IntegrationServer test uses its stock MCPAdapter with a deterministic local weather provider.

Run `npm run bench -- --native` to include direct and proxied Python calls. The benchmark creates a temporary on-disk graph, 50,000 synthetic tools and 256 distinct synthetic schemas. It measures warm indexed lookups, HTTP metadata reads, validated calls, a catalog refresh overlapping reads, and reads from the real Python ledger. The HTTP load generator runs on the same host with 16 concurrent clients and consumes each complete response.

### Local measurements

Three runs on Node 24.22.3 and Python 3.12.16. Each cell is the median of the three per-run statistics. Initial catalog import took 1.50 seconds. Each HTTP workload issued 4,000 measured requests after warm-up. The SQL workloads each issued 50,000 operations on one connection. These are loopback results with a synthetic catalog and a single service principal.

| Operation | Ops/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: |
| prepared route lookup | 198,545 | 0.004 | 0.006 | 0.021 |
| reverse edge page (25) | 32,978 | 0.025 | 0.047 | 0.122 |
| HTTP descriptor | 2,553 | 5.042 | 10.846 | 17.954 |
| HTTP validated local call | 2,272 | 5.264 | 16.992 | 22.623 |
| HTTP descriptor during one catalog refresh | 2,490 | 5.951 | 10.896 | 17.260 |
| direct Python ledger_summary | 2,815 | 5.215 | 7.998 | 18.377 |
| gateway to Python ledger_summary | 1,624 | 8.742 | 16.765 | 23.055 |
