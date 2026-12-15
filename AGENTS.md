# humagen

A Go SDK for building AI agents, giving them context and memory (RAG, with knowledge graphs as one backend), and evaluating them.

## Architecture

| Package | Role |
|---------|------|
| `agent/` | Streaming agent loop, tool dispatch, sub-agents, handoffs, durable runs, provider adapters |
| `agent/types/` | Sealed types: Message and its typed parts (text, media with a `Source`, tool calls and results, citations, refusals, metadata parts), part deltas, the wire codec, Tool/RichTool, Provider and `Request`, typed IDs and `Target`, Cache, StepRunner |
| `agent/tree/` | Conversation tree with branching, compaction, WAL, feedback leaf nodes |
| `agent/provider/` | Adapters implementing `types.Provider`: Anthropic (Messages), OpenAI (Chat Completions, Responses), Google (Gemini API, Vertex AI) and the local Ollama runtime; `provider.Build` factory, which also serves a vendor hosted behind an OpenAI-compatible endpoint (Fireworks) |
| `agent/provider/workload/` | Workload identity federation for the anthropic and openai adapters: the identity token source (GCP metadata server, token file) and the provider IDs; the SDKs exchange and refresh |
| `agent/provider/cache/` | Response-cache decorator: memoizes Stream by deterministic request hash |
| `agent/provider/retry/`, `agent/provider/fallback/` | Retry with backoff and Retry-After; ordered fallback across adapters |
| `agent/provider/router/` | Routing sessions over complete model configurations: sticky and affinity policies, route locks, classified failover |
| `agent/provider/catalog/` | Model catalog: embedded `data/default.json`, strict loading, layered sources, merge rules, preset resolution and validation |
| `agent/provider/preset/` | Builds a catalog preset into per-entry adapters behind one router, with groups per preset |
| `agent/provider/split/` | Traffic splits: weighted arms, guarded canaries, shadow arms with their own budget |
| `agent/provider/wrapper/` | Decorator conventions: `Base` (forwards every optional provider interface), `Describe`, `NoClose`, `Unwrap`, `As`, `Members`, `Innermost` |
| `agent/convert/` | Modality conversion: plans each part against the serving offering (native, convert, omit or reject by default), converters (extract, describe, transcribe), the `convert.Provider` and `convert.Batch` decorators |
| `agent/privacy/` | Swaps personal data for placeholders at the provider and tool boundary |
| `agent/guardrail/` | Built-in input and output guardrails: PII and regex detection, length, JSON schema, model classifier |
| `agent/projectcontext/` | A repository's own agent files (AGENTS.md, CLAUDE.md with `@` imports, GEMINI.md, Copilot and Cursor rules, skill folders, slash commands) read from an `fs.FS` into a bounded, hashed, untrusted manifest; settings, MCP lists, hooks and config files are refused, never opened (ADR 0049). Its trees come from `os.Root.FS()`, `github.TreeFS` (a commit's tree, each blob read only when Discover reads it) or `workspace.FS` (a snapshot a host placed) |
| `agent/workspace/` | Content-addressed scratch artifacts for a run, with tools to write, read and list them |
| `agent/definition/` | Agent definitions: Markdown with YAML frontmatter, strict decoding, JSON Schema, sources (directory, fs.FS, reader, HTTPS, layered, untrusted), registry with `name@range` resolution, digests, pinning and reload, approval rule syntax |
| `agent/definition/bind/` | Binds a resolved definition to agent options: model, harness, MCP and registry tools, skills, memory, sub-agents, approval gate, compaction, guardrails, limits |
| `agent/definition/pgsource/` | Postgres definition source with LISTEN/NOTIFY reload |
| `agent/memory/` | Durable, host-scoped memory across conversations; writes need approval |
| `agent/memory/pgstore/` | Postgres memory store: hybrid pgvector and BM25 recall, retention, and opt-in conversation recall |
| `agent/memory/memorytest/` | Conformance suite every memory store runs |
| `agent/mcp/` | MCP client pool: imports remote tools behind capability gates |
| `agent/otel/` | OpenTelemetry spans and metrics for providers, tools and runs |
| `agent/agui/` | Maps the Delta stream to AG-UI protocol events and writes them as SSE |
| `agent/cache/memcache/` | In-memory LRU `types.Cache[V]` with TTL |
| `agent/notify/` | In-memory `types.Notifier`, subscriber fan-out, `Listen` triggers, and `Cache`, a local level kept coherent through a notifier |
| `agent/batch/` | Batch jobs over `types.BatchProvider`: durable runner and job stores, local fallback, coalescer for evals |
| `agent/durable/local/` | Local durable engine: resumable runs, saved approvals and reconciliation on one machine |
| `agent/durable/workflow/` | Agent runs on the durable engine: each model call and tool execution a memoized step, on any ledger and queue, such as Postgres tables |
| `durable/` | The durable engine: `Activity`, `Step`, `Event`, `Emit`, `Client`, `Start`/`Exec`; code survives crashes by replaying from the ledger |
| `durable/run/`, `durable/ledger/`, `durable/queue/` | Leaf types and sentinel errors; the ledger (durable truth) and queue (fenced, time-bounded claims) interfaces, each with a `Memory` implementation and a conformance suite (`ledgertest`, `queuetest`) |
| `durable/replay/`, `durable/worker/` | Memoized re-execution of a run (`Frame`); the worker that claims, replays to the frontier and persists one outcome per claim, plus the janitor |
| `durable/adapters/postgres/` | `pgledger` and `pgqueue` on tables the host owns (validate, never migrate), `pgkit` (`Apply` under an advisory lock, `Listener` for LISTEN/NOTIFY) |
| `sandbox/workspace/`, `sandbox/ngac/`, `sandbox/sandbox/` | The shared workspace (`Local` on `os.Root`); the NGAC policy machine; the enforcement point that decides every workspace operation and spawn under the tool's name |
| `sandbox/tool/`, `sandbox/task/`, `sandbox/node/`, `sandbox/node/inproc/` | The tool unit, its `Runtime` and `Registry`; the task; execution nodes and the in-process node factory |
| `sandbox/controlplane/` | Composition root: deployments as bounded in-process pools (`Deploy`, `Scale`, `Submit`, `Result`) |
| `sandbox/runner/` | Run executor seam: run one command, stream logs, report the exit code; `Local` (host, for tests) and `Shell` (an executor as a tool) |
| `sandbox/isolate/` | Isolated instances: `Driver`, `Instance`, `Spec` (zero value is the strictest), warm `Pool` leasing one instance per run, `Executor`; `docker` (gVisor by default, embedded seccomp, remote daemons), `kubernetes` (a pod per instance through the Kubernetes API, gVisor RuntimeClass by default, capacity bounded by a namespace ResourceQuota, owner Leases and a sweep for orphans), `local` (no isolation, tests), `isolatetest` (the conformance suite), `egress` (the gate: per-lease default-deny allowlist, credential injection) |
| `sandbox/metrics/`, `sandbox/wirecodes/` | The `Recorder` every sandbox component emits through; the sandbox sentinels' wire codes, registered on import |
| `orchestration/event/`, `orchestration/event/legacy/` | The envelope, the sealed `Body` union and the catalog (decoder, renderer, `Sensitive`, `OptIn` per type), typed ingress references; readers for data written before the union |
| `orchestration/journal/` | A run's events as humagen messages and deltas: the `run.message` codec, the `Assembler` that folds a turn into messages, `Record` (legacy records to internal messages), and `Messages`, which replays a journal of either model, legacy types through the legacy reader |
| `orchestration/address/`, `orchestration/attachment/` (`intake`, `resolve`), `orchestration/blob/` | Place URIs; typed file references, their intake into the content-addressed blob store, and resolution into model input |
| `orchestration/bus/` | The channel bus: publish once on a channel, subscribe by channel and type prefix; Memory and Postgres, outbox, consumer groups with lag and dead events (`Groups`), the retrying handler (`Handle`, `Redeliver`), `bustest` |
| `orchestration/connector/` | What a connector is: the `Trigger`, `Sink`, `Subscriber` and `Actor` faces, roles found by type assertion |
| `orchestration/definition/` | humagen definitions plus a `Policy` sidecar, per tenant in an insert-only `Source`, pinned by each run; `definitiontest` |
| `orchestration/session/`, `orchestration/thread/` | An agent's continuing conversation keyed by (tenant, parent, agent, label), with admission, grants and budgets; the append-only journal of what was said |
| `orchestration/turn/` | The one seam between a run and whatever executes a turn: `turn.Runtime`; `native` (on humagen's agent loop), `sandbox` (any Runtime inside `sandbox/`), `failure` (which failed turns a retry would repeat), `runtimetest` |
| `orchestration/runtime/` | The durable turn on `durable/`: accept, pin, stop, compact, usage, parking, child sessions |
| `orchestration/message/` | One streamed assistant message for a tree of runs: a `Projector` turns the tree's envelopes into Anthropic-shaped stream events with nested lanes per called agent, and a `Folder` reads the stream back into a `Message`; both pure |
| `orchestration/isolation/` | The seam to an isolated instance for a run's tools; `isolate` leases them from `sandbox/isolate` |
| `orchestration/connectors/` | The mesh: shared file intake and references for every connector; `internal/` holds what they share (inbound authentication, the sink that edits one message per run, rendering, JSON over HTTP) |
| `orchestration/connectors/slack/` | The Slack peer: trigger (Events API, slash commands, stops), sink and actor (messages, reactions, agent sessions) |
| `orchestration/connectors/mention/` | Finds the agents a person tagged and the people, places and links a message refers to |
| `orchestration/connectors/github/` | The GitHub peer: trigger (webhooks), sink (one comment per run, reviews with inline findings, check runs, commit check reads) and actor; the model never approves (`ErrNoApproval`), and only a host hook (`Config.MayApprove`) may |
| `orchestration/connectors/cron/` | The schedule peer: a trigger only |
| `orchestration/membership/`, `orchestration/egress/` | Which agents are members of which channels and what wakes them; delivery of a run's events to sinks by channel and type prefix |
| `orchestration/credential/` | The credential seam: `Source.Token(ctx, connector, Subject{App or User})`, and `Client`, an `*http.Client` that asks the source on every request |
| `orchestration/signature/`, `orchestration/deliverystate/` | Inbound webhook authentication (a security boundary); a sink's message handle and rendering kept across replicas |
| `orchestration/wirecodes/` | The orchestration sentinels' wire codes, registered on import |
| `agent/agenttest/` | Test models (ScriptedProvider, FunctionModel, the tool-call emulator) and MockTool |
| `rag/knowledge/` | Knowledge graph public API (`knowledge.New`, query helpers) |
| `rag/knowledge/types/` | Core knowledge types: Entity, Relation, Fact, Episode, Graph/Store interfaces |
| `rag/knowledge/pgstore/` | PostgreSQL + pgvector Store implementation (HNSW, tsvector, pg_trgm) |
| `rag/knowledge/tool/` | Agent tool bindings for KG operations (kg_search, kg_ingest) |
| `rag/knowledge/graph/` | Graph formatting utilities (DOT, text) for visualization |
| `rag/knowledge/internal/` | Engine orchestration, extraction pipeline, fuzzy matching |
| `postgres/` | Shared PostgreSQL connection pool, schema migrations, `Notifier` (LISTEN/NOTIFY) and `CacheStore` (UNLOGGED cache table) |
| `rag/` | RAG pipeline configuration and constructor |
| `rag/fusion/` | Rank fusion strategies: RRF, Weighted |
| `rag/otel/` | OpenTelemetry adapter for the rag Observer |
| `rag/types/` | Core RAG types: Document, Section, Variant, Pipeline/Store interfaces |
| `rag/pgstore/` | PostgreSQL 18 RAG Store implementation (pgvector HNSW vector search, pg_search BM25 keyword search) |
| `rag/memstore/` | In-memory RAG Store (for testing, no external deps) |
| `rag/chunker/` | Recursive and semantic text chunking |
| `rag/bm25retriever/` | In-memory BM25 lexical search |
| `rag/vectorretriever/` | Vector similarity search |
| `rag/graphretriever/` | Knowledge graph-based retrieval |
| `rag/parentretriever/` | Parent context expansion retriever |
| `rag/reranker/` | MMR diversity + cross-encoder reranking |
| `rag/hyde/` | HyDE (Hypothetical Document Embeddings) query expansion |
| `rag/contextassembler/` | Citation assembly + LLM-based context compression |
| `rag/eval/` | Evaluation metrics (precision, recall, NDCG, MRR, HitRate, faithfulness, relevancy, correctness, LLM-as-judge) |
| `rag/tool/` | Agent tool bindings for RAG pipeline operations |
| `rag/embedderregistry/` | Dispatch embedding by content type |
| `rag/embeddingcache/` | Caching layer for embeddings |
| `rag/extractor/` | Content extraction from raw documents |
| `rag/source/` | Source URI resolution |
| `rag/source/searxng/` | SearXNG metasearch HTTP client |
| `rag/tokenizer/` | Token counting utilities |
| `tools/` | `Harness`: curated toolset over the packs below plus scratch tools, with groups, sandbox choice, approvals and spill |
| `tools/research/` | Research tools: web search, file search/read, knowledge graph CRUD |
| `tools/fs/` | Workspace file tools: read (paging), list, glob, grep, write, edit; root-confined, read-only by default |
| `tools/exec/` | Sandboxed bash and execute_code tools: Sandbox interface, subprocess and Docker backends, command/env/network policy, always approval-marked |
| `tools/fetch/` | URL fetch tool and SafeHTTPClient, which blocks private and metadata IPs |
| `netguard/` | The SSRF guard: address policies (`PublicOnly`, `NoMetadata`, `Except`, `Tag`) checked after DNS in a dialer, transport and HTTP client |
| `eval/` | Evaluation suites: gates, comparisons and experiments, results store |

## Command line

The SDK ships no executables. The CLI is [urmzd/humagen-cli](https://github.com/urmzd/humagen-cli) (command `humagen`). The server is [urmzd/humagen](https://github.com/urmzd/humagen) (command `humagenctl`). Layering is CLI, then server, then SDK.

Eval credentials are chosen by the host the request goes to, never by the first variable that happens to be set.

Default model selection: the first entry of the catalog's `default_preset` with credentials: `ANTHROPIC_API_KEY` → `OPENAI_API_KEY` → Google (Vertex AI env or `GOOGLE_API_KEY`) → a local Ollama server. `--provider` names an adapter; `ollama` is a local runtime, not a vendor (see docs/architecture/concepts.md).

## Commands

```bash
go test ./...       # run all tests
go vet ./...        # static analysis
go build ./...      # compile all packages
gofmt -w .          # format
fsrc run README.md  # re-embed examples/quickstart into the README (CI fails on drift)
fsrc run docs/guides/agent-definitions.md  # re-embed examples/agents (a test fails on drift)
fsrc run docs/guides/parts.md              # re-embed examples/parts
fsrc run sandbox/README.md                 # re-embed examples/sandbox
```

## Commit Convention

Angular conventional commits enforced by gitit:

- `feat:` new feature
- `fix:` bug fix
- `docs:` documentation
- `refactor:` code restructuring
- `test:` test changes
- `chore:` maintenance
- `ci:` CI/CD changes
- `perf:` performance

## Durable engine rules

- Keep the package DAG one way: `run` imports only the standard library; `ledger` and `queue` import `run`; the root `durable` never imports `worker` or an adapter; nothing below the root imports it. Only `durable/adapters/postgres` imports pgx.
- Adapters validate, never migrate: no adapter runs DDL on its own. `RecommendedDDL` returns a string; `pgkit.Apply` runs only what its caller passes.
- Never widen `Ledger` or `Queue` for one backend: optional powers are capability interfaces found by type assertion (`queue.DeltaLog`, `ledger.RunGetter`, `ledger.PrefixReader`).
- Every ledger and queue backend passes `ledgertest.Run` or `queuetest.Run` from its own tests.
- `Attempt` (the fencing token, up on every claim) and `Failures` (the retry budget, up only on a failed `Release` or an expiry reclaim) stay separate; settle and re-enqueue never touch `Failures`.
- Record keys are `name#occurrence`, scoped under the parent's key: a breaking input or output change is a new activity name.
- The workflow errors use `durable.workflow.*` codes. The engine uses `durable_*` tables.

## Sandbox rules

- Nothing in `sandbox/` is a service: no listener, and no files, environment variables or URLs read to decide what to build. Backends are chosen in code.
- `sandbox/sandbox`, `ngac`, `workspace` and `isolate` (with `isolate/egress`) are a security boundary. A driver never starts an instance weaker than its spec (`ErrUnsupported` instead). Any change near them needs tests that confinement still holds (traversal, symlink escapes, sibling prefixes, list leak, spawn gating, prohibition override, multi-policy-class conjunction). Default is always deny.
- Keep the DAG one way: only `controlplane` imports `controlplane`; `task`, `workspace`, `metrics`, `ngac` and `isolate/egress` import only the standard library, and no sandbox package imports humagen outside `sandbox/` (`wirecodes` is the one bridge).
- New backends implement the existing interfaces (`workspace.Workspace`, `node.Factory`, `runner.Executor`, `isolate.Driver`, `metrics.Recorder`); every `isolate.Driver` passes `isolatetest.Run`, with `Isolated: true` when it isolates.
- No durable queue here: tasks run in process. Retried runs belong to `durable/`.
- Sandbox runtime names use the sandbox prefix (`sandbox.*` container labels, `/run/sandbox`, the `sandbox` proxy user): running instances and images depend on them.

## Orchestration rules

- **Every event type has a renderer.** A type is registered once in the `orchestration/event` catalog with its decoder, a byte-stable renderer and its `Sensitive` and `OptIn` flags; the catalog test fails without a renderer. `type` is the only discriminator and carries the version: a breaking change to a body is a new `.vN` type, never an edit. A known type whose data does not decode is an error; only an unknown type becomes `event.Unknown`.
- **Subscriptions are default deny.** An empty tenant, channel list or type list matches nothing; there is no "everything" subscription. A control channel matches only a subscription that names it exactly. Opt-in families (`run.usage`, `run.context`) arrive only when named.
- **One Runtime seam.** A turn runs through `turn.Runtime` and nothing else. Only `orchestration/turn/native` and `orchestration/definition` reach humagen's agent loop and providers; the rest of orchestration imports humagen's types alone (`orchestration/turn/imports_test.go`). Sandboxing is a decorator around any Runtime, never a second path.
- **Pins fail closed.** A run pins its definition at accept (name, version, humagen digest, sub-agent versions, policy hash) and its thread history up to a sequence, and every attempt verifies both. A moved digest, a missing row or an empty digest fails the run terminally. Never re-resolve "latest" inside a workflow body.
- **Volatile content goes last.** Tools and system prompt, then history, then the request, then its files, so a long thread's prompt cache stays warm.
- **A run's events have one writer.** Only the attempt executing a run publishes its `run.*` events. Anything addressed to a run goes to its control channel.
- **A stop is recorded before it is announced, and a stopped run is a result.** `Runtime.Stop` writes the request on the run in the ledger, then publishes it; the body decides from the record alone. Nothing about a particular stop reaches the thread journal.
- **Usage is counted once, from what an attempt relayed**, keyed by its accounting id, inside the memoized activity; cost comes only from humagen's price catalog, as integer micro-units.
- **A parked run decides from its records.** A question's resolution is a write-once event record; the body never reads the clock or a request to decide. An attempt runs at most one turn. A run never waits for another run in its turn: delegation parks the parent on the child's ending.
- **An approval is a second pair of eyes.** `Runtime.Answer` refuses an approval from the requester unless the pinned Policy sets `self_approval`, and admits only the Policy's approvers when it names them.
- **Tenant is never read from a request body.** Orchestration has no transport; the host sets the tenant and actor from the caller's credential. A host that lets callers publish refuses the `control` scheme and the `run.*` types.
- **Sensitive bodies stay in.** A body marked `Sensitive` is rendered to the model but left out of egress and logs unless the subscriber opts in. `Envelope.Private` is never serialized.
- **Who a turn acts for comes from the run's record**, never from the task input, trigger context or anything a model produced.
- **`orchestration/signature` is a security boundary.** It is the only thing between the public internet and starting a run. Any change needs tests for constant-time comparison, verify-before-parse, the replay window, malformed input and duplicated headers. Default is always deny.
- **Sinks are idempotent and an ingress adapter chooses no agent.** Render one message per run and edit it, never one per delta; an ingress adapter publishes a typed event on the surface's channel with the agents and references the text names.
- **The model never approves a pull request; a host hook may.** The model's review tool submits `COMMENT` or `REQUEST_CHANGES` only, and an `APPROVE` through it is refused whatever the host allows. The one approval path is the review sink, and only when `Config.MayApprove` says yes on an open, ready pull request whose head is still the reviewed commit, under a single-use grant; nil refuses with `ErrNoApproval`. Do not add another.
- **A credential is never a fallback.** A `credential.Source` answers for the subject asked for or returns `ErrNoCredential`; a person's call never acts with the app's token, and a token never reaches a log (`Token.String` redacts).
- Orchestration stores and events use the orchestration prefix (`orchestration_*` tables, `orchestration://`, `orchestration.*` kinds and record keys).

## Code Style

- Functional options pattern for configuration
- Interface-first design with pluggable implementations
- Sealed interfaces via unexported marker methods
- Table-driven tests with comprehensive mocks
- `slog.Logger` for structured logging
- No abbreviations except established ones (KG, RAG, BM25, RRF, MMR)
- The retired names `saige` and `fiber` do not come back. A stored or in-flight name that still holds one is renamed with a reader for the old name, or kept on the allowlist in `internal/namecheck` with its reason; that test fails on any other.
