# Viking — Technical Design

> Status: **draft v0.1**, 2026-11-27.
> Source: `OB-V/Library/EndleX/Kraken/Viking/Viking - Open Source Architecture.md` (2026-11-19). That document is the *what and why*; this one is the *how*. Every decision recorded in its §10 decision log is taken as fixed here. Where this document has to choose something the architecture left open, the choice is marked **[proposal]** and collected in §15.

---

## 1. Scope

Viking is an event-driven platform for **closed problems**: an event from a production system becomes a **Ticket**, and the Ticket is worked by a durable **Workflow** of **AgentNodes** and **ActionNodes** — with nobody sitting at a console.

**In scope for v0**

- Event ingress, fingerprinting, storm control
- Ticket lifecycle and dispatch
- Authored-object registry (Skill / ActionNode / AgentNode / Workflow), git-backed, immutable versions
- Compilation of Viking workflows to Argo Workflows; runtime composition by an AgentNode
- Agent runner on Pi, with mid-node resumption
- The Action contract and ledger
- Model access with per-ticket cost accounting
- `viking` CLI (for Octopus agents and for code running inside nodes)
- A minimal Web UI over Postgres

**Explicitly out of scope for v0** (per the decision log): multi-tenancy across trust boundaries, Kata/gVisor, function-level replay engines, "storm mode" fingerprint merging, Kafka/NATS ingress.

**Stack (fixed):** K3s · runc · Argo Workflows · **pluggable Agent Runtime: Claude Code (v0 default) and Pi** (`pi-agent-core` / `pi-coding-agent`) · a model/capacity layer (over `pi_ai` for Pi; over Claude Code's own accounting for Claude Code) · PostgreSQL · MinIO · Web platform.

> **Amendment to the decision log (2026-11-27):** the architecture doc picked Pi as *the* runtime. The only model supply available at launch is a **Claude Code subscription**, so v0 must run AgentNodes on **headless Claude Code**. Pi stays as the second implementation of the same interface, and as the OSS default once a non-proprietary model supply exists. Everything in this document is written against the runtime interface (§8.1). Runtime-specific behaviour is confined to §8.2 / §8.3 and to the capacity layer (§10).

---

## 2. Design principles carried into implementation

| Principle (from the architecture doc) | Implementation consequence |
|---|---|
| Nobody retries by hand → durability *is* the product | Every state transition is a Postgres write; Argo is never the only copy of a fact |
| Resume from the last completed step; never re-run a succeeded step | Node = checkpoint (Argo node); inside a node, the runtime transcript (Claude Code session / Pi session JSONL) = sub-checkpoint |
| A ticket's entry is always a Workflow | One code path: dispatch = "submit a workflow" |
| An Agent is a binding, not a service | No per-agent deployment; an AgentNode is data consumed by one generic runner image |
| Authored → git, produced → Postgres | Two stores, two APIs (`apply` vs query); never mixed |
| Actions carry attribution, idempotency key, resolution semantics — enforced | Write credentials never enter a run pod; all effects execute in the control plane |
| A node that can do anything will eventually do something else | Each AgentNode declares a closed tool/skill set; the runner exposes nothing else |

---

## 3. System overview

```
                          ┌──────────────────────── K3s cluster ─────────────────────────┐
 production ──webhook──▶  │  viking-api  ─────────────┐                                    │
 systems                  │   ├ /ingest  (ingress)     │                                    │
                          │   ├ /v1/*    (REST API)    ├──▶ PostgreSQL  (system of record) │
 Octopus agents ──CLI──▶  │   ├ registry (git)         │                                    │
 humans ──Web UI──▶       │   └ action executor ───────┼──▶ external systems (writes)      │
                          │                            │                                    │
                          │  viking-controller ────────┤  (dispatch, Argo watch, signals,   │
                          │                            │   cooldowns, reconciliation)       │
                          │            │ submit/resume  │                                    │
                          │            ▼                │                                    │
                          │  Argo Workflows ──▶ run pods (namespace: viking-runs)           │
                          │                     ├ agent-runner  (Pi)  ──▶ viking-api       │
                          │                     └ action-runner (scripts) ──▶ viking-api   │
                          │                                                                 │
                          │  MinIO  (artifacts, runtime transcripts)                        │
                          └─────────────────────────────────────────────────────────────────┘
```

| Component | Kind | Responsibility |
|---|---|---|
| **viking-api** | Deployment, stateless, N replicas | Ingress, REST API, registry writes, **action executor**, model-usage accounting, auth |
| **viking-controller** | Deployment, 1 active (leader election) | Ticket dispatch & concurrency cap, Argo informer → Run/Ticket state, signal delivery, cooldown expiry, ledger reconciliation |
| **agent-runner** | Container image | Generic AgentNode executor. Contains **both runtimes**: the Claude Code CLI and the Pi SDK. `spec.runtime` selects one per node (§8) |
| **viking-mcp** | In-pod sidecar process (stdio) | Exposes the Viking tools (`ticket.*`, `signals.*`, `nodes.*`, `workflow.compose`, `action.*`) as an MCP server, so any runtime that speaks MCP (Claude Code does) gets the same closed tool set |
| **action-runner** | Container image | Platform-provided runner for ActionNode scripts (bash/python/node + `viking` CLI) |
| **viking CLI** | Binary | `apply/get/schema` for authors (Octopus agents); `action/ticket/signal` inside pods |
| **Web UI** | Static SPA served by viking-api | Tickets, runs, actions ledger, approvals, cost |
| **PostgreSQL** | StatefulSet or external | System of record (§5) |
| **MinIO** | StatefulSet | Argo artifact repository + runtime transcript store |
| **Registry repo** | A git repository | Source of truth for authored objects (§6) |

**[proposal] Language:** a single **TypeScript** monorepo (Node 22 LTS). The agent runner must embed Pi (TypeScript) and drive the Claude Code CLI (a Node program). Using the same language for api/controller/CLI gives one toolchain, shared schema types (zod), and one SDK for the runtime interface. K8s/Argo access uses `@kubernetes/client-node` against the Argo CRDs directly (no Argo Server dependency on the hot path). Alternative considered: Go control plane (native client-go/informers) + TS runner — rejected for v0 because it doubles the type definitions that must stay in lockstep.

---

## 4. Object model → concrete schemas

All authored objects share one envelope (YAML on disk, JSON on the wire):

```yaml
apiVersion: viking.dev/v0
kind: AgentNode            # Skill | ActionNode | AgentNode | Workflow | EventSource | Policy
metadata:
  name: sre-entry          # [a-z0-9-]{1,63}, unique per kind
  description: >           # REQUIRED — agents discover nodes by reading this
    Entry agent for Alert tickets. Diagnoses, then composes a handling workflow.
  labels: {domain: sre}
spec: { ... kind-specific ... }
```

The **version is not written by the author**; the registry assigns it on apply (§6.2). References always pin one: `kind/name@vN` — inside a spec, the kind is implied by the field, so `notify@v3`.

### 4.1 Skill

```yaml
kind: Skill
spec:
  instructions: |          # markdown loaded into the agent's context on use
    ...
  files: [checklist.md]    # optional, stored alongside in the registry repo
```

A runtime-neutral bundle of instructions + files. It is materialized per runtime: for Claude Code as `/workspace/.claude/skills/<name>/SKILL.md` (+ files); for Pi as a Pi skill (§8.4).

### 4.2 ActionNode

```yaml
kind: ActionNode
spec:
  runtime: python3.12      # one of the runner image's interpreters
  script: main.py          # file in the registry repo
  inputs:                  # JSON Schema — REQUIRED (typed I/O is what makes composition safe)
    type: object
    required: [service]
    properties: {service: {type: string}}
  outputs:
    type: object
    properties: {healthy: {type: boolean}}
  timeoutSeconds: 300
  retries: 2
```

Contract with the runner: inputs arrive as `/viking/in/inputs.json`; the script writes `/viking/out/outputs.json` (validated against `outputs`); large files go to `/viking/out/artifacts/`. Any external **effect** must be `viking action …` (§9) — the pod has no write credentials, so there is nothing else that works.

### 4.3 AgentNode

```yaml
kind: AgentNode
spec:
  systemPrompt: |
    You are the SRE entry agent...
  runtime: claude-code               # claude-code (v0 default) | pi   — §8
  model: {route: default}            # resolved by the capacity layer (§10) to a runtime-specific model id
  skills: [k8s-triage@v2, log-search@v5]
  tools:                             # closed set; the runner exposes only these
    builtin: [read, bash]            # runtime-neutral names, mapped per runtime (§8.4); sandboxed to the run workspace
    viking: [ticket.read, signals.read, nodes.search, workflow.compose, action.notify]
    readCommands: [kubectl-ro, promql]   # read-only CLIs available in the image
  inputs:  {...JSON Schema...}
  outputs: {...JSON Schema...}       # the node must end by calling `finish(outputs)`
  limits:
    maxTurns: 60
    maxCostUsd: 2.00
    timeoutSeconds: 3600
```

### 4.4 Workflow

```yaml
kind: Workflow
spec:
  inputs: {...JSON Schema...}
  nodes:
    - id: diagnose
      ref: sre-diagnose@v4           # AgentNode or ActionNode, pinned
      with: {service: "{{ workflow.inputs.service }}"}
    - id: restart
      ref: rollout-restart@v2
      after: [diagnose]
      when: "{{ nodes.diagnose.outputs.action == 'restart' }}"
      with: {service: "{{ nodes.diagnose.outputs.service }}"}
    - id: wait-clear
      ref: wait-for-signal@v1        # built-in suspend node (§7.4)
      after: [restart]
      with: {signal: resolved, timeoutSeconds: 1800}
    - id: report
      ref: notify@v3
      after: [wait-clear]
  outputs: {summary: "{{ nodes.report.outputs.summary }}"}
```

The expression language is deliberately tiny: `{{ <path> }}` substitution plus `==`, `!=`, `&&`, `||`, `!` in `when`. **No loops, no arbitrary code.** A reviewer at the draft → production gate reads a *reference graph*, which is the property the architecture doc relies on.

Built-in nodes shipped with the platform are **control primitives only** (`wait-for-signal`, `wait-for-approval`, `sleep`) — there is still no shipped domain node library.

### 4.5 EventSource

```yaml
kind: EventSource
spec:
  auth: {type: hmac-sha256, secretRef: alertmanager-hmac}   # or bearer
  schema: {...JSON Schema of the payload...}
  normalize:                       # JSONPath → canonical Event fields
    externalId: $.groupKey
    type:       $.commonLabels.alertname
    status:     $.status           # firing | resolved
    severity:   $.commonLabels.severity
    occurredAt: $.startsAt
  fingerprint: [type, labels.service]   # REQUIRED, per event type (arch §5.2.1 ①)
  cooldownSeconds: 900
  bind: sre-entry-workflow@v1      # the entry Workflow for tickets from this source
```

### 4.6 Policy

```yaml
kind: Policy
spec:
  appliesTo: {agentNode: sre-entry}
  actions:
    notify:            unattended
    rollout-restart:   unattended
    scale:             approval
    delete-*:          forbidden
  budgets: {perTicketUsd: 10.00}
```

---

## 5. Produced objects — PostgreSQL schema

```sql
-- Event ingress
CREATE TABLE event_sources (           -- materialized from the registry
  id            text PRIMARY KEY,      -- name@version
  name          text NOT NULL,
  spec          jsonb NOT NULL,
  active        boolean NOT NULL       -- exactly one active version per name
);

CREATE TABLE events (
  id            uuid PRIMARY KEY,
  source        text NOT NULL,
  external_id   text,
  type          text NOT NULL,
  status        text NOT NULL,         -- firing | resolved | other
  fingerprint   text NOT NULL,         -- sha256 over the declared field set
  payload       jsonb NOT NULL,        -- raw, immutable
  received_at   timestamptz NOT NULL DEFAULT now(),
  ticket_id     uuid,                  -- set in the same tx as ingest
  role          text NOT NULL,         -- opened | occurrence | signal | duplicate
  UNIQUE (source, external_id, status) -- transport-level idempotency
);

-- Work
CREATE TABLE tickets (
  id            uuid PRIMARY KEY,
  fingerprint   text NOT NULL,
  source        text NOT NULL,
  state         text NOT NULL,         -- see §7.1
  priority      int  NOT NULL DEFAULT 0,
  entry_workflow text NOT NULL,        -- name@version, frozen at creation
  occurrences   int  NOT NULL DEFAULT 1,
  opened_at     timestamptz NOT NULL,
  closed_at     timestamptz,
  cooldown_until timestamptz,
  cost_usd      numeric(12,6) NOT NULL DEFAULT 0,
  outcome       jsonb
);
-- One in-flight ticket per fingerprint (arch §5.2.1). Enforced by the database, not by code.
CREATE UNIQUE INDEX one_live_ticket_per_fingerprint
  ON tickets (fingerprint) WHERE state IN ('queued','running','waiting');

CREATE TABLE ticket_workflows (        -- entry + every composed workflow (arch §10: no nesting)
  id            uuid PRIMARY KEY,
  ticket_id     uuid NOT NULL REFERENCES tickets,
  definition    text,                  -- name@version, or NULL for a composed graph
  graph         jsonb NOT NULL,        -- the resolved reference graph actually submitted
  argo_name     text UNIQUE,
  composed_by_run uuid,                -- the AgentNode run that composed it
  state         text NOT NULL,
  submitted_at  timestamptz, finished_at timestamptz
);

CREATE TABLE runs (                    -- one node execution (one Argo node; retries = attempts)
  id            uuid PRIMARY KEY,
  ticket_workflow_id uuid NOT NULL REFERENCES ticket_workflows,
  node_id       text NOT NULL,         -- id within the workflow graph
  node_ref      text NOT NULL,         -- name@version
  attempt       int  NOT NULL,
  state         text NOT NULL,         -- pending|running|succeeded|failed|error|skipped
  inputs        jsonb, outputs jsonb,
  runtime       text,                  -- claude-code | pi (AgentNode only)
  session_key   text,                  -- MinIO key of the runtime session transcript (AgentNode)
  started_at    timestamptz, finished_at timestamptz,
  UNIQUE (ticket_workflow_id, node_id, attempt)
);

CREATE TABLE signals (                 -- arch §5.2.1 ④
  id            bigserial PRIMARY KEY,
  ticket_id     uuid NOT NULL REFERENCES tickets,
  kind          text NOT NULL,         -- resolved | occurrence-burst | human-input | cancel
  body          jsonb NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  delivered_at  timestamptz
);

-- The Action ledger (arch §6) — see §9 for the protocol
CREATE TABLE actions (
  id              uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE,
  type            text NOT NULL,       -- notify, rollout-restart, ...
  ticket_id uuid NOT NULL, run_id uuid NOT NULL,
  actor           text NOT NULL,       -- node_ref of the agent/node
  authority       text NOT NULL,       -- policy@version that permitted it, or approver
  args            jsonb NOT NULL,
  resolution      text NOT NULL,       -- reversible | compensable | irreversible
  undo            jsonb,               -- how to reverse, when reversible/compensable
  state           text NOT NULL,       -- requested|awaiting_approval|executing|succeeded|failed|unknown|rejected
  result          jsonb,
  requested_at timestamptz NOT NULL, executed_at timestamptz, confirmed_at timestamptz
);

CREATE TABLE approvals (
  id uuid PRIMARY KEY, subject_kind text NOT NULL,  -- action | promotion | workflow
  subject_id text NOT NULL, state text NOT NULL,    -- pending|approved|rejected|expired
  requested_by text NOT NULL, decided_by text, decided_at timestamptz, note text
);

CREATE TABLE llm_usage (               -- per-turn/call; ticket cost is a rollup (arch §10: add now)
  id bigserial PRIMARY KEY, ticket_id uuid, run_id uuid,
  runtime text, credential_id text, provider text, model text,
  input_tokens int, output_tokens int, cached_tokens int,
  cost_usd numeric(12,6),              -- API-equivalent cost; for subscription credentials it is a budget unit, not money billed
  at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE model_credentials (       -- the supply (§10)
  id text PRIMARY KEY, runtime text NOT NULL,     -- claude-code | pi
  kind text NOT NULL,                  -- subscription-token | api-key
  secret_ref text NOT NULL,            -- K8s Secret holding the material; never stored here
  max_concurrency int NOT NULL,        -- simultaneous runs allowed on this credential
  state text NOT NULL,                 -- available | exhausted | invalid
  exhausted_until timestamptz,         -- set from a usage-limit error's reset time
  last_error text, updated_at timestamptz NOT NULL
);

-- Registry index (git is the source of truth; this is the queryable mirror, §6)
CREATE TABLE registry_objects (
  kind text, name text, version int,
  stage text NOT NULL,                 -- draft | production
  digest text NOT NULL,                -- sha256 of the canonicalized object
  git_commit text NOT NULL,
  description text NOT NULL,
  spec jsonb NOT NULL,
  created_by text NOT NULL, created_at timestamptz NOT NULL,
  PRIMARY KEY (kind, name, version)
);
CREATE INDEX registry_search ON registry_objects
  USING gin (to_tsvector('simple', name || ' ' || description));
```

---

## 6. Registry — authored objects in git

### 6.1 Layout

```
registry/
  skills/<name>/v<N>/skill.yaml (+ files)
  action-nodes/<name>/v<N>/node.yaml, main.py
  agent-nodes/<name>/v<N>/node.yaml
  workflows/<name>/v<N>/workflow.yaml
  event-sources/<name>/v<N>/source.yaml
  policies/<name>/v<N>/policy.yaml
```

Each version is a **separate directory** and is never edited after creation, so immutability is visible in the tree, and `git log` on a directory is that version's whole history (one commit).

### 6.2 `apply`

```
viking apply -f node.yaml [--stage draft|production] [--dry-run] [--json]
```

1. Parse and validate against the kind's schema (`viking schema <kind>` prints it).
2. Resolve every reference; all must exist. A production object may only reference production objects.
3. Type-check composition: every `with:` binding must satisfy the target's `inputs` schema, given the upstream `outputs` schemas.
4. Canonicalize and compute `digest`. **If the digest equals the latest version's, return that version — `apply` is idempotent** (arch §10 CLI requirements).
5. Otherwise assign `version = latest + 1`, write the directory, commit (author = the caller's identity), push, insert the `registry_objects` row.
6. `--stage production` does not promote directly: it creates an `approvals` row (subject `promotion`) and returns `pending`. Only an approved promotion flips the stage. **This one flag is the guardrail between "an Octopus agent can edit Domain Agents" and "an Octopus agent can edit what touches production".**

`--dry-run` performs steps 1–4 and prints the diff against the latest version.

### 6.3 Discovery for agents

`nodes.search(query, kind?)` → full-text search over `name + description`, returns `{ref, description, inputs, outputs, stage}`. This is the "addressable, described, listable, typed" requirement from the decision log, satisfied by one table and one index.

---

## 7. Tickets, dispatch, and the workflow engine

### 7.1 Ticket state machine

```
             ingest (new fingerprint)
                     │
                     ▼
   ┌──────────── queued ◀──────────────── reopen (arrival during cooldown)
   │                 │ dispatcher (cap allows)                 ▲
   │                 ▼                                         │
   │             running ◀──────┐                              │
   │              │    │        │ signal / approval / timer    │
   │              │    └──▶ waiting                            │
   │              │                                            │
   │      all ticket_workflows finished                        │
   │              ▼                                            │
   │     resolved │ failed │ cancelled  ──── closed_at, cooldown_until ──┘
   │
   └──▶ cancelled (by a human, or via policy)
```

- `queued → running` only by the dispatcher.
- A ticket is `running` while **any** of its `ticket_workflows` is running, and `waiting` when all live workflows are suspended.
- The ticket ends when its last workflow ends and no composed workflow is pending. The entry workflow ending does **not** end the ticket if it composed one (arch §10, *Launching a composed Workflow*).

### 7.2 Ingress algorithm

`POST /ingest/<source>` — must stay dumb and fast (arch §5.2):

```
authenticate (HMAC/bearer per EventSource)          → 401 on failure
validate payload against schema                     → 422 (and log the raw body)
normalize → canonical Event; compute fingerprint
BEGIN
  INSERT event ... ON CONFLICT (source, external_id, status) DO NOTHING  → if conflict: 200 duplicate
  SELECT ticket WHERE fingerprint = $fp
     AND (state IN live  OR  (state IN ended AND cooldown_until > now()))
     ORDER BY opened_at DESC LIMIT 1 FOR UPDATE
  CASE
    no ticket, status=firing   → INSERT ticket(state=queued); event.role=opened
    no ticket, status=resolved → event.role=occurrence (orphan resolve; recorded, no work)
    live ticket, firing        → occurrences += 1; event.role=occurrence          (do not interrupt)
    live ticket, resolved      → INSERT signal(kind=resolved); event.role=signal  (§7.4)
    ended-in-cooldown, firing  → state=queued (reopen); event.role=opened        (anti-flap)
COMMIT
NOTIFY viking_dispatch
respond 202 {event_id, ticket_id, role}
```

The partial unique index makes "one live ticket per fingerprint" hold even under concurrent ingest across api replicas: the losing transaction gets a unique violation, retries once, and takes the `live ticket` branch.

Fingerprint: `sha256(source || '\0' || canonical_json(pick(event, spec.fingerprint)))`.

### 7.3 Dispatcher and the concurrency cap

The controller holds the only dispatcher (leader-elected), woken by `LISTEN viking_dispatch` plus a 5s tick:

```sql
SELECT id FROM tickets WHERE state = 'queued'
ORDER BY priority DESC, opened_at
LIMIT ($cap - (SELECT count(*) FROM tickets WHERE state IN ('running','waiting')))
FOR UPDATE SKIP LOCKED;
```

For each one: create the entry `ticket_workflows` row, compile (§7.5), submit, then set `state=running`, all in one transaction. The Argo Workflow name is derived from the row id, so a crash between submit and commit is recovered by "submit again → AlreadyExists → adopt" (submission is idempotent by name).

v0 has a single global cap plus an optional per-EventSource cap. This is the "degrade into a backlog, not into forty agents" control (arch §5.2.1).

### 7.4 Signals into a live workflow

Argo has no native message channel into a running workflow, so delivery has two paths:

| Receiver | Delivery |
|---|---|
| A node **suspended** in `wait-for-signal` / `wait-for-approval` | The controller resumes it (Argo resume on that node), passing the signal body as the node's output parameter |
| A **running AgentNode** | The runner polls `GET /v1/tickets/{id}/signals?after=<cursor>` between agent turns and injects new signals into the conversation as a system message. `resolved` is always injected; occurrence counts are batched (`occurrence-burst` when the count crosses ×2, ×10, …) so the agent sees attribution-relevant growth without being interrupted on every event |

`cancel` is special: the controller stops the Argo workflow; already-executed actions stay in the ledger (open question §15-Q3: compensation).

### 7.5 Compiling a Viking workflow to Argo

One Viking workflow → one Argo `Workflow` CR with a `dag` template. Each Viking node becomes a DAG task that references one of **two shared templates**:

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  name: vk-<ticket_workflow_id>
  namespace: viking-runs
  labels: {viking/ticket: <id>, viking/tw: <id>}
spec:
  entrypoint: main
  serviceAccountName: vk-run-<ticket_workflow_id>     # per-run identity (§11)
  activeDeadlineSeconds: <sum of node timeouts, capped>
  podGC: {strategy: OnPodCompletion}
  ttlStrategy: {secondsAfterCompletion: 86400}
  templates:
  - name: main
    dag:
      tasks:
      - name: diagnose
        template: agent
        arguments: {parameters: [{name: node, value: sre-diagnose@v4},
                                  {name: inputs, value: '{"service":"..."}'}]}
      - name: restart
        template: action
        dependencies: [diagnose]
        when: "{{tasks.diagnose.outputs.parameters.action}} == restart"
        arguments: {parameters: [{name: node, value: rollout-restart@v2},
                                  {name: inputs, value: '{"service":"{{tasks.diagnose.outputs.parameters.service}}"}'}]}
  - name: agent
    inputs: {parameters: [{name: node}, {name: inputs}]}
    retryStrategy: {limit: 2, retryPolicy: OnError, backoff: {duration: 30s, factor: 2}}
    container:
      image: viking/agent-runner:<platform-version>
      args: [--node, "{{inputs.parameters.node}}", --inputs, "{{inputs.parameters.inputs}}"]
    outputs:
      parameters: [{name: result, valueFrom: {path: /viking/out/outputs.json}}]
  - name: action
    # same shape, image viking/action-runner:<platform-version>
  - name: wait-for-signal
    suspend: {duration: "{{inputs.parameters.timeout}}"}
```

Notes:

- **Inputs and outputs are passed as Argo parameters** (JSON strings), matching the decision log's storage rule: structured results ride ticket state and parameters, not a disk. They are bounded (default 64 KiB per output; enforced by the runner). Anything bigger is an artifact in MinIO, referenced by key.
- The compiler maps the tiny `when` language onto Argo's `when` 1:1, which is why the expression language is kept that small.
- `retryPolicy: OnError` retries infrastructure failures (pod evicted, node died, OOM). A node that **fails on its own terms** (script exit ≠ 0, agent called `fail()`) is not retried by Argo. That is a domain decision for the entry agent or the workflow author, not the engine.
- The runner pods are the only place Argo appears in the data path. **The UI never reads Argo** (arch §5.3); the controller mirrors Argo node status into `runs` via an informer on `Workflow` objects.

### 7.6 Runtime composition by an AgentNode

```
AgentNode (tool: workflow.compose) ── graph JSON ──▶ POST /v1/tickets/{id}/workflows
                                                         │ validate refs, types, policy
                                                         │ compile (§7.5), submit
                                                         ▼
                                     ticket_workflows row (composed_by_run = this run)
```

The graph the agent emits has exactly the Workflow `spec` shape (§4.4) **minus** any inline code: `nodes[].ref` must name an existing registry object. Validation rules:

1. Every ref resolves; every binding type-checks (same checker as `apply`).
2. If every ref is `production` and every action type the graph can reach is `unattended` under the agent's Policy, it is **submitted immediately**.
3. Otherwise (a draft node the agent just wrote, or an `approval` action) it is **submitted suspended** behind a `wait-for-approval` gate, and an `approvals` row is created. The human reviews **a reference graph**, never a free-form manifest.

The composing AgentNode then calls `finish()`. No parent/child Argo nesting, no `successCondition`: the Ticket, not the parent workflow, is what waits (decision log).

Agents may also author a brand-new ActionNode at runtime via `nodes.create` (same path as `viking apply --stage draft`). It enters the registry as **draft**, which by rule 3 forces the approval gate on first use. This is the sedimentation loop: the next ticket of the same class finds it with `nodes.search`.

---

## 8. Agent runner

One image, one entrypoint, two runtime implementations behind one interface. **The rest of the platform never knows which runtime ran a node.** This is the same rule Octopus follows for its harnesses: runtime specifics live behind the contract, never as `if runtime == …` anywhere outside the runner.

### 8.1 Interface (arch §5.4)

```ts
interface AgentRuntime {
  readonly id: 'claude-code' | 'pi'
  capabilities(): RuntimeCapabilities          // §8.5 — what the platform may rely on
  run(def: AgentNodeSpec, ctx: TicketContext, ws: Workspace, io: RunIO): Promise<{
    outcome: 'succeeded' | 'failed'
    failure?: RuntimeFailure                   // classified: usage_limit | auth | transient | budget | agent | timeout
    outputs: unknown                           // validated against def.outputs
    actions: ActionRef[]                       // ledger ids this run caused
    trace: TraceRef                            // MinIO key (runtime-native transcript)
    usage: UsageRecord[]                       // per turn, for accounting (§10)
    artifacts: ArtifactRef[]
  }>
}

interface RunIO {                              // provided by the runner, identical for both runtimes
  signals(): AsyncIterable<Signal>             // §7.4
  checkpoint(transcriptPath: string): Promise<void>  // upload transcript to MinIO
  restore(): Promise<string | null>            // download previous attempt's transcript, if any
}
```

Runner flow common to both runtimes:

```
start ─▶ fetch node def + ticket context
      ─▶ acquire a model credential lease for def.runtime (§10)     ← may park the node, see §10.3
      ─▶ materialize workspace: /workspace, skills, viking-mcp config, read-only creds
      ─▶ runtime.run(...)
      ─▶ classify failure; release lease; report usage
      ─▶ validate outputs, write /viking/out/outputs.json, upload trace
```

`finish(outputs)` / `fail(reason)` are Viking MCP tools for both runtimes. A node ends **only** through them. A runtime that exits without calling `finish` is a `failed` run (`agent`).

### 8.2 `ClaudeCodeRuntime` — v0 default

Runs the Claude Code CLI headless as a child process, in the pattern Octopus's Claude Code harness already uses (bidirectional stream-JSON). That harness is the reference implementation for event parsing and error classification.

```
claude --print
       --input-format stream-json --output-format stream-json --verbose
       --model <resolved model id>
       --system-prompt-file /viking/run/system.md            # def.systemPrompt + ticket framing
       --mcp-config /viking/run/mcp.json --strict-mcp-config   # ONLY viking-mcp
       --allowedTools <mapped from def.tools, §8.4>
       --permission-mode <non-interactive mode>                # no prompts; the allow-list is the gate
       --max-turns <def.limits.maxTurns>
       [--resume <session-id>]                                 # on retry, §8.2.2
  cwd = /workspace       HOME = /viking/home (per-run, emptyDir)
  env: CLAUDE_CODE_OAUTH_TOKEN | ANTHROPIC_API_KEY  from the leased credential (§10)
```

*(Exact flag spellings are pinned to the Claude Code version baked into the image and verified by a startup self-test. The image's Claude Code version is part of the platform version.)*

#### 8.2.1 Closed tool set

- Viking tools come **only** from `viking-mcp`, and `--strict-mcp-config` stops any user/project MCP config from adding more.
- Built-in tools are narrowed with `--allowedTools`. `bash` maps to command-prefix patterns covering exactly the node's `readCommands` plus a small safe set (`cat`, `ls`, `grep`, `jq` …). `read` maps to `Read`/`Grep`/`Glob`. Anything not listed (Write/Edit outside `/workspace`, WebFetch, other MCP) is denied.
- Skills are materialized as `/workspace/.claude/skills/<name>/SKILL.md`, so Claude Code discovers them natively.
- The allow-list is defense in depth, not the only control: the pod still has no write credentials (§9.1, §11).

#### 8.2.2 Resumption

Claude Code persists each session as a JSONL transcript under `$HOME/.claude/projects/<encoded cwd>/<session-id>.jsonl`. Because `cwd` (`/workspace`) and `HOME` (`/viking/home`) are fixed paths, the transcript location is deterministic:

- after every `result`/turn boundary in the output stream, the runner calls `io.checkpoint()` on the transcript and records `session-id`;
- on an Argo retry, `io.restore()` puts the transcript back at the same path, and the runner starts with `--resume <session-id>` plus a short user message: "you were interrupted; continue from where you stopped".

The effect is the same guarantee Pi's session persistence gives: one dead pod costs at most the in-flight turn, not the whole node. The in-flight tool call, if it was an effect, is deduplicated by the Action ledger (§9).

#### 8.2.3 Signals

Signals are written into the running process as **user messages on the stream-JSON input** (`[viking signal] alert resolved at …`), delivered at the next turn boundary. The agent can also pull them with the `signals.read` MCP tool. The push path is what makes "the alert cleared while I was diagnosing" visible without the agent having to remember to poll.

#### 8.2.4 Limits and accounting

- `maxTurns` → `--max-turns`.
- `timeoutSeconds` → the runner kills the process group; the node fails with `timeout`.
- `maxCostUsd` / ticket budget → the runner reads the per-turn `usage` and cost fields from the stream-JSON events. When the running total exceeds the limit, it sends an interrupt, then ends the process; the node fails with `budget`. For subscription credentials, the reported cost is an API-equivalent figure. It is used as a **budget unit**, not as money billed (§10.2).

#### 8.2.5 Failure classification

The stream's final `result` event and stderr are classified with the same patterns the Octopus Claude Code harness uses:

| Class | Typical signal | Runner action |
|---|---|---|
| `usage_limit` | "usage limit / weekly limit … resets at T" | Mark the credential `exhausted_until = T` (§10.3); fail the attempt **as retryable-after-T** |
| `auth` | 401, "OAuth … revoked / expired" | Mark the credential `invalid`; alert; do not retry on it |
| `transient` | 5xx, overloaded, stream disconnect | Retry the node (Argo `OnError`), resume from transcript |
| `agent` | exited without `finish` | Fail the node; the domain decides |

**Always log the raw error text** with the class. Lesson from Octopus: a classifier that swallows the raw text makes a misclassified failure impossible to diagnose later.

### 8.3 `PiRuntime`

Embeds Pi in-process: `systemPrompt` + skills + tools are passed to the Pi agent directly; Viking tools are registered as native Pi tools (same handlers as viking-mcp); model calls go through `pi_ai` wrapped by the capacity layer (§10.1); the Pi session JSONL is checkpointed after every turn and restored on retry; signals are injected as system messages between turns. Pi is the route to non-Anthropic or self-hosted models, and the OSS default once such a supply exists.

### 8.4 Tool surface (runtime-neutral → runtime-specific)

| AgentNode declares | Backed by | Claude Code mapping | Pi mapping |
|---|---|---|---|
| `builtin: read` | `/workspace` only | `Read`, `Grep`, `Glob` | Pi read tools |
| `builtin: bash` | `/workspace`, no write creds | `Bash(<prefix>:*)` per allowed command | Pi bash, with the same command allow-list enforced by the runner |
| `readCommands` | Read-only CLIs in the image, read-only creds (§11) | Included in the `Bash` patterns | Included in the allow-list |
| `ticket.read`, `signals.read` | viking-api | `mcp__viking__…` | native tool |
| `nodes.search`, `nodes.create` | Registry (§6) | `mcp__viking__…` | native tool |
| `workflow.compose` | §7.6 | `mcp__viking__…` | native tool |
| `action.<type>` | Action executor (§9), one tool per permitted type | `mcp__viking__…` | native tool |
| `finish`, `fail` | Runner | `mcp__viking__…` | native tool |

### 8.5 Capability matrix

| Capability | Claude Code | Pi | Platform relies on it for |
|---|---|---|---|
| Closed tool set | ✅ allow-list + strict MCP | ✅ native | Node reliability |
| Mid-node resume | ✅ transcript + `--resume` | ✅ session JSONL | §4 durability |
| Signal injection mid-run | ✅ stream-JSON input | ✅ between turns | §7.4 |
| Per-turn usage | ✅ stream events | ✅ pi_ai | §10 accounting |
| Hard pre-call budget gate | ❌ post-turn only | ✅ permit before call | §10.2 — Claude Code can overshoot by one turn |
| Model choice | Anthropic models only | Any `pi_ai` provider | — |

The one asymmetry (no pre-call gate under Claude Code) is accepted: budgets are enforced at turn granularity, so a node can overshoot by at most one turn.

---

## 9. The Action contract — enforcement

### 9.1 Where actions execute

**Actions execute in viking-api's action executor, not in the run pod.** The pod calls `POST /v1/actions`; the executor holds the write credentials and calls the external system. Consequences:

- The "one exit" rule (decision log: `viking action …`, never raw `curl`) is **enforced by credential placement**, not by trusting scripts. A script can still `curl` a write endpoint, but it has no credential that endpoint will accept.
- Attribution cannot be forged: the executor derives `ticket_id / run_id / actor` from the caller's per-run ServiceAccount token (§11), not from the request body.

### 9.2 Action types

An action type is a platform plugin that declares its semantics once:

```ts
defineAction({
  type: 'rollout-restart',
  args: z.object({namespace: z.string(), deployment: z.string()}),
  resolution: 'compensable',          // reversible | compensable | irreversible
  undo: null,                         // compensable: describe compensation; reversible: the inverse action
  idempotencyScope: ['namespace', 'deployment'],
  execute: async (args, creds) => { ... },
})
```

v0 types: `notify` (IM/email webhook), `http` (generic, allow-listed hosts, `irreversible` unless declared otherwise), `k8s.rollout-restart`, `k8s.scale`, `ticket.annotate`. Each new type is a code change reviewed by humans. **That is where the platform's risk surface is curated.**

### 9.3 Ledger protocol

```
POST /v1/actions {type, args, idempotency_key?}
  1. authn (run token) → attribution
  2. idempotency_key := provided ?? sha256(ticket_id, node_ref, type, canonical(pick(args, idempotencyScope)))
  3. INSERT actions(state=requested) ON CONFLICT (idempotency_key) DO NOTHING
        conflict → return the existing row's state/result  (retry-safe)
  4. policy check  → forbidden: state=rejected
                   → approval:  state=awaiting_approval, approvals row, return 202
                   → unattended: continue
  5. state=executing, executed_at=now()        ← committed BEFORE calling out
  6. execute(); state=succeeded|failed, result, confirmed_at
```

If the executor dies between 5 and 6, the row stays `executing`. The controller's reconciler moves rows that stay `executing` past the type's timeout to **`unknown`** and surfaces them in the UI. That is the "attempted, unknown outcome" state operators need (arch §6). Retrying an `unknown` action requires a human decision; the platform never auto-retries it.

---

## 10. Model supply: capacity, accounting, credentials

With a single subscription as the only supply, **capacity is the scarce resource, not money**. The layer is therefore organised around *leasing a credential*, not around price.

### 10.1 Credential leases

```
runner ──▶ POST /v1/llm/lease {runtime, ticket, run}
             ← {credential_id, secret (short-lived mount), model id}  |  409 {retry_after}
           … run …
           POST /v1/llm/usage {lease, model, tokens, cost}   (per turn; Pi: per call)
           POST /v1/llm/release {lease, outcome, failure?}
```

- `model_credentials.max_concurrency` bounds simultaneous runs per credential. **[proposal]** The default for a single Claude Code subscription is 2: subscription rate limits are per account, and two parallel agents already compete for them.
- The **dispatcher's concurrency cap (§7.3) is clamped to the available leases**. Tickets therefore wait in `queued` instead of starting agents that cannot get a model.
- Pi additionally gets a per-call `permit` (token bucket) inside the lease. Claude Code cannot be gated per call (§8.5).

### 10.2 Accounting and budgets

- Every turn writes an `llm_usage` row and adds to `tickets.cost_usd` in the same transaction.
- For subscription credentials, `cost_usd` is the API-equivalent figure the runtime reports. It is a **budget unit**: it bounds how much of the shared quota one ticket may consume. It does not represent money.
- The per-ticket budget (Policy) is checked at lease time, and again by the runner per turn (§8.2.4).

### 10.3 Exhaustion and invalidation — never fail silently

Lessons carried over from operating Octopus on the same kind of supply:
- a weekly usage limit silently failed every scheduled job for four days;
- a credential copied between two instances kept invalidating itself.

| Event | Platform behaviour |
|---|---|
| `usage_limit` with reset time T | Credential → `exhausted_until = T`. The failed node is retried **after T** (the controller re-submits the Argo retry, i.e. resumes the node from its transcript). Its ticket shows `waiting: model capacity until T`. **New tickets stay `queued`; nothing is dropped** |
| `auth` (revoked/expired) | Credential → `invalid`. All runs on it park, and an operator alert is raised (UI banner + `notify` to the owner). Nothing retries on an invalid credential |
| All credentials unavailable | Ingress keeps accepting; tickets queue. This is the same degradation path as a storm (§7.3) |

### 10.4 Credential material

- **Claude Code:** use a **long-lived token minted for headless use** (`claude setup-token` → `CLAUDE_CODE_OAUTH_TOKEN`), or an `ANTHROPIC_API_KEY` when one exists. **Never copy a refreshable OAuth bundle (`~/.claude/.credentials.json`) into run pods:** each pod refreshing the same refresh token invalidates the others. This is exactly the failure Octopus hit when two instances shared one bundle.
- **Pi:** provider API keys.
- Material lives in K8s Secrets referenced by `model_credentials.secret_ref`, and is mounted per run only for the lease's lifetime (§11).
- **Terms of use [open, Q8]:** using a personal subscription to drive an unattended platform must be checked against the provider's terms before anything beyond internal use. The OSS edition cannot depend on it, which is why Pi stays in the design.

---

## 11. Isolation, identity, credentials

- **Runtime:** runc pods (K3s default containerd + runc), in namespace `viking-runs` with a `restricted` PodSecurity profile: non-root, read-only root filesystem, `/workspace` emptyDir, no privilege escalation, CPU/memory limits from the node spec (default 1 CPU / 2 GiB).
- **Per-run identity:** at dispatch, the controller creates ServiceAccount `vk-run-<tw-id>`. Its projected token (audience `viking`) is the run's credential to viking-api; the API maps token → `ticket_workflow`. Deleted when the workflow ends.
- **Per-run credentials:** a Secret `vk-run-<tw-id>` holding only what the AgentNode's `readCommands` declare (read-only kubeconfig, metrics token, …) plus the leased model credential (§10.4). Mounted at `/viking/creds`, deleted with the run. **Write credentials never appear here.**
- **Per-run HOME:** `/viking/home` is an emptyDir. Claude Code's config, transcripts and caches live there, so nothing leaks between runs except what the runner explicitly checkpoints to MinIO.
- **Network:** a NetworkPolicy on `viking-runs` (K3s ships a network policy controller) allows egress only to viking-api, MinIO, the model provider endpoints (Anthropic API for Claude Code), and each source's declared read endpoints.
- **Upgrade path:** Kata via `RuntimeClass` when tenant-authored skills arrive. Nothing above changes except `runtimeClassName` (decision log).

---

## 12. API surface

| Method & path | Purpose |
|---|---|
| `POST /ingest/{source}` | Event ingress (§7.2) |
| `GET /v1/tickets?state=&source=` · `GET /v1/tickets/{id}` | Query |
| `POST /v1/tickets/{id}/cancel` · `POST /v1/tickets/{id}/signals` | Human control / input |
| `POST /v1/tickets/{id}/workflows` | Runtime composition (§7.6) |
| `GET /v1/tickets/{id}/signals?after=` | Runner signal poll |
| `POST /v1/actions` · `GET /v1/actions?ticket=` | Action ledger (§9) |
| `GET/POST /v1/approvals` · `POST /v1/approvals/{id}/decide` | Gate |
| `POST /v1/registry/apply` · `GET /v1/registry/{kind}/{name}[/v{N}]` · `GET /v1/registry/search?q=` | Registry (§6) |
| `GET /v1/schema/{kind}` | JSON Schema per kind |
| `POST /v1/llm/lease` · `POST /v1/llm/release` · `POST /v1/llm/permit` (Pi) · `POST /v1/llm/usage` | Model supply (§10) |
| `GET/POST /v1/credentials` · `POST /v1/credentials/{id}/reset` | Manage the model supply (admin) |

Auth: human/Octopus callers use user tokens with roles `viewer | author | approver | admin`. Run pods use per-run SA tokens (scoped to their own ticket). Ingress uses per-EventSource HMAC/bearer.

### CLI (consumer is an LLM — arch §10)

```
viking apply -f <file|dir> [--stage draft|production] [--dry-run] [--json]
viking get <kind> [name[@vN]] [-o yaml|json]
viking search <query> [--kind]          # node discovery
viking schema [kind]                    # learn the object model
viking tickets ls|get|cancel|signal ... [--json]
viking approvals ls|approve|reject ...
# inside a run pod:
viking action <type> --arg k=v ... [--idempotency-key K]
viking ticket context --json
viking signals --after <cursor> --json
```

Every command supports `--json`; every write is idempotent; `--dry-run` exists on every write. This CLI is the whole Octopus ↔ Viking interface (decision log, *Viking-CLI*).

---

## 13. Observability

- **Truth for humans is Postgres:** ticket timeline = events ∪ runs ∪ signals ∪ actions ∪ approvals, ordered by time. That single query is the UI's ticket page.
- **Agent traces:** the runtime transcript per run (Claude Code session JSONL or Pi session JSONL) in MinIO, rendered in the UI (turns, tool calls, cost per turn).
- **Metrics (Prometheus):** ingest rate and role mix (opened/occurrence/signal/duplicate), queue depth, dispatch latency, run duration by node_ref, action outcomes by type (especially `unknown`), per-ticket cost, permit refusals.
- **Logs:** structured JSON, always carrying `ticket_id / run_id`.

---

## 14. Failure modes

| Failure | Behaviour |
|---|---|
| viking-api replica dies mid-ingest | Tx not committed → producer gets no 202 → producer retries; the unique key dedups |
| Producer does not retry and api is down | Event lost. v0 accepts this; ingress is kept minimal so this window is small (arch: "ingress must be dumb and fast"). Queue-backed ingress is a v1 option |
| Controller dies | Leader election; the new leader re-lists Argo workflows and re-mirrors `runs`; dispatch resumes from Postgres |
| Crash between Argo submit and ticket commit | Deterministic workflow name → resubmit gets AlreadyExists → adopt |
| Run pod / K3s node dies mid-AgentNode | Argo retries the node (OnError); the runner restores the runtime transcript from MinIO and resumes (Claude Code `--resume` / Pi session) |
| Subscription usage limit hit | Credential `exhausted_until`; affected nodes resume after reset; new tickets queue; UI shows "waiting: model capacity" — never a silent fail |
| Model credential revoked/expired | Credential `invalid`; runs park; operator alerted; no retry storm against the provider |
| Claude Code CLI behaviour changes across versions | The CLI version is pinned in the image; a startup self-test checks flags and stream schema; upgrades go through the same release gate as the platform |
| Executor dies mid-action | Row stays `executing` → reconciler marks `unknown` → human decides |
| Flapping alert | Cooldown reopens the same ticket instead of creating a new one |
| Storm of one alert type | One ticket; occurrences counted; agent sees bursts as signals |
| Storm of many types | Concurrency cap → backlog in `queued` |
| Agent loops or overspends | `maxTurns`, `maxCostUsd`, per-ticket budget → node fails, ticket waits for human |
| Agent-authored node is wrong | It is draft; first use is behind the approval gate; the fix is a new version, and the old one is untouched |

---

## 15. Decisions this document makes, and open questions

### Proposals needing confirmation

| # | Proposal | Alternative |
|---|---|---|
| P1 | TypeScript monorepo for api/controller/runner/CLI | Go control plane + TS runner |
| P2 | Actions execute server-side in the executor; pods hold only read credentials | Execute in pod via `viking action` with injected write creds (weaker enforcement) |
| P3 | Signals to running agents by polling between turns | Push via a long-lived stream into the runner |
| P4 | Registry versions as immutable directories in git, auto-numbered `vN` | Semver chosen by the author |
| P5 | Tiny expression language (`{{ }}` + boolean ops) for workflow bindings | Full Argo expression syntax passthrough |
| P6 | Model calls direct from the runner under a credential lease; accounting via usage reports (+ per-call permit for Pi) | A central model proxy |
| P7 | Infra-only retries in Argo (`OnError`); domain failures go back to the agent/author | Retry everything |
| P8 | **Claude Code is the v0 default runtime**, driven headless via stream-JSON in the Octopus harness pattern; Viking tools via an MCP sidecar | Pi-only (blocked: no non-Claude supply yet) |
| P9 | Lease concurrency per subscription credential defaults to 2, and the dispatcher cap is clamped to available leases | Unbounded, rely on provider rate limits |
| P10 | Claude Code credentials are long-lived headless tokens, never copied refreshable OAuth bundles | Mount `~/.claude` credentials |

### Open (carried from the architecture doc §9)

- **Q1 Ticket merging** across sources: v0 does not merge. A human or agent may *link* tickets (`ticket.annotate`); merge semantics deferred.
- **Q2 Agent-to-agent handoff:** v0 supports it only as composition (call another AgentNode as a node) or by creating a new ticket via a `ticket.create` action. Signals between tickets are deferred.
- **Q3 Cancellation & compensation:** v0 stops the workflow and lists landed actions with their `resolution`; no automatic compensation.
- **Q4 Where learning lives:** v0's only sedimentation channel is the registry (new node versions). A reviewed knowledge store for Domain Agents is deferred.
- **Q5 Defaults:** cooldown (proposed 15 min), global concurrency cap (proposed 8), per-ticket budget (proposed $10). Tuning, not design.

### New questions raised by this design

- **Q6 Read-side enforcement:** NetworkPolicy can allow-list hosts but cannot tell a read from a write on the same host. P2 makes writes safe via credentials. Is read-only credentialing achievable for every system the first agents touch?
- **Q7 Registry write path for agents:** agents committing to git through the API makes the API a git writer. Is one bot identity acceptable, or must each Octopus agent commit as itself?
- **Q8 Subscription terms:** is driving an unattended platform from a Claude Code subscription acceptable under the provider's terms? This governs whether the internal deployment needs an API key, and confirms the OSS edition must not depend on it.
- **Q9 Runtime parity:** AgentNodes are runtime-neutral by design, but prompts tuned on Claude Code may behave differently on Pi + another model. Should `runtime` be pinned per AgentNode version (as now), or should a version be validated on both?

---

## 16. Milestones

| Milestone | Contents | Exit criterion |
|---|---|---|
| **M0 — skeleton** | Postgres schema, viking-api `/ingest` + tickets, controller dispatch, Argo compile of a one-ActionNode workflow, action-runner | An Alertmanager webhook produces one ticket, runs one script, closes |
| **M1 — storm control** | Fingerprints, occurrences, cooldown, resolved-signal, concurrency cap | Replay of a 500-alert storm opens one ticket; a flapping alert does not churn |
| **M2 — agents (Claude Code)** | agent-runner with `ClaudeCodeRuntime`, viking-mcp, closed tool set, transcript resume, credential leases + usage accounting, usage-limit / auth handling | Kill the pod mid-run: the retried node resumes via `--resume`. Simulate a usage-limit error: the ticket shows "waiting: model capacity" and resumes after the reset time. The cost rows are correct |
| **M2b — Pi** | `PiRuntime` behind the same interface, per-call permit | The same AgentNode with `runtime: pi` passes the M2 tests against a non-Anthropic provider |
| **M3 — actions** | Executor, ledger protocol, Policy, approvals, UI ledger view | Duplicate request performs once; a killed executor shows `unknown` |
| **M4 — composition** | Registry + `viking apply/search/schema`, `workflow.compose`, draft gate | The entry agent composes a 3-node workflow from existing nodes; a new draft node triggers approval |
| **M5 — Octopus door** | CLI polish (`--json`, `--dry-run`, idempotent), docs | An Octopus agent defines and promotes a Domain Agent end to end through the CLI |

---

*References:* `Viking - Open Source Architecture` (OB-V, 2026-11-19) · `Octopus - 脑暴 Ideas` Idea 3 (closed by the Viking-CLI decision).
