# Headless Runtime

## Purpose

The headless runtime is the application-facing execution foundation for
OpenMontage. It accepts normalized production requests from n8n and other
workflow clients without requiring an interactive coding-assistant session.

The runtime preserves OpenMontage's existing creative operating model:
pipeline manifests, stage-director skills, tool contracts, artifact schemas,
and checkpoint governance remain the production source of truth.

## Implemented

- Strict, versionable ProductionRequest, job, stage, and execution-plan contracts.
- Safe job and project identifiers (path separators are rejected).
- Translation of existing YAML pipeline manifests into typed execution plans.
- Reuse of lib.checkpoint.init_project for canonical project workspaces.
- Atomic JSON development persistence and a PostgreSQL production JobStore adapter.
- Transactional outbox events written atomically with PostgreSQL job creation.
- Atomic PostgreSQL queue claims with worker leases, retries, and recovery.
- Job lookup and listing.
- Sequential stage orchestration through an injected StageExecutor adapter.
- AgentStageExecutor skill loading and manifest-scoped tool exposure for a future model backend.
- Manifest-declared required input and output artifact checks.
- Persisted per-stage attempt counters and failure classification in failed checkpoints.
- Bounded retries for transient model-provider network failures, HTTP 429, and HTTP 5xx responses; permanent 4xx errors fail immediately. Tool execution is not automatically retried.
- Canonical checkpoint writes, job-specific checkpoint recovery, and persisted lifecycle transitions.
- Manifest approval gates, optional human review for every stage, and durable asynchronous approval/rejection commands.
- Durable cooperative cancellation commands, lease recovery, and completion-race protection.

## Stage executor adapter

The engine deliberately separates orchestration from the model/provider
implementation. AgentStageExecutor loads the stage's declared Markdown skill,
resolves only the tools listed by that stage in its pipeline manifest, and
passes both to an injected AgentBackend. The backend receives a StageContext
containing the job request, current stage, project directory, user input,
prior artifacts, and pipeline manifest. It returns a StageResult containing
artifacts, summary, and metadata.

This keeps the runtime compatible with different model vendors and
agent frameworks. The backend is an explicit dependency: no fake/default
agent is silently substituted. The backend must still validate tool-call
arguments against each tool's input_schema and return schema-valid artifacts.

## Concrete AI backend

`OpenAICompatibleAgentBackend` implements the agent inference/tool loop using
the OpenAI-compatible Chat Completions API. It can target OpenRouter, another
compatible hosted endpoint, or a local compatible server. The default base
URL is OpenRouter; the API key and model are always explicit configuration.

Configure these environment variables in the worker environment (never commit
secrets):

- `OPENMONTAGE_AGENT_API_KEY` — provider API key or local endpoint token.
- `OPENMONTAGE_AGENT_MODEL` — exact model identifier supported by that endpoint.
- `OPENMONTAGE_AGENT_BASE_URL` — optional; defaults to
  `https://openrouter.ai/api/v1`.

Example wiring:

    from runtime import (
        AgentStageExecutor,
        HeadlessRuntime,
        OpenAICompatibleAgentBackend,
        StageExecutionEngine,
    )

    backend = OpenAICompatibleAgentBackend()
    executor = AgentStageExecutor(backend)
    engine = StageExecutionEngine(HeadlessRuntime(), executor)

The backend executes only tool functions passed by `AgentStageExecutor`,
validates model arguments against each tool's JSON schema, enforces a bounded
tool-call/turn count, and validates every returned artifact against the
canonical `schemas/artifacts/*.schema.json` contract. It fails closed on
unauthorized tools, malformed arguments, missing artifacts, and schema errors.
The current adapter uses non-streaming chat completions; provider-specific
features are intentionally not required. Provider inference retries default to
two retries with exponential backoff. Each stage also has a 900-second
cooperative execution budget by default (configurable with max_stage_seconds);
the backend checks the deadline between model turns and after tool calls, and
passes the remaining time to provider requests. A synchronous tool already in
progress cannot be forcibly interrupted by this in-process adapter. Retries
apply only to inference requests
(network failures, HTTP 429, and HTTP 5xx), never to tool execution; this avoids
repeating potentially non-idempotent external actions. Set max_retries=0 to
disable retries when constructing the backend. Each stage attempt is persisted
before execution and recorded in its checkpoint metadata for audit/recovery.

## Approval rules

A stage is gated when its manifest sets human_approval_default to true.
The request's approval_mode "human_review" adds a gate to every stage.
approval_mode "automatic" does not override a gate declared by the pipeline
manifest. Approval writes the canonical completed checkpoint with
human_approved=true; rejection fails the job.

## Local development usage

    from runtime import HeadlessRuntime, ProductionRequest
    from runtime import StageExecutionEngine, StageResult

    class ExampleExecutor:
        def execute(self, context):
            artifacts = build_schema_valid_artifacts(context)
            return StageResult(
                artifacts=artifacts,
                summary="Research stage complete",
            )

    runtime = HeadlessRuntime()
    job = runtime.submit(
        ProductionRequest(
            project_id="campaign-2026-001",
            pipeline_type="animated-explainer",
            title="AI agents explained",
            input={"topic": "How AI agents work", "duration_seconds": 60},
            mode="full_auto",
            approval_mode="human_review",
        )
    )
    engine = StageExecutionEngine(runtime, ExampleExecutor())
    job = engine.run_job(job.job_id)

Submission prepares and persists a queued job; it does not start execution.
Production execution begins in a queue worker. Local development may invoke
run_job directly.

## Deliberate limitations and next milestones

This is an orchestration harness with a concrete OpenAI-compatible model
backend and a skill/tool-restricted agent adapter. Provider credentials and
model configuration must be supplied by the worker environment. The current
JSON store is for development and single-process use; it is not safe for
multiple distributed workers.

Remaining milestones:

1. Add end-to-end pipeline tests that produce and render a real short video.
2. Add production deployment, media storage, and real n8n integration verification.

This milestone does not yet run the full OpenMontage creative pipeline
end-to-end or render a video.

## PostgreSQL-backed job queue and workers

PostgresJobQueue stores queue state in Neon/PostgreSQL; no Redis or separate
queue service is required. Job payloads and execution history remain in
openmontage_jobs, while openmontage_job_queue stores only job IDs, status,
availability, attempt counts, lease expiry, and a per-claim fencing token.

PostgresJobStore.create(job) inserts the job record, its ready queue row,
and the initial webhook event in one PostgreSQL transaction. A failed insert
rolls the entire transaction back. Multiple workers claim jobs concurrently
with FOR UPDATE SKIP LOCKED; leases are renewed by heartbeat. A stale worker
cannot acknowledge, retry, or renew a newer worker's claim because every
mutation is fenced by the claim's UUID token. Expired leases are recovered;
exhausted attempts move to dead. Queue delivery is at-least-once, so stage
checkpoints and tools must remain idempotent.

Run the schema migrations before starting the API or worker processes:

    from runtime import PostgresJobStore
    store = PostgresJobStore()
    store.initialize()

The execution worker is started with:

    python -m runtime.execution_worker

Run multiple copies of that process to add worker concurrency. The API writes
to the same PostgreSQL queue transactionally; there is no intermediate queue
dispatcher process and no Redis credentials or environment variables.

The legacy openmontage_outbox table and its store methods remain in the
schema for compatibility with databases created by earlier runtime versions,
but new job submissions no longer write dispatch events to it. The separate
openmontage_webhook_outbox remains active for reliable n8n callbacks.

## PostgreSQL persistence and transactional outbox

`PostgresJobStore` is the production multi-process JobStore adapter. Configure
`OPENMONTAGE_DATABASE_URL` with a dedicated PostgreSQL connection string (for
example, a dedicated Neon database/branch for this application). The driver is
`psycopg` 3 and is declared in `requirements.txt`. Never reuse the database or
credentials of another project.

Run the idempotent schema migration before starting API or worker processes:

    from runtime import PostgresJobStore

    store = PostgresJobStore()
    store.initialize()

The migrations create `openmontage_jobs`, `openmontage_job_queue`, and
`openmontage_webhook_outbox`. A call to `store.create(job)` inserts the complete
versioned job record, its ready queue row, and its `job.queued` webhook event
in the **same PostgreSQL transaction**. If any insert fails, all roll back.
Job updates use optimistic revision checks so a stale worker cannot silently
overwrite a newer persisted revision.

The original openmontage_outbox dispatch mechanism is retained only for
backward compatibility with earlier schema versions. New submissions use the
PostgreSQL-backed queue described above, and no Redis service is required.
JsonJobStore remains available for local development only; use
PostgresJobStore for shared API/worker deployments.


## Per-job execution budgets and usage accounting

Every ProductionRequest accepts an optional budget object. Defaults are
100 model calls, 500,000 estimated/reported input tokens, 100,000
estimated/reported output tokens, and two hours from the first worker execution start. Callers may
override these ceilings with max_model_calls, max_input_tokens,
max_output_tokens, and max_runtime_seconds. max_cost_usd is optional.

The OpenAI-compatible backend checks model-call, input-token, and output-token
ceilings before each request, sends a bounded max_tokens, and reconciles
provider usage when returned. When token usage is omitted, prompt/response
sizes are conservatively estimated and stored separately from provider-reported
token counts. Usage is persisted in JobRecord.usage, including per-model
breakdowns, reported cost, and calls whose cost was not reported.

max_cost_usd is enforced against provider-reported model-inference cost only.
Cost is only known after a provider response, so the final inference call can
exceed the configured cap before the backend can stop the job. If a provider
does not return a cost for a call, a job that requested a cost cap stops rather
than continuing with unverifiable spend. This is not a full
production-cost ceiling: image/video generation, TTS, storage, and other tool
costs are not yet aggregated into this runtime budget. Those tools retain
their existing OpenMontage cost tracking and need a separate integration before
a job-wide media-production cost guarantee can be claimed. No token-price
catalog or guessed provider pricing is used.

## Authenticated HTTP API

runtime.api.create_app() exposes a small versioned API for n8n and other
workflow clients. It uses Bearer API-key authentication and requires the
OPENMONTAGE_API_KEY environment variable to contain at least 32 characters.
There is no anonymous or query-string authentication path. API documentation
routes are disabled by default.

Production uses PostgresJobStore; apply the migration before starting the
API. The API does not silently initialize or migrate a production database:

    python -c "from runtime import PostgresJobStore; PostgresJobStore().initialize()"
    uvicorn runtime.api:create_app --factory --host 0.0.0.0 --port 8000

Required API environment:

- OPENMONTAGE_API_KEY — a high-entropy secret of at least 32 characters.
- OPENMONTAGE_DATABASE_URL — the dedicated OpenMontage PostgreSQL DSN.

### Endpoints

All /v1/* endpoints require Authorization: Bearer <OPENMONTAGE_API_KEY>.

| Method | Path | Purpose |
| --- | --- | --- |
| POST | /v1/jobs | Submit a production request |
| GET | /v1/jobs | List the latest jobs (limit 1–100) |
| GET | /v1/jobs/{job_id} | Retrieve complete job state |
| GET | /v1/jobs/{job_id}/result | Retrieve result, usage, status, and error |
| POST | /v1/jobs/{job_id}/approval | Queue an approval or rejection command (202) |
| POST | /v1/jobs/{job_id}/cancel | Queue a cooperative cancellation command (202) |

GET /health is intentionally public and returns only a static liveness
response; it does not reveal database, queue, or provider health.

### Submission and idempotency

Every submission must include an Idempotency-Key header (1–200 characters).
The API derives a stable internal job ID from that key. Repeating the same key
with the same normalized request returns the original job and the
Idempotency-Replayed: true response header. Reusing a key with a different
request returns HTTP 409. PostgreSQL uniqueness handles concurrent submissions
that race on the same key. Request bodies are limited to 2 MiB.

Example n8n HTTP Request node:

- Method: POST
- URL: https://<your-api-host>/v1/jobs
- Headers:
  - Authorization: Bearer <API key stored in n8n credentials>
  - Idempotency-Key: {{$execution.id}}
  - Content-Type: application/json
- Body: a JSON ProductionRequest (project_id, pipeline_type, title, input,
  mode, approval_mode, metadata, and optional budget).

Use GET /v1/jobs/{job_id} to poll status. A queued job is not evidence that a
worker has started it. Fetch /result when terminal or when the workflow
needs current partial result/usage information.

### Approval and cancellation

The API accepts approval decisions as durable commands. Send
{"approved": true, "note": "Looks good"} or
{"approved": false, "note": "Needs revision"} to the approval endpoint.
It returns HTTP 202 with a command ID; it does not run the stage or resume
the pipeline inside the API request. An execution worker claims the command,
updates the checkpoint, and continues or rejects the job.

Cancellation uses POST /v1/jobs/{job_id}/cancel with an optional JSON body
such as {"note": "Stop this production"}. It also returns HTTP 202. The
worker checks for cancellation before and after each stage and immediately
before final completion. A synchronous tool already in progress cannot be
forcibly interrupted; cancellation takes effect when that tool returns.
A pending cancellation is checked transactionally before a job can be saved
as completed, preventing a late completion from silently winning the race.

Commands are persisted in openmontage_job_commands, claimed with PostgreSQL
leases and lock tokens, and recovered after worker crashes. Only one
uncompleted control command per job is accepted at a time. The queue
acknowledgement reopens a job if a command arrived while its previous worker
attempt was finishing, closing the approval-at-acknowledgement race.

## Signed progress and completion webhooks

Every durable job creation and meaningful state transition writes a webhook
event in the same PostgreSQL transaction as the job record. Usage-only
revisions do not create webhook traffic. Events include job ID, project ID,
status, revision, current stage, stage statuses, result, usage totals, and
error when present.

The webhook outbox is independent of queue state. This prevents webhook
delivery from interfering with worker queue delivery. Its leases use
PostgreSQL row locking and SKIP LOCKED, and acknowledgements/retries are
guarded by a per-claim lock token. Event types are job.queued, job.started,
job.progress, job.awaiting_approval, job.completed, job.failed, and
job.cancelled.

### Configuration

Configure these values in the dedicated webhook-delivery worker environment:

- OPENMONTAGE_WEBHOOK_URL — HTTPS n8n Webhook URL. HTTP destinations and
  redirects are not followed.
- OPENMONTAGE_WEBHOOK_SECRET — random secret with at least 32 characters.
  Store it as an n8n credential too; never put it in a workflow export.
- Optional OPENMONTAGE_WEBHOOK_POLL_SECONDS — polling interval, default 2.

The new webhook table is defined in runtime/migrations/0002_webhook_outbox.sql.
Apply migrations with PostgresJobStore.initialize() (which now applies all
ordered SQL migrations) before deploying code that writes webhook events.
Then run the independent delivery process:

    python -m runtime.webhook_worker

Run one or more instances; PostgreSQL leases coordinate concurrent workers.
The worker retries delivery with capped exponential backoff and moves events
to a dead-letter state after 12 failed attempts by default. The database keeps
the last error for operational inspection. The worker intentionally avoids
logging request bodies, signatures, webhook URLs, or secrets.

### Signature contract

The dispatcher sends the exact JSON bytes it signs. Headers:

- X-OpenMontage-Event-Id — stable event ID; use it to deduplicate deliveries.
- X-OpenMontage-Event — event type, e.g. job.completed.
- X-OpenMontage-Timestamp — Unix timestamp in seconds.
- X-OpenMontage-Signature — t=<timestamp>,v1=<hex HMAC-SHA256>.

The signature is HMAC-SHA256 over the UTF-8 bytes of
<timestamp>.<raw-request-body>. Receivers must verify against the raw body
before parsing JSON and reject timestamps more than five minutes from their
current time. Delivery is at-least-once: receivers must persist event IDs and
ignore duplicates. A successful HTTP 2xx response acknowledges the event;
non-2xx responses, timeouts, and network errors are retried.

Suggested n8n flow: Webhook trigger -> signature verification Code node ->
deduplicate by X-OpenMontage-Event-Id in durable storage -> route on
X-OpenMontage-Event -> continue the relevant workflow. Do not treat webhook
arrival order as a guarantee; compare the job revision field and ignore
older revisions if events arrive out of order.

### Operational visibility and safe smoke testing

The webhook worker emits batch counts (claimed, delivered, retried, and dead-lettered)
and startup/shutdown messages. On unexpected iteration failures it logs only the
exception class, not exception text, request bodies, destination URLs, signatures,
or credentials. Set `OPENMONTAGE_LOG_LEVEL` to adjust verbosity. Missing database
or webhook configuration fails at startup rather than silently running without
notifications.

Before connecting n8n, validate delivery against a controlled HTTPS receiver and
verify the signature over the raw request bytes. Confirm that a 2xx response is
acknowledged, a non-2xx response is retried, and duplicate event IDs are handled
idempotently by the receiver. Do not disable TLS verification for this test.


## Production process entrypoints

The runtime is operated as three independent long-running processes. Keep them
on a trusted private network; expose only the API through a TLS-terminating
reverse proxy. Each process reads the same dedicated OpenMontage database and
its own required credentials from the deployment secret manager.

1. **API:** `uvicorn runtime.api:create_app --factory --host 0.0.0.0 --port 8000`
2. **Execution worker:** `python -m runtime.execution_worker`
3. **Webhook delivery:** `python -m runtime.webhook_worker`

Apply migrations as a separate release task before starting or upgrading any
process:

    python -c "from runtime import PostgresJobStore; PostgresJobStore().initialize()"

The API does not automatically run migrations. The execution and webhook
workers also do not run DDL at startup; they fail visibly if the schema or
credentials are unavailable. This keeps schema changes explicit and avoids
concurrent startup migrations when several worker replicas launch together.

### Process environment

| Variable | API | Execution worker | Webhook worker |
| --- | --- | --- | --- |
| `OPENMONTAGE_DATABASE_URL` | required | required | required |
| `OPENMONTAGE_API_KEY` | required | — | — |
| `OPENMONTAGE_AGENT_API_KEY` | — | required before model work | — |
| `OPENMONTAGE_AGENT_MODEL` | — | required before model work | — |
| `OPENMONTAGE_AGENT_BASE_URL` | optional | optional | — |
| `OPENMONTAGE_WEBHOOK_URL` | — | — | required |
| `OPENMONTAGE_WEBHOOK_SECRET` | — | — | required |
| `OPENMONTAGE_WORKER_POLL_SECONDS` | — | optional | — |
| `OPENMONTAGE_WORKER_LEASE_SECONDS` | — | optional | — |
| `OPENMONTAGE_WORKER_MAX_ATTEMPTS` | — | optional | — |
| `OPENMONTAGE_WORKER_RETRY_SECONDS` | — | optional | — |
| `OPENMONTAGE_WEBHOOK_POLL_SECONDS` | — | — | optional |
| `OPENMONTAGE_LOG_LEVEL` | optional | optional | optional |

The execution worker can start without contacting the model provider, but a
job that reaches an AI-backed stage will fail closed until its API key and
model are configured. Keep the database DSN, model API key,
API bearer key, and webhook signing secret in the host's secret manager; never
put them in images, source control, n8n workflow exports, or logs.

### Release and startup order

1. Provision the dedicated Neon database for OpenMontage; no Redis service is required.
2. Install the project runtime dependencies and configure secrets on the
   private service hosts.
3. Run the migration command once as a release task and verify it exits zero.
4. Start one or more execution workers; start the webhook worker
   when an HTTPS n8n receiver and signing secret are configured.
5. Start the API behind HTTPS and submit a low-risk test request only after
   provider credentials and a test pipeline are ready.
6. Monitor process restarts, queue dead letters, PostgreSQL queue backlog,
   webhook retries/dead letters, and job terminal states.

Run at least one execution worker. Additional execution workers can be
added horizontally; PostgreSQL optimistic revisions, token-fenced queue
leases, and leased control commands coordinate concurrent processing.

These entrypoints provide runnable process wiring, not a deployment. No cloud host, provider credential, webhook destination, or live video render
is provisioned by this change.
