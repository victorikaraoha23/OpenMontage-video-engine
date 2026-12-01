# Modal cloud deployment

## Decision

Modal hosts the OpenMontage compute plane. Neon PostgreSQL remains the durable
system of record for jobs, queue leases, commands, approvals and webhook
outbox events. The API writes only to Neon. Project files live on a dedicated
Modal Volume accessed exclusively by the serialized execution worker. No Redis
or Upstash database is used.

## Services

| Modal function | Responsibility | Scaling |
|---|---|---|
| `api` | Existing authenticated FastAPI `/v1/*` API; writes job state to Neon only | Scale to zero; up to 5 containers |
| `drain_job_queue` | Claim and execute queued jobs from Neon | Scheduled every 15 seconds; one container; bounded batch |
| `deliver_webhooks` | Deliver signed webhook outbox events | Scheduled every 15 seconds; one container; bounded batch |

The queue remains authoritative in Neon. PostgreSQL `SKIP LOCKED`, lease
heartbeats and UUID fencing protect against overlapping scheduled invocations
and interrupted Modal containers. A worker invocation drains at most four jobs;
long-running jobs keep their queue lease renewed by the existing worker.

## Storage model

`OPENMONTAGE_PROJECTS_DIR` points at `/mnt/openmontage-projects`, backed by the
`openmontage-projects` Modal Volume. Only the execution worker mounts this Volume.
The API defers workspace creation until a worker claims the job, so API requests
never write to the Volume while a render is running. Checkpoints, project assets
and intermediate/final render files remain filesystem-based.
Do not treat a container's writable layer as durable storage. Volume-backed
render output is durable across container restarts, but it is not yet a
customer-facing media-delivery system. A later media-storage step should add
private object storage and expiring download URLs before exposing large MP4s
through the API.

## Runtime image

The image uses Python 3.11 and Node 22, matching `.python-version` and the
Remotion composer engine constraint. It installs FFmpeg, Python requirements,
Remotion npm dependencies and the Remotion-managed Chromium browser. The local
`.env`, Git metadata, local `projects/`, Python caches and `node_modules` are
excluded from the image build context.

## Modal resources to configure

Create a Modal Secret named `openmontage-runtime` with these keys:

- `OPENMONTAGE_DATABASE_URL` — dedicated Neon `openmontage` database URL
- `OPENMONTAGE_API_KEY` — random API bearer key, at least 32 characters
- `OPENMONTAGE_AGENT_API_KEY` — provider key, when AI stages are enabled
- `OPENMONTAGE_AGENT_MODEL` — explicitly selected OpenAI-compatible model
- `OPENMONTAGE_AGENT_BASE_URL` — optional; defaults to OpenRouter
- `OPENMONTAGE_WEBHOOK_URL` — HTTPS n8n webhook URL
- `OPENMONTAGE_WEBHOOK_SECRET` — webhook signing secret, at least 32 characters

Create/retain the Modal Volume named `openmontage-projects`. The deployment
entrypoint references it with `create_if_missing=True` for first deployment.

Never put credentials in `modal_app.py`, Docker/image layers, GitHub, or the
repository `.env.example`. Configure them only in Modal Secrets. The Neon URL
must be the dedicated OpenMontage database, not another project's database.

## Deployment workflow

1. Install the Modal CLI/SDK and authenticate the intended Modal workspace.
2. Create the Secret and Volume above.
3. From the repository root on `update-dev`, run `modal serve modal_app.py` for
   a temporary smoke test.
4. Verify `/health`, API bearer authentication, and `POST /v1/jobs` using a
   harmless test pipeline only after the user approves inserting test data.
5. Deploy persistently with `modal deploy modal_app.py` only after image build,
   storage, webhook and worker tests pass.
6. Configure n8n to call the deployed API URL with `Authorization: Bearer ...`
   and an `Idempotency-Key` header.

## Important operational caveats

- Modal is not yet authenticated or deployed by this repository change.
- No Modal Secret or Volume has been created by this change.
- The API health endpoint is liveness-only; add a separate readiness check for
  Neon connectivity before production traffic.
- Scheduled queue draining has a 15-second polling cadence. This is a deliberate
  cost-conscious first implementation; tune only after measuring latency and
  queue depth. Neon remains the recovery mechanism if a scheduled invocation is
  delayed or interrupted.
- Current artifact records may contain local filesystem paths. A durable media
  delivery contract (private object storage, retention, signed URLs) remains a
  required production milestone before n8n can consume MP4s reliably.
- The execution worker is deliberately capped at one Modal container because
  the project workspace is filesystem-oriented. Each worker invocation reloads
  the Volume before reading and commits after each processed job. The API and
  webhook dispatcher do not mount the Volume. Do not raise worker concurrency
  until project-level locking or per-job isolated workspaces and Volume commit
  behavior have been validated.
- CPU/GPU allocation should be selected per renderer/tool stage after the first
  real MP4 render and measured workload; do not reserve GPUs for every job.
