# Headless Runtime — Milestone 1

## Purpose

The headless runtime is the application-facing execution foundation for
OpenMontage. It accepts normalized production requests from n8n and other
workflow clients without requiring an interactive Claude Code, Cursor, or
other coding-assistant session.

The runtime preserves OpenMontage's existing creative operating model:
pipeline manifests, stage-director skills, tool contracts, artifact schemas,
and checkpoint governance remain the production source of truth.

## Implemented in this milestone

- A strict, versionable ProductionRequest contract.
- Safe job and project identifiers (path separators are rejected).
- Translation of existing YAML pipeline manifests into typed execution plans.
- Reuse of lib.checkpoint.init_project for canonical project workspaces.
- Durable job records with atomic JSON file replacement.
- Job lookup and listing.
- A storage protocol so PostgreSQL can replace the local JSON adapter without
  changing the runtime service.

## Not implemented yet

This milestone does not run creative stages, call an LLM, enqueue distributed
work, or expose an HTTP API. Those are separate layers and must not be
represented as available until implemented and tested.

The next milestones are:

1. Add a pluggable StageExecutor contract that loads the manifest's stage
   director skill and supplies only declared tools to an agent backend.
2. Add resumable stage transitions, artifact validation, checkpoint writes,
   approval gates, and cancellation.
3. Add a transactional PostgreSQL job store and Redis-backed worker queue.
4. Expose the runtime through authenticated, versioned API endpoints.
5. Add signed completion/progress webhooks for n8n.

## Current storage adapter

JsonJobStore is a local development adapter. It uses atomic file replacement
and an in-process lock, but it is not a distributed queue and does not provide
cross-process transaction isolation. Do not run multiple production workers
against it. The production adapter will use PostgreSQL for durable state and
a separate queue for dispatch.

## Usage

    from runtime import HeadlessRuntime, ProductionRequest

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

    print(job.job_id, job.status.value)

Submission prepares and persists a job as queued; it does not start rendering.
