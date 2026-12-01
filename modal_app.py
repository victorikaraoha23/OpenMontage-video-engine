"""Modal deployment entrypoint for the OpenMontage headless runtime.

Deploy with: modal deploy modal_app.py
The Modal account, named Secret, and Volume must be configured first; this
module never reads a local .env file or embeds credentials in the image.
"""
from __future__ import annotations

import logging
import os

import modal

APP_NAME = "openmontage-video-engine"
SECRET_NAME = "openmontage-runtime"
VOLUME_NAME = "openmontage-projects"
PROJECTS_MOUNT = "/mnt/openmontage-projects"

# Node 22 is required by remotion-composer/package.json. FFmpeg is installed
# in the image; Remotion's Chromium is provisioned during image construction.
image = (
    modal.Image.from_registry("node:22-bookworm-slim", add_python="3.11")
    .apt_install(
        "ffmpeg", "ca-certificates", "fontconfig", "fonts-liberation",
        "fonts-noto-color-emoji", "libnss3", "libatk1.0-0", "libatk-bridge2.0-0",
        "libx11-xcb1", "libxcomposite1", "libxdamage1", "libxfixes3",
        "libxrandr2", "libgbm1", "libasound2", "libpangocairo-1.0-0",
        "libpango-1.0-0", "libcups2", "libxshmfence1", "libxkbcommon0",
    )
    .pip_install_from_requirements("requirements.txt")
    .add_local_dir(
        ".",
        remote_path="/opt/openmontage",
        copy=True,
        ignore=[
            ".git",
            ".env",
            ".env.*",
            ".venv",
            "__pycache__",
            ".pytest_cache",
            "node_modules",
            "remotion-composer/node_modules",
            "projects",
        ],
    )
    .run_commands(
        "npm ci --prefix /opt/openmontage/remotion-composer",
        "cd /opt/openmontage/remotion-composer && npx remotion browser ensure",
    )
    .env(
        {
            "PYTHONPATH": "/opt/openmontage",
            "OPENMONTAGE_PROJECTS_DIR": PROJECTS_MOUNT,
            "PYTHONUNBUFFERED": "1",
        }
    )
)

runtime_secret = modal.Secret.from_name(SECRET_NAME)
projects_volume = modal.Volume.from_name(VOLUME_NAME, create_if_missing=True)
app = modal.App(APP_NAME)


@app.function(
    image=image,
    secrets=[runtime_secret],
    volumes={PROJECTS_MOUNT: projects_volume},
    min_containers=0,
    max_containers=5,
    scaledown_window=60,
    timeout=900,
)
@modal.asgi_app()
def api():
    """Expose the existing authenticated FastAPI application over HTTPS."""
    from runtime.api import create_app

    def after_submission(_job_record):
        # The initial project marker/checkpoint is written by HeadlessRuntime.
        # Commit it before a worker container can claim and read the job.
        projects_volume.commit()
        drain_job_queue.spawn()

    return create_app(on_job_submitted=after_submission)


@app.function(
    image=image,
    secrets=[runtime_secret],
    volumes={PROJECTS_MOUNT: projects_volume},
    schedule=modal.Period(seconds=15),
    max_containers=1,
    timeout=3600,
    scaledown_window=30,
)
def drain_job_queue() -> dict[str, int]:
    """Drain a bounded batch from Neon; leases make overlapping runs safe."""
    from runtime.execution_worker import build_worker

    worker = build_worker()
    completed = 0
    for _ in range(int(os.environ.get("OPENMONTAGE_MODAL_MAX_JOBS_PER_TICK", "4"))):
        job_id = worker.run_once()
        if job_id is None:
            break
        # Persist project checkpoints, generated assets and renders before the
        # next container reads the shared project tree.
        projects_volume.commit()
        completed += 1
    logging.getLogger("openmontage.modal").info(
        "Queue tick finished; jobs_claimed=%d", completed
    )
    return {"jobs_claimed": completed}


@app.function(
    image=image,
    secrets=[runtime_secret],
    volumes={PROJECTS_MOUNT: projects_volume},
    schedule=modal.Period(seconds=15),
    max_containers=1,
    timeout=300,
    scaledown_window=30,
)
def deliver_webhooks() -> dict[str, int]:
    """Deliver a bounded batch of signed lifecycle events from Neon."""
    from runtime.postgres_store import PostgresJobStore
    from runtime.webhooks import WebhookDispatcher

    store = PostgresJobStore()
    dispatcher = WebhookDispatcher(store)
    report = dispatcher.dispatch_once(limit=25)
    logging.getLogger("openmontage.modal").info(
        "Webhook tick finished; claimed=%d delivered=%d retried=%d dead_lettered=%d",
        report["claimed"], report["delivered"], report["retried"],
        report["dead_lettered"],
    )
    return report
