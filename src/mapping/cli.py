import argparse
import asyncio
import contextlib

import uvicorn

from mapping.config import get_settings
from mapping.logging import configure_logging


def api() -> None:
    configure_logging()
    settings = get_settings()
    from mapping.api.app import create_app

    uvicorn.run(create_app(settings), host=settings.http_host, port=settings.http_port)


def worker() -> None:
    configure_logging()
    from mapping.services.pipeline import run_worker

    asyncio.run(run_worker(get_settings()))


def migrate() -> None:
    configure_logging()
    from mapping.storage.migrate import apply_migrations

    asyncio.run(apply_migrations(get_settings().database_url))


def demo() -> None:
    configure_logging()
    from mapping.demo.runner import DemoFailed, run_demo

    parser = argparse.ArgumentParser(description="Run a scripted vehicle scenario against a live API")
    parser.add_argument("scenario", nargs="?", default="closure")
    parser.add_argument("--base-url", default=None)
    args = parser.parse_args()
    settings = get_settings()
    try:
        asyncio.run(run_demo(args.scenario, args.base_url or settings.public_url, settings.operator_token))
    except DemoFailed as exc:
        raise SystemExit(str(exc)) from exc


def dev() -> None:
    configure_logging()
    asyncio.run(_dev())


async def _dev() -> None:
    from mapping.api.app import create_app
    from mapping.services.pipeline import run_worker

    settings = get_settings()
    worker_task = asyncio.create_task(run_worker(settings))
    server = uvicorn.Server(
        uvicorn.Config(create_app(settings), host=settings.http_host, port=settings.http_port, log_level="info")
    )
    try:
        await server.serve()
    finally:
        worker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await worker_task
