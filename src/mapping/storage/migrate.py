import logging
from pathlib import Path

import psycopg

log = logging.getLogger(__name__)


def migration_dir() -> Path:
    packaged = Path(__file__).resolve().parents[3] / "migrations"
    local = Path.cwd() / "migrations"
    if packaged.exists():
        return packaged
    return local


def statements(sql: str) -> list[str]:
    parts: list[str] = []
    buffer: list[str] = []
    for line in sql.splitlines():
        if line.strip().startswith("--"):
            continue
        buffer.append(line)
        if line.strip().endswith(";"):
            statement = "\n".join(buffer).strip()
            if statement:
                parts.append(statement)
            buffer = []
    tail = "\n".join(buffer).strip()
    if tail:
        parts.append(tail)
    return parts


async def apply_migrations(database_url: str) -> None:
    directory = migration_dir()
    async with await psycopg.AsyncConnection.connect(database_url) as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        await conn.commit()
        rows = await (await conn.execute("SELECT version FROM schema_migrations")).fetchall()
        applied = {row[0] for row in rows}
        await conn.rollback()
        for path in sorted(directory.glob("*.sql")):
            if path.name in applied:
                continue
            log.info("applying %s", path.name)
            try:
                for statement in statements(path.read_text()):
                    await conn.execute(statement)
                await conn.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s)",
                    (path.name,),
                )
                await conn.commit()
            except Exception:
                await conn.rollback()
                raise
            log.info("applied %s", path.name)
