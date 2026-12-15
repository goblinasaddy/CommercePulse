"""Idempotent PostgreSQL DDL script runner."""

from __future__ import annotations

import logging
from pathlib import Path

from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

logger = logging.getLogger(__name__)


def apply_ddl(engine: Engine, ddl_dir: Path) -> list[str]:
    """Execute all .sql files in `ddl_dir` in lexical order inside a transaction.

    Returns the list of executed script filenames.
    """
    if not ddl_dir.exists() or not ddl_dir.is_dir():
        raise FileNotFoundError(f"DDL directory does not exist: {ddl_dir}")

    sql_files = sorted(ddl_dir.glob("*.sql"))
    if not sql_files:
        raise FileNotFoundError(f"No .sql DDL files found in: {ddl_dir}")

    executed: list[str] = []
    logger.info("Applying %d DDL script(s) from %s", len(sql_files), ddl_dir)

    try:
        with engine.begin() as conn:
            raw_cur = conn.connection.cursor()
            for sql_file in sql_files:
                sql_text = sql_file.read_text(encoding="utf-8").strip()
                if not sql_text:
                    logger.warning("Skipping empty DDL file: %s", sql_file.name)
                    continue
                logger.debug("Executing DDL script: %s", sql_file.name)
                raw_cur.execute(sql_text)
                executed.append(sql_file.name)
    except SQLAlchemyError as exc:
        logger.error("DDL execution failed: %s", exc)
        raise

    logger.info("DDL setup completed (%s)", ", ".join(executed))
    return executed
