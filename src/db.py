from __future__ import annotations

import re
from collections.abc import Sequence
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from psycopg.rows import dict_row

Record = dict[str, Any]

_PG_ARG_RE = re.compile(r"\$(\d+)")


def _prepare_query(query: str, args: Sequence[Any]) -> tuple[str, tuple[Any, ...]]:
    if not args:
        return query, ()

    ordered: list[Any] = []

    def _replace(match: re.Match[str]) -> str:
        idx = int(match.group(1)) - 1
        if idx < 0 or idx >= len(args):
            raise IndexError(f"SQL placeholder index out of range: ${idx + 1}")
        ordered.append(args[idx])
        return "%s"

    sql = _PG_ARG_RE.sub(_replace, query)
    return sql, tuple(ordered)


class AsyncConnection:
    def __init__(self, conn: Any) -> None:
        self._conn = conn

    async def execute(self, query: str, *args: Any) -> str:
        sql, params = _prepare_query(query, args)
        async with self._conn.cursor() as cur:
            await cur.execute(sql, params)
            return cur.statusmessage

    async def fetch(self, query: str, *args: Any) -> list[Record]:
        sql, params = _prepare_query(query, args)
        async with self._conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()
        return [dict(row) for row in rows]

    async def fetchrow(self, query: str, *args: Any) -> Record | None:
        sql, params = _prepare_query(query, args)
        async with self._conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def fetchval(self, query: str, *args: Any) -> Any:
        sql, params = _prepare_query(query, args)
        async with self._conn.cursor() as cur:
            await cur.execute(sql, params)
            row = await cur.fetchone()
        return row[0] if row is not None else None

    def transaction(self) -> Any:
        return self._conn.transaction()


class Pool:
    def __init__(self, dsn: str, *, min_size: int = 1, max_size: int = 10) -> None:
        self._dsn = dsn
        self._min_size = min_size
        self._max_size = max_size

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    @asynccontextmanager
    async def acquire(self) -> Any:
        async with await psycopg.AsyncConnection.connect(self._dsn) as conn:
            yield AsyncConnection(conn)


async def create_pool(dsn: str, *, min_size: int = 1, max_size: int = 10) -> Pool:
    pool = Pool(dsn, min_size=min_size, max_size=max_size)
    await pool.open()
    return pool
