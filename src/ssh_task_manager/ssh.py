from __future__ import annotations

import asyncio
import time
from typing import Optional

import asyncssh

from .config import NodeConfig

# Recreate connections older than this (seconds)
_MAX_CONN_AGE = 600  # 10 minutes


class SSHPool:
    """Async SSH connection pool. One connection per (host, port, user), with TTL."""

    def __init__(self, default_key: Optional[str] = None):
        self._connections: dict[str, asyncssh.SSHClientConnection] = {}
        self._conn_created: dict[str, float] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._global_lock = asyncio.Lock()
        self._default_key = default_key

    def _conn_key(self, node: NodeConfig) -> str:
        return f"{node.user}@{node.host}:{node.port}"

    async def _get_lock(self, key: str) -> asyncio.Lock:
        async with self._global_lock:
            if key not in self._locks:
                self._locks[key] = asyncio.Lock()
            return self._locks[key]

    async def _connect(self, node: NodeConfig) -> asyncssh.SSHClientConnection:
        kwargs: dict = dict(
            host=node.host,
            port=node.port,
            username=node.user,
            known_hosts=None,
            keepalive_interval=30,
            keepalive_count_max=3,
            connect_timeout=10,
        )
        key_path = node.key or self._default_key
        if key_path:
            kwargs["client_keys"] = [key_path]
            kwargs["agent_path"] = None  # IdentitiesOnly=yes: don't use ssh-agent
        return await asyncssh.connect(**kwargs)

    def _close_conn(self, key: str) -> None:
        """Remove and close a connection by key. Cancels keepalive and closes transport."""
        conn = self._connections.pop(key, None)
        self._conn_created.pop(key, None)
        if conn is not None and not conn.is_closed:
            conn.close()

    async def get(self, node: NodeConfig) -> asyncssh.SSHClientConnection:
        key = self._conn_key(node)
        lock = await self._get_lock(key)
        async with lock:
            conn = self._connections.get(key)
            if conn is not None:
                age = time.monotonic() - self._conn_created.get(key, 0)
                if conn.is_closed or age > _MAX_CONN_AGE:
                    self._close_conn(key)
                    conn = None
            if conn is not None:
                return conn
            conn = await self._connect(node)
            self._connections[key] = conn
            self._conn_created[key] = time.monotonic()
            return conn

    async def run(
        self,
        node: NodeConfig,
        command: str,
        timeout: Optional[float] = None,
        check: bool = False,
    ) -> asyncssh.SSHCompletedProcess:
        """Run a command with retry-once on stale connection."""
        try:
            conn = await self.get(node)
            return await conn.run(command, timeout=timeout, check=check)
        except (
            asyncssh.ConnectionLost,
            asyncssh.ChannelOpenError,
            asyncssh.DisconnectError,
            OSError,
            asyncssh.Error,
        ):
            key = self._conn_key(node)
            self._close_conn(key)
            conn = await self.get(node)
            return await conn.run(command, timeout=timeout, check=check)

    async def is_reachable(self, node: NodeConfig) -> bool:
        try:
            await self.get(node)
            return True
        except Exception:
            return False

    async def close_all(self):
        for key in list(self._connections):
            self._close_conn(key)
        self._locks.clear()
