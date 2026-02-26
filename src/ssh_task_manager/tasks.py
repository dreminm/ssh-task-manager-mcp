from __future__ import annotations

import asyncio
import re
import secrets
import time
from dataclasses import dataclass, field
from typing import Optional

from .config import NodeConfig
from .ssh import SSHPool

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]|\x1b\].*?\x07|\x1b\[.*?[@-~]")
_SEP = "---SSH_TASK_SEP---"


def strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", text)


def clean_lines(raw: str, max_lines: int = 0) -> list[str]:
    lines = [strip_ansi(line.rstrip()) for line in raw.splitlines()]
    if max_lines > 0 and len(lines) > max_lines:
        return lines[-max_lines:]
    return lines


@dataclass
class TaskRecord:
    task_id: str
    node: NodeConfig
    pid: int
    command: str
    name: str
    started_at: float
    log_path: str
    exit_path: str
    last_line_seen: int = 0
    _cached_status: Optional[str] = field(default=None, repr=False)
    _cached_exit_code: Optional[int] = field(default=None, repr=False)


class TaskManager:
    def __init__(self, pool: SSHPool, log_dir: str = "/tmp/ssh_tasks"):
        self._pool = pool
        self._log_dir = log_dir
        self._tasks: dict[str, TaskRecord] = {}

    def _generate_task_id(self, node_name: str) -> str:
        ts_hex = format(int(time.time()), "x")
        rand = secrets.token_hex(2)
        return f"{node_name}_{ts_hex}_{rand}"

    async def start(
        self,
        node: NodeConfig,
        command: str,
        name: Optional[str] = None,
    ) -> TaskRecord:
        task_id = self._generate_task_id(node.name)
        log_path = f"{self._log_dir}/{task_id}.log"
        exit_path = f"{self._log_dir}/{task_id}.exit"

        # Escape single quotes in command for bash -c wrapper
        escaped_cmd = command.replace("'", "'\\''")
        start_cmd = (
            f"mkdir -p {self._log_dir} && "
            f"nohup bash -c '{escaped_cmd}; echo $? > {exit_path}' "
            f"> {log_path} 2>&1 & echo $!"
        )

        result = await self._pool.run(node, start_cmd, timeout=15)
        stdout = (result.stdout or "").strip()
        if not stdout.isdigit():
            raise RuntimeError(f"Failed to get PID: {stdout}")

        pid = int(stdout)
        task = TaskRecord(
            task_id=task_id,
            node=node,
            pid=pid,
            command=command,
            name=name or task_id,
            started_at=time.monotonic(),
            log_path=log_path,
            exit_path=exit_path,
        )
        self._tasks[task_id] = task
        return task

    async def status(self, task_id: str, tail_lines: int = 20) -> dict:
        task = self._get_task(task_id)

        if task._cached_status in ("completed", "failed"):
            tail_result = await self._pool.run(
                task.node,
                f"tail -n {tail_lines} {task.log_path} 2>/dev/null; echo '{_SEP}'; wc -l < {task.log_path} 2>/dev/null || echo 0",
                timeout=10,
            )
            tail_raw, total = self._parse_tail_and_count(tail_result.stdout or "")
            return {
                "task_id": task_id,
                "name": task.name,
                "status": task._cached_status,
                "elapsed_s": round(time.monotonic() - task.started_at, 1),
                "exit_code": task._cached_exit_code,
                "tail": clean_lines(tail_raw, tail_lines),
                "total_lines": total,
            }

        status_val, exit_code = await self._check_remote_status(task)
        result = await self._pool.run(
            task.node,
            f"tail -n {tail_lines} {task.log_path} 2>/dev/null; echo '{_SEP}'; wc -l < {task.log_path} 2>/dev/null || echo 0",
            timeout=10,
        )
        tail_raw, total = self._parse_tail_and_count(result.stdout or "")

        return {
            "task_id": task_id,
            "name": task.name,
            "status": status_val,
            "elapsed_s": round(time.monotonic() - task.started_at, 1),
            "exit_code": exit_code,
            "tail": clean_lines(tail_raw, tail_lines),
            "total_lines": total,
        }

    async def follow(
        self,
        task_id: str,
        timeout: float = 30.0,
        max_lines: int = 30,
    ) -> dict:
        task = self._get_task(task_id)
        start_time = time.monotonic()

        while True:
            total = await self._get_line_count(task)

            if total > task.last_line_seen:
                new_count = total - task.last_line_seen
                if new_count > max_lines:
                    lines_skipped = new_count - max_lines
                    result = await self._pool.run(
                        task.node,
                        f"tail -n {max_lines} {task.log_path} 2>/dev/null",
                        timeout=10,
                    )
                else:
                    lines_skipped = 0
                    start_line = task.last_line_seen + 1
                    end_line = total
                    result = await self._pool.run(
                        task.node,
                        f"sed -n '{start_line},{end_line}p' {task.log_path} 2>/dev/null",
                        timeout=10,
                    )

                task.last_line_seen = total
                new_lines = clean_lines(result.stdout or "", max_lines)
                status_val, _ = await self._check_remote_status(task)

                return {
                    "task_id": task_id,
                    "status": status_val,
                    "new_lines": new_lines,
                    "lines_skipped": lines_skipped,
                    "elapsed_s": round(time.monotonic() - task.started_at, 1),
                    "total_lines": total,
                }

            status_val, exit_code = await self._check_remote_status(task)
            if status_val != "running":
                # Task finished, return any remaining output
                remaining = total - task.last_line_seen
                new_lines: list[str] = []
                if remaining > 0:
                    result = await self._pool.run(
                        task.node,
                        f"tail -n {remaining} {task.log_path} 2>/dev/null",
                        timeout=10,
                    )
                    task.last_line_seen = total
                    new_lines = clean_lines(result.stdout or "", max_lines)

                return {
                    "task_id": task_id,
                    "status": status_val,
                    "exit_code": exit_code,
                    "new_lines": new_lines,
                    "lines_skipped": 0,
                    "elapsed_s": round(time.monotonic() - task.started_at, 1),
                    "total_lines": total,
                }

            if time.monotonic() - start_time >= timeout:
                return {
                    "task_id": task_id,
                    "status": "running",
                    "new_lines": [],
                    "lines_skipped": 0,
                    "elapsed_s": round(time.monotonic() - task.started_at, 1),
                    "total_lines": total,
                    "message": f"No new output in {timeout}s. Task still running.",
                }

            await asyncio.sleep(2)

    async def stop(self, task_id: str, force: bool = False) -> dict:
        task = self._get_task(task_id)
        signal = 9 if force else 15
        await self._pool.run(task.node, f"kill -{signal} {task.pid} 2>/dev/null", timeout=10)

        for _ in range(10):
            await asyncio.sleep(0.5)
            result = await self._pool.run(
                task.node, f"kill -0 {task.pid} 2>/dev/null; echo $?", timeout=10
            )
            if (result.stdout or "").strip() != "0":
                task._cached_status = "failed"
                task._cached_exit_code = -signal
                return {"success": True, "message": f"Task {task_id} stopped."}

        if not force:
            return {
                "success": False,
                "message": "Process did not terminate. Use force=True for SIGKILL.",
            }
        return {"success": False, "message": "Process could not be killed."}

    def list_tasks(self) -> list[dict]:
        result = []
        for task in self._tasks.values():
            result.append(
                {
                    "task_id": task.task_id,
                    "name": task.name,
                    "node": task.node.name,
                    "status": task._cached_status or "running",
                    "elapsed_s": round(time.monotonic() - task.started_at, 1),
                    "command_preview": task.command[:80],
                }
            )
        return result

    async def check_tasks(
        self,
        node_name: str | None = None,
        max_lines_per_task: int = 5,
    ) -> list[dict]:
        """Live check all tasks (optionally filtered by node). Returns diff-based new lines."""
        tasks = [
            t for t in self._tasks.values()
            if node_name is None or t.node.name == node_name
        ]
        if not tasks:
            return []

        # Group by node to batch SSH calls
        by_node: dict[str, list[TaskRecord]] = {}
        for t in tasks:
            by_node.setdefault(t.node.name, []).append(t)

        results = []
        for _, node_tasks in by_node.items():
            # Build a single batched command for all tasks on this node
            # For each task: get line count, exit status, and last N new lines
            node = node_tasks[0].node
            parts = []
            for t in node_tasks:
                # One block per task: line_count | exit_check | new_lines
                parts.append(
                    f"echo '{_SEP}TASK:{t.task_id}';"
                    f"wc -l < {t.log_path} 2>/dev/null || echo 0;"
                    f"cat {t.exit_path} 2>/dev/null || echo NO_EXIT;"
                    f"kill -0 {t.pid} 2>/dev/null; echo $?"
                )
            batch_cmd = ";".join(parts)

            try:
                batch_result = await self._pool.run(node, batch_cmd, timeout=15)
            except Exception:
                # Node unreachable — return cached info
                for t in node_tasks:
                    results.append({
                        "task_id": t.task_id,
                        "name": t.name,
                        "node": t.node.name,
                        "status": t._cached_status or "unknown",
                        "elapsed_s": round(time.monotonic() - t.started_at, 1),
                        "error": "node unreachable",
                    })
                continue

            # Parse batched output
            raw = batch_result.stdout or ""
            chunks = raw.split(f"{_SEP}TASK:")
            task_map = {t.task_id: t for t in node_tasks}

            for chunk in chunks:
                if not chunk.strip():
                    continue
                lines = chunk.strip().splitlines()
                if not lines:
                    continue
                task_id = lines[0].strip()
                task = task_map.get(task_id)
                if task is None:
                    continue

                # Parse: line_count, exit_status, alive_check
                count_str = lines[1].strip() if len(lines) > 1 else "0"
                exit_str = lines[2].strip() if len(lines) > 2 else "NO_EXIT"
                alive_str = lines[3].strip() if len(lines) > 3 else "1"

                try:
                    total = int(count_str)
                except ValueError:
                    total = 0

                # Determine status
                status_val = task._cached_status
                exit_code = task._cached_exit_code
                if status_val not in ("completed", "failed"):
                    if exit_str != "NO_EXIT":
                        try:
                            exit_code = int(exit_str)
                        except ValueError:
                            exit_code = None
                        status_val = "completed" if exit_code == 0 else "failed"
                        task._cached_status = status_val
                        task._cached_exit_code = exit_code
                    elif alive_str == "0":
                        status_val = "running"
                    else:
                        status_val = "failed"
                        task._cached_status = "failed"

                entry: dict = {
                    "task_id": task_id,
                    "name": task.name,
                    "node": task.node.name,
                    "status": status_val,
                    "elapsed_s": round(time.monotonic() - task.started_at, 1),
                    "total_lines": total,
                }
                if exit_code is not None:
                    entry["exit_code"] = exit_code

                # Fetch new lines (diff) if any
                new_count = total - task.last_line_seen
                if new_count > 0:
                    fetch = min(new_count, max_lines_per_task)
                    try:
                        tail_result = await self._pool.run(
                            node,
                            f"tail -n {fetch} {task.log_path} 2>/dev/null",
                            timeout=10,
                        )
                        entry["new_lines"] = clean_lines(tail_result.stdout or "", fetch)
                        if new_count > max_lines_per_task:
                            entry["lines_skipped"] = new_count - max_lines_per_task
                    except Exception:
                        entry["new_lines"] = []
                    task.last_line_seen = total
                else:
                    entry["new_lines"] = []

                results.append(entry)

        return results

    def _get_task(self, task_id: str) -> TaskRecord:
        if task_id not in self._tasks:
            available = ", ".join(self._tasks.keys()) if self._tasks else "none"
            raise ValueError(f"Unknown task '{task_id}'. Active tasks: {available}")
        return self._tasks[task_id]

    async def _check_remote_status(self, task: TaskRecord) -> tuple[str, Optional[int]]:
        if task._cached_status in ("completed", "failed"):
            return task._cached_status, task._cached_exit_code

        # Check exit file first (authoritative), then kill -0
        result = await self._pool.run(
            task.node,
            f"cat {task.exit_path} 2>/dev/null || echo NO_EXIT; kill -0 {task.pid} 2>/dev/null; echo $?",
            timeout=10,
        )
        lines = (result.stdout or "").strip().splitlines()
        if len(lines) < 2:
            return "unknown", None

        exit_line = lines[0].strip()
        alive_line = lines[-1].strip()

        if exit_line != "NO_EXIT":
            try:
                code = int(exit_line)
            except ValueError:
                code = None
            status = "completed" if code == 0 else "failed"
            task._cached_status = status
            task._cached_exit_code = code
            return status, code

        if alive_line == "0":
            return "running", None

        # Dead but no exit file — killed externally
        task._cached_status = "failed"
        task._cached_exit_code = None
        return "failed", None

    async def _get_line_count(self, task: TaskRecord) -> int:
        result = await self._pool.run(
            task.node,
            f"wc -l < {task.log_path} 2>/dev/null || echo 0",
            timeout=10,
        )
        try:
            return int((result.stdout or "0").strip())
        except ValueError:
            return 0

    def _parse_tail_and_count(self, raw: str) -> tuple[str, int]:
        if _SEP in raw:
            parts = raw.rsplit(_SEP, 1)
            tail = parts[0]
            try:
                total = int(parts[1].strip())
            except ValueError:
                total = 0
            return tail, total
        return raw, 0
