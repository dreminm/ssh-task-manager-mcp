from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Annotated

from fastmcp import FastMCP, Context
from fastmcp.exceptions import ToolError
from fastmcp.server.lifespan import lifespan
from pydantic import Field

from .config import (
    ServerConfig,
    ProjectConfig,
    load_config,
    load_project_config,
    save_project_config,
    resolve_node,
)
from .ssh import SSHPool
from .tasks import TaskManager, clean_lines


@lifespan
async def app_lifespan(server):
    config = load_config()
    pool = SSHPool(default_key=config.default_key)
    task_mgr = TaskManager(pool, log_dir=config.task_log_dir)
    try:
        yield {"config": config, "pool": pool, "task_mgr": task_mgr}
    finally:
        await pool.close_all()


mcp = FastMCP(
    name="ssh-task-manager-mcp",
    instructions=(
        "Tools for running commands on remote GPU nodes via SSH.\n"
        "\n"
        "Typical workflow:\n"
        "1. remote_list_nodes — see which nodes are available\n"
        "2. remote_sync_config — view/update .ssh-tasks.yaml (set remote_dir, add excludes for new files)\n"
        "3. remote_sync_project — push your code to the node via rclone\n"
        "4. remote_run — run quick commands (nvidia-smi, pip install, ls)\n"
        "5. remote_start_task — launch a long-running job (training, processing)\n"
        "6. remote_follow_task — call in a loop to stream incremental output\n"
        "7. remote_copy_files — pull results back when done\n"
        "\n"
        "When new files/dirs appear during work (checkpoints, logs, data), use remote_sync_config\n"
        "to add them to excludes BEFORE syncing — this persists in .ssh-tasks.yaml across sessions.\n"
        "\n"
        "Node names (e.g. 'beast') are defined in config.yaml and also serve as rclone remote names.\n"
        "Ad-hoc nodes can be used as user@host or user@host:port.\n"
        "\n"
        "IMPORTANT — non-blocking pattern for agent teams:\n"
        "When used inside multi-agent systems (agent teams), NEVER call remote_follow_task with long timeouts — \n"
        "this blocks the agent and prevents the supervisor from communicating with it.\n"
        "Instead use timeout=0 for instant diff-based checks:\n"
        "  1. remote_start_task → get task_id → return to supervisor immediately\n"
        "  2. When supervisor asks to check: remote_follow_task(task_id, timeout=0) → instant response\n"
        "  3. remote_task_status for a quick snapshot with tail output\n"
        "\n"
        "Or use remote_check_tasks for a single-call dashboard of ALL tasks on a node (live status + diff)."
    ),
    lifespan=app_lifespan,
)


def _state(ctx: Context) -> tuple[ServerConfig, SSHPool, TaskManager]:
    lc = ctx.lifespan_context
    return lc["config"], lc["pool"], lc["task_mgr"]


# --- Node discovery ---


@mcp.tool(annotations={"readOnlyHint": True})
async def remote_list_nodes(ctx: Context) -> list[dict]:
    """List configured remote GPU nodes and check which ones are reachable via SSH. Returns name, host, user, GPU description, and connectivity status for each node."""
    config, pool, _ = _state(ctx)
    if not config.nodes:
        return [{"message": "No nodes configured. Use ad-hoc node specs (user@host) with other tools."}]

    async def check(name: str, node):
        return {
            "name": name,
            "host": node.host,
            "user": node.user,
            "description": node.description,
            "reachable": await pool.is_reachable(node),
        }

    return list(await asyncio.gather(*[check(n, nd) for n, nd in config.nodes.items()]))


# --- Command execution ---


@mcp.tool(annotations={"readOnlyHint": False})
async def remote_run(
    node: Annotated[str, "Node name from config (e.g. 'beast') or ad-hoc 'user@host:port'"],
    command: Annotated[str, "Shell command to execute on the remote node"],
    timeout: Annotated[int, Field(ge=1, le=300, description="Max seconds to wait for command to finish")] = 30,
    max_lines: Annotated[int, Field(ge=1, le=500, description="Max output lines to return (truncates from top)")] = 50,
    ctx: Context = None,
) -> dict:
    """Run a short command on a remote node via SSH and return its output. Output is auto-truncated to max_lines. If the command takes too long, use remote_start_task instead to run it in the background."""
    config, pool, _ = _state(ctx)
    try:
        node_cfg = resolve_node(config, node)
    except ValueError as e:
        raise ToolError(str(e))

    start = time.monotonic()
    try:
        result = await pool.run(node_cfg, command, timeout=timeout)
    except asyncio.TimeoutError:
        raise ToolError(f"Command timed out after {timeout}s. Use remote_start_task for long-running commands.")
    except Exception as e:
        raise ToolError(f"SSH error on {node}: {e}")

    duration = round(time.monotonic() - start, 2)
    stdout_raw = result.stdout or ""
    stderr_raw = result.stderr or ""
    total_stdout = len(stdout_raw.splitlines())

    response: dict = {
        "exit_code": result.exit_status,
        "duration_s": duration,
        "stdout": clean_lines(stdout_raw, max_lines),
    }
    stderr_lines = clean_lines(stderr_raw, max_lines)
    if stderr_lines:
        response["stderr"] = stderr_lines
    if total_stdout > max_lines:
        response["stdout_truncated_from"] = total_stdout
    return response


# --- Background task management ---


@mcp.tool
async def remote_start_task(
    node: Annotated[str, "Node name from config (e.g. 'beast') or ad-hoc 'user@host:port'"],
    command: Annotated[str, "Shell command to run in background on the remote node"],
    name: Annotated[str, "Optional label for this task (e.g. 'train-resnet-50'). Used in remote_list_tasks output"] = "",
    ctx: Context = None,
) -> dict:
    """Launch a long-running command on a remote node in the background (via nohup). Returns immediately with a task_id. The process survives SSH disconnection. Use remote_follow_task to get incremental output, or remote_task_status for a one-off snapshot. In agent teams, return the task_id to the supervisor and use remote_follow_task with timeout=0 for non-blocking status checks."""
    config, pool, task_mgr = _state(ctx)
    try:
        node_cfg = resolve_node(config, node)
    except ValueError as e:
        raise ToolError(str(e))

    try:
        task = await task_mgr.start(node_cfg, command, name=name or None)
    except Exception as e:
        raise ToolError(f"Failed to start task on {node}: {e}")

    return {
        "task_id": task.task_id,
        "pid": task.pid,
        "node": node,
        "log_path": task.log_path,
        "message": f"Task started. Use remote_follow_task('{task.task_id}') to monitor progress.",
    }


@mcp.tool(annotations={"readOnlyHint": True})
async def remote_task_status(
    task_id: Annotated[str, "Task ID returned by remote_start_task"],
    tail_lines: Annotated[int, Field(ge=1, le=200, description="How many lines from the end of the log to return")] = 20,
    ctx: Context = None,
) -> dict:
    """Get a one-off snapshot of a background task: status (running/completed/failed), elapsed time, exit code, and the last N lines of output. Use this for a quick check. For continuous monitoring, use remote_follow_task instead."""
    _, _, task_mgr = _state(ctx)
    try:
        return await task_mgr.status(task_id, tail_lines=tail_lines)
    except ValueError as e:
        raise ToolError(str(e))
    except Exception as e:
        raise ToolError(f"Failed to check status: {e}")


@mcp.tool
async def remote_follow_task(
    task_id: Annotated[str, "Task ID returned by remote_start_task"],
    timeout: Annotated[int, Field(ge=0, le=120, description="Max seconds to wait for new output before returning")] = 30,
    max_lines: Annotated[int, Field(ge=1, le=200, description="Max new lines to return per call")] = 30,
    ctx: Context = None,
) -> dict:
    """Wait for new output from a background task (long-polling). Blocks up to 'timeout' seconds. Returns ONLY lines produced since the last call (incremental/diff-based — saves tokens). Returns immediately when the task finishes. Call this in a loop to continuously monitor a running task.

Use timeout=0 for instant non-blocking check — returns new lines immediately without waiting. This is the recommended mode for agent teams where blocking is unacceptable."""
    _, _, task_mgr = _state(ctx)
    try:
        return await task_mgr.follow(task_id, timeout=timeout, max_lines=max_lines)
    except ValueError as e:
        raise ToolError(str(e))
    except Exception as e:
        raise ToolError(f"Failed to follow task: {e}")


@mcp.tool(annotations={"readOnlyHint": True})
async def remote_check_tasks(
    node: Annotated[str, "Node name to filter by, or empty string for all nodes"] = "",
    max_lines: Annotated[int, Field(ge=1, le=20, description="Max new lines per task (diff since last check)")] = 5,
    ctx: Context = None,
) -> list[dict]:
    """Live-check ALL background tasks in one call. Returns status + new output lines (diff-based) for each task. Batches SSH calls per node for efficiency. Instant, non-blocking — ideal for periodic monitoring and agent teams. Pass node name to filter, or omit for all nodes."""
    _, _, task_mgr = _state(ctx)
    result = await task_mgr.check_tasks(
        node_name=node or None,
        max_lines_per_task=max_lines,
    )
    if not result:
        return [{"message": "No background tasks. Use remote_start_task to launch one."}]
    return result


@mcp.tool(annotations={"readOnlyHint": True})
async def remote_list_tasks(ctx: Context = None) -> list[dict]:
    """List all background tasks started in this session with their last known status. Instant response — does not contact remote nodes. Use remote_task_status on a specific task for a live check."""
    _, _, task_mgr = _state(ctx)
    tasks = task_mgr.list_tasks()
    if not tasks:
        return [{"message": "No background tasks. Use remote_start_task to launch one."}]
    return tasks


@mcp.tool
async def remote_stop_task(
    task_id: Annotated[str, "Task ID returned by remote_start_task"],
    force: Annotated[bool, "False = SIGTERM (graceful shutdown). True = SIGKILL (immediate kill)."] = False,
    ctx: Context = None,
) -> dict:
    """Stop a running background task on the remote node."""
    _, _, task_mgr = _state(ctx)
    try:
        return await task_mgr.stop(task_id, force=force)
    except ValueError as e:
        raise ToolError(str(e))
    except Exception as e:
        raise ToolError(f"Failed to stop task: {e}")


# --- File sync via rclone ---


async def _run_rclone(args: list[str], timeout: int = 300) -> dict:
    """Run an rclone command locally and return structured output."""
    proc = await asyncio.create_subprocess_exec(
        "rclone",
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout_bytes, stderr_bytes = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.communicate()
        raise

    stdout = stdout_bytes.decode("utf-8", errors="replace")
    stderr = stderr_bytes.decode("utf-8", errors="replace")
    return {
        "exit_code": proc.returncode,
        "stdout": clean_lines(stdout, 50),
        "stderr": clean_lines(stderr, 30) if stderr.strip() else [],
    }


@mcp.tool
async def remote_sync_config(
    local_dir: Annotated[str, "Absolute path to the project directory"],
    remote_dir: Annotated[str, "Set the remote directory path (e.g. '/home/user/project'). Pass empty string to leave unchanged"] = "",
    add_exclude: Annotated[list[str], "Glob patterns to ADD to the exclude list (e.g. ['checkpoints/', 'wandb/', 'data/*.bin'])"] = [],
    remove_exclude: Annotated[list[str], "Glob patterns to REMOVE from the exclude list"] = [],
    ctx: Context = None,
) -> dict:
    """View or update the .ssh-tasks.yaml sync config for a project. This file persists on disk and controls what remote_sync_project excludes. Call with only local_dir to view current config. Pass add_exclude/remove_exclude to update the exclude list when new files/directories appear during work."""
    proj = load_project_config(local_dir)

    changed = False
    new_excludes = list(proj.exclude)
    new_remote_dir = proj.remote_dir

    if add_exclude:
        for pattern in add_exclude:
            if pattern not in new_excludes:
                new_excludes.append(pattern)
                changed = True

    if remove_exclude:
        for pattern in remove_exclude:
            if pattern in new_excludes:
                new_excludes.remove(pattern)
                changed = True

    if remote_dir != "":
        if remote_dir != new_remote_dir:
            new_remote_dir = remote_dir
            changed = True

    if changed:
        updated = ProjectConfig(remote_dir=new_remote_dir, exclude=new_excludes)
        path = save_project_config(local_dir, updated)
        return {
            "status": "updated",
            "file": str(path),
            "remote_dir": new_remote_dir,
            "exclude": new_excludes,
        }

    return {
        "status": "current",
        "file": str(Path(local_dir) / ".ssh-tasks.yaml"),
        "remote_dir": proj.remote_dir or "(not set)",
        "exclude": proj.exclude,
    }


@mcp.tool
async def remote_sync_project(
    node: Annotated[str, "Node name from config — must also be configured as an rclone remote with the same name"],
    local_dir: Annotated[str, "Absolute path to the local project directory to sync"],
    remote_dir: Annotated[str, "Override remote directory (otherwise uses remote_dir from .ssh-tasks.yaml)"] = "",
    dry_run: Annotated[bool, "If True, only show what would be synced without actually transferring"] = False,
    timeout: Annotated[int, Field(ge=10, le=3600, description="Timeout in seconds")] = 300,
    ctx: Context = None,
) -> dict:
    """Sync a local project directory to a remote GPU node using 'rclone sync'. Excludes and remote_dir are loaded from .ssh-tasks.yaml (manage it with remote_sync_config)."""
    config, _, _ = _state(ctx)
    try:
        resolve_node(config, node)
    except ValueError as e:
        raise ToolError(str(e))

    proj = load_project_config(local_dir)
    target_dir = remote_dir or proj.remote_dir
    if not target_dir:
        raise ToolError(
            "No remote_dir specified. Use remote_sync_config to set it, or pass remote_dir parameter."
        )

    args = ["sync", local_dir, f"{node}:{target_dir}", "--stats-one-line", "-v"]
    for pattern in proj.exclude:
        args.extend(["--exclude", pattern])
    if dry_run:
        args.append("--dry-run")

    try:
        result = await _run_rclone(args, timeout=timeout)
    except asyncio.TimeoutError:
        raise ToolError(f"rclone sync timed out after {timeout}s")
    except FileNotFoundError:
        raise ToolError("rclone not found. Install it: https://rclone.org/install/")

    result["command"] = f"rclone sync {local_dir} {node}:{target_dir}"
    result["dry_run"] = dry_run
    result["excludes_applied"] = proj.exclude
    return result


@mcp.tool
async def remote_copy_files(
    node: Annotated[str, "Node name from config — must also be configured as an rclone remote with the same name"],
    local_path: Annotated[str, "Path on the local machine (file or directory)"],
    remote_path: Annotated[str, "Absolute path on the remote node (file or directory)"],
    to_remote: Annotated[bool, "True = upload (local_path -> remote_path). False = download (remote_path -> local_path)."] = True,
    timeout: Annotated[int, Field(ge=10, le=3600, description="Timeout in seconds")] = 300,
    ctx: Context = None,
) -> dict:
    """Copy files or directories between local machine and a remote GPU node using rclone. Direction is controlled by to_remote: True uploads local_path to remote_path, False downloads remote_path to local_path."""
    config, _, _ = _state(ctx)
    try:
        resolve_node(config, node)
    except ValueError as e:
        raise ToolError(str(e))

    if to_remote:
        src = local_path
        dst = f"{node}:{remote_path}"
    else:
        src = f"{node}:{remote_path}"
        dst = local_path

    args = ["copy", src, dst, "--stats-one-line", "-v"]

    try:
        result = await _run_rclone(args, timeout=timeout)
    except asyncio.TimeoutError:
        raise ToolError(f"rclone copy timed out after {timeout}s")
    except FileNotFoundError:
        raise ToolError("rclone not found. Install it: https://rclone.org/install/")

    result["command"] = f"rclone copy {src} {dst}"
    return result


def main():
    mcp.run()


if __name__ == "__main__":
    main()
