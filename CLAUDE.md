# ssh-task-manager-mcp

MCP server for SSH access to remote GPU/compute nodes. FastMCP 3.x + asyncssh.

## Structure

```
src/ssh_task_manager/
  server.py   — FastMCP server, 11 tools, lifespan for shared state
  config.py   — NodeConfig, ServerConfig, ProjectConfig; YAML loading
  ssh.py      — SSHPool: one asyncssh connection per node, retry-once
  tasks.py    — TaskManager: nohup on remote, diff-based output, ANSI strip
```

## Key decisions

- Background tasks run via `nohup bash -c '...' > /tmp/ssh_tasks/TASKID.log 2>&1 &` — survive SSH disconnect
- `remote_follow_task` — long-poll with 2s interval, returns only new lines (last_line_seen tracking). Supports `timeout=0` for instant non-blocking diff check
- `remote_check_tasks` — live dashboard of all tasks in one call: batches SSH requests per node, returns status + diff per task. Primary tool for agent teams
- `.ssh-tasks.yaml` in project root — persistent sync config, managed via `remote_sync_config`
- rclone remote names == node names in config.yaml
- Task status check order: exit file → kill -0 → dead without exit = FAILED (PID reuse protection)

## Running

```bash
uv run ssh-task-manager-mcp          # stdio MCP server
uv run python -m ssh_task_manager.server      # alternative (internal package name)
```

## Config

- **Nodes**: `~/.config/ssh-task-manager/config.yaml` or `SSH_TASK_MANAGER_CONFIG` env
- **Project**: `.ssh-tasks.yaml` in project root (remote_dir, exclude patterns)

## Agent teams (non-blocking pattern)

MCP does not support server→agent push (Claude Code does not advertise `tasks` capability). In multi-agent scenarios the pipeline-runner MUST NOT block. Two patterns:

**Pattern 1 — `remote_check_tasks` (recommended):**
1. `remote_start_task` → return task_id to supervisor
2. Supervisor periodically asks to check → `remote_check_tasks("node")` — one call, all tasks, diff-based

**Pattern 2 — `remote_follow_task(timeout=0)`:**
1. `remote_start_task` → return task_id to supervisor
2. `remote_follow_task(task_id, timeout=0)` — instant diff for a specific task

## Tests

Requires SSH access to at least one node. Smoke test without nodes:

```bash
uv run python -c "
import asyncio
from ssh_task_manager.server import mcp
asyncio.run(mcp.list_tools())  # should return 11 tools
"
```
