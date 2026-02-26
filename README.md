# ssh-task-manager-mcp

MCP server for running and managing long-running tasks on remote GPU/compute nodes via SSH. Designed for token-efficient monitoring with diff-based output tracking.

## Quick start

### 1. Configure nodes

```bash
mkdir -p ~/.config/ssh-task-manager
cp config.example.yaml ~/.config/ssh-task-manager/config.yaml
```

Edit `~/.config/ssh-task-manager/config.yaml` with your nodes:

```yaml
nodes:
  beast:
    host: 192.168.1.100
    user: myuser
    key: ~/.ssh/id_rsa
    description: "RTX 4090 x2"

defaults:
  user: myuser
  key: ~/.ssh/id_rsa
  port: 22
  task_log_dir: /tmp/ssh_tasks
```

### 2. Connect to Claude Code

Add to `.mcp.json` (project-level) or `~/.claude.json` (global):

```json
{
  "mcpServers": {
    "ssh-task-manager": {
      "type": "stdio",
      "command": "uv",
      "args": ["run", "--directory", "/path/to/ssh-task-manager-mcp", "ssh-task-manager-mcp"]
    }
  }
}
```

Config is discovered automatically: `SSH_TASK_MANAGER_CONFIG` env → `~/.config/ssh-task-manager/config.yaml` → `./config.yaml`.

To specify the path explicitly:

```json
{
  "mcpServers": {
    "ssh-task-manager": {
      "type": "stdio",
      "command": "uv",
      "args": ["run", "--directory", "/path/to/ssh-task-manager-mcp", "ssh-task-manager-mcp"],
      "env": {
        "SSH_TASK_MANAGER_CONFIG": "/path/to/config.yaml"
      }
    }
  }
}
```

### 3. Verify

In Claude Code:

```
/mcp
```

Should show `ssh-task-manager` with 11 tools.

## File sync (rclone)

For `remote_sync_project` and `remote_copy_files`, node names in `config.yaml` must match rclone remote names.

Set up an rclone remote (once per node):

```bash
rclone config create beast sftp host=192.168.1.100 user=myuser key_file=~/.ssh/id_rsa
```

### .ssh-tasks.yaml — project sync config

The `.ssh-tasks.yaml` file in the project root defines what to sync and where. Managed via the `remote_sync_config` tool — no need to edit manually.

```yaml
remote_dir: /home/myuser/my-project
exclude:
  - .git/
  - __pycache__/
  - .venv/
  - "*.pyc"
  - .env
  - wandb/
  - checkpoints/
```

Without this file, default excludes apply: `.git/`, `__pycache__/`, `.venv/`, `*.pyc`, `.env`.

When new files/directories appear during work (checkpoints, logs, data), add them to excludes via `remote_sync_config(add_exclude=[...])` before the next sync. Changes are saved to disk and persist across sessions.

## Tools (11)

| Tool | Description |
|---|---|
| `remote_list_nodes` | List nodes + check reachability |
| `remote_run` | Run a short SSH command (synchronous, truncated output) |
| `remote_start_task` | Launch a background task via nohup (survives disconnect) |
| `remote_follow_task` | Long-poll: block until new output, return only the diff. `timeout=0` for instant check |
| `remote_check_tasks` | Live dashboard: status + diff for ALL tasks in one call. Ideal for agent teams |
| `remote_task_status` | One-off snapshot: status + last N log lines |
| `remote_list_tasks` | List all tasks (instant, no SSH) |
| `remote_stop_task` | Stop a task (SIGTERM/SIGKILL) |
| `remote_sync_config` | View/edit .ssh-tasks.yaml (excludes, remote_dir) |
| `remote_sync_project` | rclone sync project to node (reads .ssh-tasks.yaml) |
| `remote_copy_files` | rclone copy files in both directions |

## Typical workflow

```
1. remote_list_nodes                                → which nodes are available
2. remote_sync_config /path/to/project              → view/configure excludes and remote_dir
   remote_sync_config ... remote_dir="/home/u/proj" → set remote path
   remote_sync_config ... add_exclude=["data/"]     → exclude data/ from sync
3. remote_sync_project beast /path/to/project       → push code to node
4. remote_run beast "pip install -r requirements.txt"
5. remote_start_task beast "python train.py" name="training"
6. remote_follow_task <task_id>                     → loop, get only new lines
   remote_check_tasks beast                         → or check all tasks at once
7. remote_copy_files beast ... to_remote=False      → download results
```

## Agent teams (non-blocking)

In multi-agent setups, never block on `remote_follow_task` with long timeouts. Use:

- **`remote_check_tasks("node")`** — one call, all tasks, diff-based, instant
- **`remote_follow_task(task_id, timeout=0)`** — instant diff for a single task

Pattern: start task → return task_id to supervisor → check periodically when asked.

## Requirements

- Python >= 3.11
- [uv](https://docs.astral.sh/uv/)
- SSH access to nodes (key-based auth)
- [rclone](https://rclone.org/) (only for sync/copy tools)
