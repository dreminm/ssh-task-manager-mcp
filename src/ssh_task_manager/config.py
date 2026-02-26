from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml


@dataclass(frozen=True)
class NodeConfig:
    name: str
    host: str
    user: str
    port: int = 22
    key: Optional[str] = None
    description: str = ""


@dataclass
class ServerConfig:
    nodes: dict[str, NodeConfig] = field(default_factory=dict)
    default_user: str = "root"
    default_key: Optional[str] = None
    default_port: int = 22
    task_log_dir: str = "/tmp/ssh_tasks"


_NODE_NAME_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
_ADHOC_RE = re.compile(r"^(?:([^@]+)@)?([^:]+)(?::(\d+))?$")


def _expand_key(key: Optional[str]) -> Optional[str]:
    if key is None:
        return None
    return str(Path(key).expanduser())


def load_config(path: Optional[str | Path] = None) -> ServerConfig:
    """Load config from YAML. Search order: path arg → SSH_TASK_MANAGER_CONFIG env → ~/.config/ssh-task-manager/config.yaml → ./config.yaml."""
    candidates: list[Path] = []
    if path:
        candidates.append(Path(path))
    env = os.environ.get("SSH_TASK_MANAGER_CONFIG")
    if env:
        candidates.append(Path(env))
    candidates.append(Path.home() / ".config" / "ssh-task-manager" / "config.yaml")
    candidates.append(Path.cwd() / "config.yaml")

    config_path: Optional[Path] = None
    for c in candidates:
        if c.is_file():
            config_path = c
            break

    if config_path is None:
        return ServerConfig()

    with open(config_path) as f:
        raw = yaml.safe_load(f) or {}

    defaults = raw.get("defaults", {})
    default_user = defaults.get("user", "root")
    default_key = _expand_key(defaults.get("key"))
    default_port = int(defaults.get("port", 22))
    task_log_dir = defaults.get("task_log_dir", "/tmp/ssh_tasks")

    nodes: dict[str, NodeConfig] = {}
    for name, nd in (raw.get("nodes") or {}).items():
        if not _NODE_NAME_RE.match(name):
            raise ValueError(f"Invalid node name '{name}': only [a-zA-Z0-9_-] allowed")
        nodes[name] = NodeConfig(
            name=name,
            host=nd["host"],
            user=nd.get("user", default_user),
            port=int(nd.get("port", default_port)),
            key=_expand_key(nd.get("key")) or default_key,
            description=nd.get("description", ""),
        )

    return ServerConfig(
        nodes=nodes,
        default_user=default_user,
        default_key=default_key,
        default_port=default_port,
        task_log_dir=task_log_dir,
    )


@dataclass(frozen=True)
class ProjectConfig:
    """Per-project config from .ssh-tasks.yaml in the project root."""
    remote_dir: str = ""
    exclude: list[str] = field(default_factory=list)


_DEFAULT_EXCLUDES = [".git/", "__pycache__/", ".venv/", "*.pyc", ".env"]


def load_project_config(project_dir: str | Path) -> ProjectConfig:
    """Load .ssh-tasks.yaml from a project directory. Returns defaults if not found."""
    p = Path(project_dir) / ".ssh-tasks.yaml"
    if not p.is_file():
        return ProjectConfig(exclude=list(_DEFAULT_EXCLUDES))
    with open(p) as f:
        raw = yaml.safe_load(f) or {}
    return ProjectConfig(
        remote_dir=raw.get("remote_dir", ""),
        exclude=raw.get("exclude", list(_DEFAULT_EXCLUDES)),
    )


def save_project_config(project_dir: str | Path, config: ProjectConfig) -> Path:
    """Write ProjectConfig to .ssh-tasks.yaml in the project directory. Returns the file path."""
    p = Path(project_dir) / ".ssh-tasks.yaml"
    data: dict = {}
    if config.remote_dir:
        data["remote_dir"] = config.remote_dir
    data["exclude"] = config.exclude
    with open(p, "w") as f:
        yaml.dump(data, f, default_flow_style=False, allow_unicode=True, sort_keys=False)
    return p


def resolve_node(config: ServerConfig, node_spec: str) -> NodeConfig:
    """Resolve node name ('beast') or ad-hoc spec ('user@host:port') to NodeConfig."""
    if node_spec in config.nodes:
        return config.nodes[node_spec]

    m = _ADHOC_RE.match(node_spec)
    if not m:
        available = ", ".join(config.nodes.keys()) if config.nodes else "none configured"
        raise ValueError(f"Unknown node '{node_spec}'. Available: {available}")

    user = m.group(1) or config.default_user
    host = m.group(2)
    port = int(m.group(3)) if m.group(3) else config.default_port

    return NodeConfig(
        name=node_spec,
        host=host,
        user=user,
        port=port,
        key=config.default_key,
    )
