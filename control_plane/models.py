"""Wire contracts shared by the Control Plane, the CLI and the Go Worker.

These models are the source of truth for the JSON exchanged over
``/api/v1``. Keep them aligned with ``ARCHITECTURE.md`` sections 3-6.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

NodeStatus = Literal["ONLINE", "PAUSED", "OFFLINE"]
NodeTier = Literal["stable", "ephemeral"]
SlotState = Literal["PENDING", "RESERVED", "BUILDING", "RUNNING", "SUCCEEDED", "FAILED", "ABORTED"]
GroupState = Literal[
    "PENDING", "LEASING", "RUNNING", "SUCCEEDED", "FAILED", "CACHED", "CANCELLED"
]
CommandKind = Literal[
    "RESERVE_LEASE", "RELEASE_LEASE", "START_SLOT", "ABORT_SLOT", "RUN_BUILD", "SET_STATE"
]

# ---------------------------------------------------------------------------
# Adapter contract (Python-only, never executed by the Go worker)
# ---------------------------------------------------------------------------


class BuildPlan(BaseModel):
    strategy: Literal["on_worker_incremental", "builder_distribute"] = "on_worker_incremental"
    repo_id: str = "mock"
    tree_hash: str = "0" * 64
    stream_key: str = "mock:main"
    build_profile: str = "default"
    compile_cmd: list[str] = Field(default_factory=lambda: ["true"])
    env: dict[str, str] = Field(default_factory=dict)
    preserve_paths: list[str] = Field(default_factory=list)
    artifact_globs: list[str] = Field(default_factory=list)
    # Builder resource declaration (replaces the old scheduler constants).
    build_cores: int = 4
    build_mem_mb: int = 2048
    # sha256 over the canonical build inputs; forces a rebuild when only
    # exp.yaml's build.* changed while the source tree stayed identical.
    build_fingerprint: str = ""


class RunPlan(BaseModel):
    argv: list[str]
    cwd: str = "{SLOT_DIR}"
    # Optional shell snippets executed in {SLOT_DIR} around argv.
    setup_cmd: str | None = None
    teardown_cmd: str | None = None
    setup_timeout_sec: int = 300
    teardown_timeout_sec: int = 120
    env: dict[str, str] = Field(default_factory=dict)
    files_to_write: dict[str, str] = Field(default_factory=dict)
    collect_globs: list[str] = Field(default_factory=lambda: ["*.json", "*.csv", "stdout.log", "stderr.log"])
    timeout_sec: int | None = None
    nice_level: int = 0


class FingerprintSpec(BaseModel):
    include: list[str] = Field(default_factory=lambda: ["**/*"])
    exclude: list[str] = Field(default_factory=list)


class GangResourceSpec(BaseModel):
    gang_size: int = 1
    cores_per_slot: int = 1
    mem_mb_per_slot: int = 1024
    required_fabric: str | None = None
    required_os: Literal["linux", "darwin"] = "linux"
    ports_needed: int = 0  # TCP ports probed per slot on the fabric IP


class ClusterManifestEntry(BaseModel):
    rank: int
    node_id: str
    ip: str
    ports: list[int] = Field(default_factory=list)


class SlotContext(BaseModel):
    slot_id: str
    rank: int
    gang_size: int
    node_id: str
    fabric_ip: str
    ports: list[int] = Field(default_factory=list)
    seed: int = 0
    cluster_manifest: list[ClusterManifestEntry] = Field(default_factory=list)


class SnapshotMeta(BaseModel):
    tree_hash: str
    repo_id: str
    sim_type: str
    stream_key: str
    origin_host: str
    origin_path: str
    git_branch: str | None = None
    git_commit: str | None = None


# ---------------------------------------------------------------------------
# Worker -> Control Plane
# ---------------------------------------------------------------------------


class NodeRegister(BaseModel):
    node_id: str
    hostname: str
    roles: list[str] = Field(default_factory=lambda: ["worker"])
    tier: NodeTier = "stable"
    os: Literal["linux", "darwin"]
    arch: str
    libc_sig: str
    control_url: str | None = None
    fabrics: dict[str, str] = Field(default_factory=dict)
    simulators: list[str] = Field(default_factory=lambda: ["mock"])
    cpu_total: int
    mem_total_mb: int
    disk_free_gb: int = 0
    disk_floor_gb: int = 50
    nice_level: int = 0
    reserve_cpu: int = 0
    reserve_mem_mb: int = 0
    agent_version: str = "dev"


class Command(BaseModel):
    command_id: str
    kind: CommandKind
    payload: dict[str, Any] = Field(default_factory=dict)


class HeartbeatRequest(BaseModel):
    node_id: str
    status: Literal["ONLINE", "PAUSED"] = "ONLINE"
    cpu_free: int = 0
    mem_free_mb: int = 0
    disk_free_gb: int = 0
    active_slot_ids: list[str] = Field(default_factory=list)
    agent_version: str = "dev"


class HeartbeatResponse(BaseModel):
    server_time: float
    commands: list[Command] = Field(default_factory=list)


class LeaseAck(BaseModel):
    lease_id: str
    accepted: bool = True
    ports: list[int] = Field(default_factory=list)

    @field_validator("ports", mode="before")
    @classmethod
    def _none_ports(cls, value: object) -> object:
        return [] if value is None else value
    fabric_ip: str | None = None
    reason: str | None = None


class SlotEvent(BaseModel):
    slot_id: str
    state: SlotState
    exit_code: int | None = None
    result_path: str | None = None
    log_path: str | None = None
    message: str | None = None
    # Reported with RUNNING so the lease reservation can be released and the
    # node's live capacity refreshed in the same transaction.
    cpu_free: int | None = None
    mem_free_mb: int | None = None
    disk_free_gb: int | None = None


# ---------------------------------------------------------------------------
# Client -> Control Plane
# ---------------------------------------------------------------------------


class NodeInfo(BaseModel):
    node_id: str
    hostname: str
    roles: list[str]
    tier: NodeTier
    status: NodeStatus
    os: str
    arch: str
    libc_sig: str
    fabrics: dict[str, str]
    simulators: list[str]
    cpu_total: int
    cpu_reserved: int
    cpu_free: int
    mem_total_mb: int
    mem_reserved_mb: int
    mem_free_mb: int
    disk_free_gb: int
    disk_floor_gb: int
    nice_level: int
    agent_version: str
    last_heartbeat: float
    seconds_since_heartbeat: float


class ClusterVersion(BaseModel):
    deployed_commit: str
    deployed_at: str
    api_version: str


class SlotInfo(BaseModel):
    slot_id: str
    group_id: str
    rank: int
    node_id: str | None
    lease_id: str | None
    fabric_ip: str | None
    allocated_ports: list[int]
    status: SlotState
    exit_code: int | None
    result_path: str | None
    log_path: str | None
    started_at: float | None
    finished_at: float | None


class GroupInfo(BaseModel):
    group_id: str
    exp_id: str
    run_hash: str
    params: dict[str, Any]
    seed: int
    gang_size: int
    cores_per_slot: int
    mem_mb_per_slot: int
    required_fabric: str | None
    required_os: str
    status: GroupState
    cached_from_id: str | None = None
    build_hash: str | None = None
    retry_count: int
    max_retries: int
    metrics: dict[str, Any] | None = None
    created_at: float
    started_at: float | None
    finished_at: float | None
    slots: list[SlotInfo] = Field(default_factory=list)


class ExperimentInfo(BaseModel):
    exp_id: str
    name: str
    sim_type: str
    stream_key: str
    build_profile: str
    status: str
    created_by_host: str
    created_at: float
    finished_at: float | None
    counts: dict[str, int] = Field(default_factory=dict)
    groups: list[GroupInfo] = Field(default_factory=list)


class ExperimentSubmitResponse(BaseModel):
    exp_id: str
    group_count: int
    groups_pending: int


class NodeStateRequest(BaseModel):
    state: Literal["ONLINE", "PAUSED"]


class LogChunk(BaseModel):
    """Incremental stdout/stderr bytes pushed while a slot runs."""

    stream: Literal["stdout", "stderr"] = "stdout"
    data: str
    offset: int | None = None


class BuildEvent(BaseModel):
    """Worker -> Control Plane report for a RUN_BUILD command."""

    build_hash: str
    state: Literal["BUILD_SUCCEEDED", "BUILD_FAILED"]
    object_path: str | None = None
    log_path: str | None = None
    message: str | None = None
