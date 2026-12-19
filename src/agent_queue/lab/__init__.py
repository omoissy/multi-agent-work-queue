"""Seeded crash-and-replay fault-injection lab for multi-agent work queues."""

from agent_queue.lab.adapters import (
    AuditEntry,
    CommitRecord,
    CompleteResult,
    LeaseClaim,
    NaiveUnfencedQueue,
    QueueAdapter,
    SQLiteLeaseQueue,
    TaskRecord,
)
from agent_queue.lab.faults import SCENARIO_ORDER, SCENARIOS, FaultScenario
from agent_queue.lab.invariants import InvariantResult, check_all_invariants
from agent_queue.lab.replay import (
    RunResult,
    TraceRecorder,
    TraceStep,
    read_trace_jsonl,
    verify_replay,
    write_trace_jsonl,
)
from agent_queue.lab.runner import (
    ADAPTER_FACTORIES,
    MatrixSummary,
    export_dashboard_json,
    format_ascii_matrix,
    run_matrix,
    run_scenario,
)

__all__ = [
    "ADAPTER_FACTORIES",
    "AuditEntry",
    "CommitRecord",
    "CompleteResult",
    "FaultScenario",
    "InvariantResult",
    "LeaseClaim",
    "MatrixSummary",
    "NaiveUnfencedQueue",
    "QueueAdapter",
    "RunResult",
    "SCENARIOS",
    "SCENARIO_ORDER",
    "SQLiteLeaseQueue",
    "TaskRecord",
    "TraceRecorder",
    "TraceStep",
    "check_all_invariants",
    "export_dashboard_json",
    "format_ascii_matrix",
    "read_trace_jsonl",
    "run_matrix",
    "run_scenario",
    "verify_replay",
    "write_trace_jsonl",
]
