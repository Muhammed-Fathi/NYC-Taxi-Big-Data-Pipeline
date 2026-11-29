"""Lightweight run manifest for artifact identity and provenance (R3-05).

Each pipeline execution gets a **unique execution ID**. Every stage records its
artifacts (with fingerprints) under that execution ID. The validator checks that
all stages belong to the same execution, so stale artifacts from a previous run
can never satisfy a new execution's validation.

The manifest is intentionally small and human-readable. It records:

* ``execution_id`` — unique per pipeline run (UUID4 prefix).
* ``data_source`` / ``mode`` / ``use_fixture`` — source identity.
* ``input_fingerprint`` — a fingerprint of the input dataset (row counts).
* ``stages`` — per-stage entries with artifact fingerprints and completion status.

Atomic writes (temp file + ``os.replace``) prevent corruption from interrupted
saves (R3-04).
"""
from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from src import config


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _atomic_write(path: Path, data: str) -> None:
    """Write to a temp file then ``os.replace`` into place (atomic, R3-04)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), suffix=".tmp", prefix=path.stem + "_")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(data)
        os.replace(tmp, str(path))
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def new_execution(input_fingerprint: dict[str, Any] | None = None) -> str:
    """Initialize a fresh manifest for a new pipeline execution (R3-05).

    This MUST be called at the start of the first pipeline stage (batch
    processing) so that every subsequent stage belongs to the same execution.
    Returns the new execution ID.
    """
    exec_id = uuid4().hex[:12]
    manifest = {
        "execution_id": exec_id,
        "data_source": config.data_source_label(),
        "mode": config.data_mode(),
        "use_fixture": config.use_fixture(),
        "created_at": _now(),
        "input_fingerprint": input_fingerprint or {},
        "stages": {},
        "last_updated": _now(),
    }
    _atomic_write(config.MANIFEST_PATH, json.dumps(manifest, indent=2, default=str))
    return exec_id


def current_execution_id() -> str | None:
    """Return the execution ID of the current manifest, or None if absent."""
    m = load_manifest()
    return m.get("execution_id")


def record_stage(stage: str, details: dict[str, Any]) -> dict[str, Any]:
    """Record (or update) a stage entry in the run manifest.

    The stage inherits the manifest's execution ID. If no manifest exists
    (e.g., a stage is run standalone without batch having initialized one), a
    new execution is started automatically.
    """
    config.ensure_dirs()
    manifest = load_manifest()
    exec_id = manifest.get("execution_id")
    if not exec_id:
        # No execution initialized — start one (standalone stage run).
        new_execution()
        manifest = load_manifest()
        exec_id = manifest["execution_id"]
    entry = {
        "stage": stage,
        "execution_id": exec_id,
        "data_source": config.data_source_label(),
        "mode": config.data_mode(),
        "use_fixture": config.use_fixture(),
        "recorded_at": _now(),
        "status": "completed",
    }
    entry.update(details)
    manifest["stages"][stage] = entry
    manifest["last_updated"] = _now()
    _atomic_write(config.MANIFEST_PATH, json.dumps(manifest, indent=2, default=str))
    return entry


def load_manifest() -> dict[str, Any]:
    """Load the run manifest (empty structure if absent)."""
    if config.MANIFEST_PATH.exists():
        try:
            data = json.loads(config.MANIFEST_PATH.read_text())
            if "stages" in data:
                return data
        except Exception:
            pass
    return {"stages": {}, "last_updated": None}


def stages_consistent() -> tuple[bool, str]:
    """Check that all recorded stages share the same execution ID and source.

    R3-05: This prevents stale artifacts from a previous execution from
    satisfying validation — every stage must belong to the same execution.
    """
    manifest = load_manifest()
    stages = manifest.get("stages", {})
    if not stages:
        return False, "no stages recorded in manifest"
    exec_id = manifest.get("execution_id")
    if not exec_id:
        return False, "manifest has no execution_id"
    # Every stage must share the manifest's execution ID.
    for name, entry in stages.items():
        if entry.get("execution_id") != exec_id:
            return False, (
                f"execution mismatch: stage '{name}' has execution_id="
                f"{entry.get('execution_id')!r} but manifest has {exec_id!r} "
                f"(stale artifact from a previous run)")
    # Source consistency across stages.
    keys = ("data_source", "mode", "use_fixture")
    first = next(iter(stages.values()))
    for name, entry in stages.items():
        for k in keys:
            if entry.get(k) != first.get(k):
                return False, (
                    f"source mismatch: stage '{name}' has {k}={entry.get(k)!r} "
                    f"but first stage has {k}={first.get(k)!r}")
    return True, f"all {len(stages)} stages consistent: exec={exec_id}, {first.get('data_source')}"


def required_stages() -> tuple[str, ...]:
    """The stages that must be present for a complete pipeline run."""
    return ("batch", "ml", "streaming")
