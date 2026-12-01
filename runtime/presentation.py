"""Presentation-safe cascade decisions and strict JSON conversion."""
from __future__ import annotations

import math
from collections import deque
from typing import Any

import numpy as np


def cascade_node_status(
    *,
    timestamp: Any,
    now: float,
    model1_gate: Any,
    model2_evaluated: Any,
    model2_flag: Any,
    max_age_seconds: float = 60.0,
) -> str:
    """Return flagged/healthy/unknown without promoting missing data to safe.

    Semantics:
      - fresh M1 negative => healthy (M2 is intentionally skipped)
      - fresh M1 positive + M2 evaluated clean => healthy
      - fresh M1 positive + M2 evaluated anomalous => flagged
      - stale/missing/inconsistent/pending => unknown
    """
    try:
        stamp = float(timestamp)
    except (TypeError, ValueError, OverflowError):
        return "unknown"
    if not math.isfinite(stamp) or not math.isfinite(float(now)):
        return "unknown"
    age = float(now) - stamp
    if age < -5.0 or age > float(max_age_seconds):
        return "unknown"
    if not isinstance(model1_gate, (bool, np.bool_)):
        return "unknown"
    if not bool(model1_gate):
        return "healthy"
    if not isinstance(model2_evaluated, (bool, np.bool_)) or not bool(model2_evaluated):
        return "unknown"
    if not isinstance(model2_flag, (bool, np.bool_)):
        return "unknown"
    return "flagged" if bool(model2_flag) else "healthy"


def json_safe(value: Any) -> Any:
    """Recursively convert runtime values to strict RFC-compliant JSON values.

    Non-finite floats become null rather than breaking the entire /api/state
    response. Model-side NaNs remain untouched in the in-memory feature pipeline.
    """
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, np.generic):
        return json_safe(value.item())
    if isinstance(value, np.ndarray):
        return json_safe(value.tolist())
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, deque)):
        return [json_safe(v) for v in value]
    # Timestamps or custom numeric scalar wrappers should not leak an unserializable
    # Python object into the API. Keep primitive conversions conservative.
    if hasattr(value, "item"):
        try:
            return json_safe(value.item())
        except Exception:
            pass
    raise TypeError(f"Unsupported API state value: {type(value).__name__}")


def normalize_session_id(value: Any) -> str:
    """Canonical key for joining the same session across independently built lists."""
    return str(value or "").strip().casefold()


def reconcile_dashboard_sessions(l3_sessions: Any, main_alerts: Any) -> list[dict[str, Any]]:
    """Build Dashboard 4's complete L3 alert list.

    Dashboard 1's backed alert is authoritative. Session IDs are joined after
    trimming and case-folding so harmless formatting differences cannot leave
    the same session rendered as both BACKED and UNBACKED.
    """
    merged: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for source in (l3_sessions if isinstance(l3_sessions, (list, tuple)) else []):
        if not isinstance(source, dict):
            continue
        sid = normalize_session_id(source.get("session_id"))
        if not sid:
            continue
        if sid not in merged:
            order.append(sid)
        current = merged.get(sid, {})
        merged[sid] = {**current, **source}

    for source in (main_alerts if isinstance(main_alerts, (list, tuple)) else []):
        if not isinstance(source, dict):
            continue
        sid = normalize_session_id(source.get("session_id"))
        if not sid:
            continue
        current = merged.get(sid, {})
        item = {**current, **source, "backed": True}
        item["session_id"] = str(source.get("session_id") or current.get("session_id") or "").strip()
        evidence = source.get("backing") or current.get("backing") or []
        item["backing"] = evidence
        merged[sid] = item
        if sid not in order:
            order.append(sid)

    for sid, item in merged.items():
        if item.get("backing"):
            item["backed"] = True
        else:
            item["backed"] = bool(item.get("backed", False))
    return [merged[sid] for sid in order if sid in merged]
