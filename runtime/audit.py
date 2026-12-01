"""Opt-in, append-only model-input and cascade-decision audit records."""
from __future__ import annotations
import json, os, time
from pathlib import Path

AUDIT_ENABLED=os.getenv("MLSE_FEATURE_AUDIT","0").strip().lower() in {"1","true","yes","on"}
AUDIT_PATH=Path(os.getenv("MLSE_AUDIT_PATH",str(Path(__file__).resolve().parents[1]/"logs"/"feature_audit.jsonl")))

def audit_record(layer, record):
    if not AUDIT_ENABLED:
        return
    try:
        AUDIT_PATH.parent.mkdir(parents=True,exist_ok=True)
        payload={"audit_timestamp":time.time(),"layer":layer,**record}
        with AUDIT_PATH.open("a",encoding="utf-8") as f:
            f.write(json.dumps(payload,ensure_ascii=False,allow_nan=False)+"\n")
    except Exception:
        # Audit write failure must not interrupt live inference.
        pass
