"""Training-source-derived feature contracts used by the live runtime."""
from pathlib import Path
import json

L1_BASE = ["cpu_usage_cores","memory_usage_bytes","memory_rss_bytes","memory_working_set_bytes","memory_growth_bytes_per_sec"]
L1_CPU = ["cpu_user_cores","cpu_system_cores"]
L1_DERIVED = ["cpu_usage_delta_cores","memory_usage_delta_bytes","memory_growth_acceleration_bytes_per_sec2","rss_to_working_set_ratio","usage_to_working_set_ratio"]
L1_ROLLING_SIGNALS = ["cpu_usage_cores","memory_usage_bytes","memory_growth_bytes_per_sec"]
L1_FEATURES = L1_BASE + L1_CPU + L1_DERIVED + [f"{s}_rolling_{stat}_{w}" for s in L1_ROLLING_SIGNALS for w in (3,6,12) for stat in ("mean","std","max")]
L2_LOCAL = ["network_receive_bytes_per_sec","network_transmit_bytes_per_sec","network_total_bytes_per_sec","network_receive_share","network_receive_delta_bytes_per_sec","network_transmit_delta_bytes_per_sec","network_total_delta_bytes_per_sec","network_receive_change_per_sec","network_transmit_change_per_sec","network_total_change_per_sec","network_receive_previous_mean_deviation","network_transmit_previous_mean_deviation","network_total_previous_mean_deviation"]
L2_GRAPH = ["topology_in_degree","topology_out_degree","neighbor_network_receive_mean","neighbor_network_transmit_mean","neighbor_network_total_mean","network_receive_to_neighbor_ratio","network_transmit_to_neighbor_ratio","network_total_to_neighbor_ratio"]
L2_ROLLING = [f"{s}_rolling_{stat}_{w}" for s in ("network_receive_bytes_per_sec","network_transmit_bytes_per_sec","network_total_bytes_per_sec") for w in (3,6,12) for stat in ("mean","std","max")]

def load_manifest(path: Path):
    m=json.loads(path.read_text(encoding="utf-8"))
    assert len(m["feature_order"])==58
    return m


def rolling_stats(history, current, windows, signals, stat):
    import numpy as np
    vals=list(history)+[current]
    out={}
    for w in windows:
        arr=np.asarray(vals[-w:],dtype=float)
        if stat=="mean": v=float(arr.mean())
        elif stat=="std": v=float(arr.std(ddof=0))
        else: v=float(arr.max())
        out[v]=v
    return out
