"""Session sequence construction aligned with build_layer3_dataset.py."""

def gap_bucket(previous_timestamp, current_timestamp):
    if previous_timestamp is None:
        return 'GAP_FIRST'
    gap=max(0.0,float(current_timestamp)-float(previous_timestamp))
    # Epoch floats can represent an exact 100ms delta as 0.09999999999999964.
    # Normalize only machine-precision boundary noise, not real sub-ms gaps.
    for boundary in (.1,1.0,5.0,30.0):
        if abs(gap-boundary)<1e-12: gap=boundary; break
    if gap < .1: return 'GAP_LT_100MS'
    if gap < 1: return 'GAP_100MS_1S'
    if gap < 5: return 'GAP_1_5S'
    if gap < 30: return 'GAP_5_30S'
    return 'GAP_GE_30S'

def make_sequence(events):
    ordered=sorted(events,key=lambda e:float(e['timestamp']))
    parts=[]; previous=None
    for event in ordered:
        current=float(event['timestamp'])
        parts.append(f"{gap_bucket(previous,current)} {event['safe_text']}")
        previous=current
    return ' [SEP] '.join(parts), ordered
