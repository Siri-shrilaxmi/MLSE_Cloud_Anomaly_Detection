"""Causal live feature construction matching the supplied training builders."""
from collections import defaultdict, deque
import numpy as np
import pandas as pd
from .contracts import L1_FEATURES,L1_ROLLING_SIGNALS,L2_LOCAL,L2_GRAPH,L2_ROLLING

class L1FeatureStream:
    def __init__(self,limit=60): self.raw=deque(maxlen=limit); self.feature_history=deque(maxlen=limit)
    def add(self,raw):
        # Pod replacement/counter reset invalidates the rate baseline. Keep no fabricated values.
        if self.raw:
            prev=self.raw[-1]
            if raw['pod']!=prev.get('pod') or raw['time']<=prev['time'] or raw['cpu_user']<prev['cpu_user'] or raw['cpu_system']<prev['cpu_system']:
                self.raw.clear(); self.feature_history.clear()
        self.raw.append(raw)
        if len(self.raw)<2: return None
        df=pd.DataFrame(list(self.raw)); dt=df.time.diff()
        user_rate=df.cpu_user.diff()/dt; system_rate=df.cpu_system.diff()/dt
        valid=(dt>0)&(df.cpu_user.diff()>=0)&(df.cpu_system.diff()>=0)
        cpu_user=user_rate.where(valid); cpu_system=system_rate.where(valid); cpu=cpu_user+cpu_system
        mem=df.mem_usage.astype(float); rss=df.mem_rss.astype(float); ws=df.mem_ws.astype(float)
        mem_delta=mem.diff(); mem_growth=mem_delta/dt.where(dt>0)
        cpu_delta=cpu.diff(); accel=mem_growth.diff()/dt.where(dt>0)
        def ratio(a,b): return np.divide(a,b,out=np.full(len(df),np.nan,dtype=float),where=np.asarray(b)!=0)
        feats=pd.DataFrame({'cpu_usage_cores':cpu,'memory_usage_bytes':mem,'memory_rss_bytes':rss,'memory_working_set_bytes':ws,'memory_growth_bytes_per_sec':mem_growth,'cpu_user_cores':cpu_user,'cpu_system_cores':cpu_system,'cpu_usage_delta_cores':cpu_delta,'memory_usage_delta_bytes':mem_delta,'memory_growth_acceleration_bytes_per_sec2':accel,'rss_to_working_set_ratio':ratio(rss,ws),'usage_to_working_set_ratio':ratio(mem,ws)})
        for sig in L1_ROLLING_SIGNALS:
            for w in (3,6,12):
                roll=feats[sig].rolling(w,min_periods=1)
                feats[f'{sig}_rolling_mean_{w}']=roll.mean(); feats[f'{sig}_rolling_std_{w}']=roll.std(ddof=0); feats[f'{sig}_rolling_max_{w}']=roll.max()
        row=feats.iloc[-1]
        if row[L1_FEATURES].isna().any() or not np.isfinite(row[L1_FEATURES].to_numpy(float)).all(): return None
        fd={k:float(row[k]) for k in L1_FEATURES}; self.feature_history.append(fd); return fd

class L2FeatureBuilder:
    def __init__(self,manifest,limit=60):
        self.services=list(manifest['services']); self.edges=[(e['source'],e['target']) for e in manifest['edges']]; self.feature_order=list(manifest['feature_order']); self.hist={s:deque(maxlen=limit) for s in self.services}; self.raw_prev={}
        self.mapping=manifest.get('service_mapping',{})
    def live_to_model_service(self,s):
        if s=='frontend': return 'frontendservice'
        return s
    def reset_services(self, services):
        """Drop temporal history when a Kubernetes pod identity changes."""
        for live_service in services:
            service=self.live_to_model_service(live_service)
            if service in self.hist: self.hist[service].clear()
            self.raw_prev.pop(service,None)

    def make_snapshot(self, timestamp, rates):
        # rates are per live app name (RX/TX bytes/s); map to trained identity names.
        current={self.live_to_model_service(s):{'rx':float(v[0]),'tx':float(v[1]),'total':float(v[0])+float(v[1])} for s,v in rates.items()}
        if set(current)!=set(self.services): return None
        locals_by={}
        for s in self.services:
            rx,tx=current[s]['rx'],current[s]['tx']; total=rx+tx; prev=self.raw_prev.get(s)
            if prev:
                drx=rx-prev['rx']; dtx=tx-prev['tx']; dtotal=total-prev['total']; dt=max(1e-9,timestamp-prev['timestamp'])
            else: drx=dtx=dtotal=0.0; dt=1.0
            # RE2-OB builder averages duplicate timestamps, uses current rate and causal deltas.
            h=list(self.hist[s]); prevmeans={}
            for sig,key in [('rx','network_receive_previous_mean_deviation'),('tx','network_transmit_previous_mean_deviation'),('total','network_total_previous_mean_deviation')]:
                vals=[x[sig] for x in h[-12:]]; prevmeans[key]=(current[s][sig]-float(np.mean(vals))) if vals else 0.0
            row={'network_receive_bytes_per_sec':rx,'network_transmit_bytes_per_sec':tx,'network_total_bytes_per_sec':total,'network_receive_share':rx/total if total>0 else 0.0,'network_receive_delta_bytes_per_sec':drx,'network_transmit_delta_bytes_per_sec':dtx,'network_total_delta_bytes_per_sec':dtotal,'network_receive_change_per_sec':drx/dt,'network_transmit_change_per_sec':dtx/dt,'network_total_change_per_sec':dtotal/dt,**prevmeans}
            for sig,base in [('rx','network_receive_bytes_per_sec'),('tx','network_transmit_bytes_per_sec'),('total','network_total_bytes_per_sec')]:
                vals=[x[sig] for x in h]+[current[s][sig]]
                for w in (3,6,12):
                    a=np.asarray(vals[-w:],float); row[f'{base}_rolling_mean_{w}']=float(a.mean()); row[f'{base}_rolling_std_{w}']=float(a.std(ddof=0)); row[f'{base}_rolling_max_{w}']=float(a.max())
            locals_by[s]=row
        # Training builder uses undirected neighborhood union of incoming/outgoing edges.
        incoming={s:set() for s in self.services}; outgoing={s:set() for s in self.services}
        for a,b in self.edges: outgoing[a].add(b); incoming[b].add(a)
        for s in self.services:
            nb=sorted(incoming[s]|outgoing[s]); row=locals_by[s]
            row['topology_in_degree']=float(len(incoming[s])); row['topology_out_degree']=float(len(outgoing[s]))
            for sig,key in [('network_receive_bytes_per_sec','neighbor_network_receive_mean'),('network_transmit_bytes_per_sec','neighbor_network_transmit_mean'),('network_total_bytes_per_sec','neighbor_network_total_mean')]: row[key]=float(np.mean([locals_by[n][sig] for n in nb])) if nb else 0.0
            for sig,nbkey,outkey in [('network_receive_bytes_per_sec','neighbor_network_receive_mean','network_receive_to_neighbor_ratio'),('network_transmit_bytes_per_sec','neighbor_network_transmit_mean','network_transmit_to_neighbor_ratio'),('network_total_bytes_per_sec','neighbor_network_total_mean','network_total_to_neighbor_ratio')]: row[outkey]=row[sig]/row[nbkey] if row[nbkey]>0 else 0.0
        matrix=[]
        for s in self.services:
            row=locals_by[s]
            for identity in self.services: row[f'service_id__{identity}']=float(s==identity)
            matrix.append([row[f] for f in self.feature_order]); self.hist[s].append({'rx':current[s]['rx'],'tx':current[s]['tx'],'total':current[s]['rx']+current[s]['tx']})
            self.raw_prev[s]={'rx':current[s]['rx'],'tx':current[s]['tx'],'total':current[s]['rx']+current[s]['tx'],'timestamp':timestamp}
        arr=np.asarray(matrix,dtype=float)
        if not np.isfinite(arr).all(): raise ValueError('Layer2 live features contain nonfinite values')
        return arr,locals_by

def feature_history_matrix(history, feature_order):
    """Convert deque of feature dictionaries into ordered numeric rows."""
    return [[float(row[name]) for name in feature_order] for row in history]

