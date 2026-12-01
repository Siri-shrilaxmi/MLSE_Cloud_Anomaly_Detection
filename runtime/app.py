from __future__ import annotations
import os,sys,time,asyncio,json,logging,hashlib
from collections import defaultdict
from pathlib import Path
import numpy as np
from fastapi import FastAPI
from fastapi.responses import HTMLResponse,JSONResponse
from fastapi.staticfiles import StaticFiles

ROOT=Path(__file__).resolve().parents[1]
MLSE_ROOT=ROOT/'mlse'
sys.path.insert(0,str(ROOT))
# Training-source feature extraction is reused verbatim for Layer 3 session feature parity.
from source_training.layer3.train_layer3 import extract_features as l3_extract_features
from runtime.models import ModelStore
from runtime.features import L1FeatureStream,L2FeatureBuilder,feature_history_matrix
from runtime.collector import Kubectl,LiveCollector,SERVICES,to_epoch
from runtime.contracts import load_manifest,L1_FEATURES
from runtime.session_sequence import make_sequence
from runtime.audit import audit_record
from runtime.presentation import cascade_node_status, json_safe, reconcile_dashboard_sessions

logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
app=FastAPI(title='MLSE Live Fresh',version='1.0.0')
app.mount('/static',StaticFiles(directory=str(ROOT/'web')),name='static')

STATE={'started':False,'status':'starting','last_update':None,'errors':[],'layer_errors':{'layer1':[],'layer2':[],'layer3':[]},'model_status':'loading','infra_nodes':[],'network_nodes':[],'l3_sessions':[],'dashboard4_sessions':[],'main_alerts':[],'topology':[],'l1_flags':[],'l2_flags':[],'l3_flags':[],'collector_errors':{},'layer_state':{},'diagnostics':{'layer1':{},'layer2':{},'layer3':{}}}
EVENTS=defaultdict(list); SESSION_ALERTS={}; L1_STREAMS={s:L1FeatureStream() for s in SERVICES}; L1_HISTORY={s:[] for s in SERVICES}; L1_FLAGS=[]; L2_FLAGS=[]; L3_FLAGS=[]
KUBE=Kubectl(); COLLECTOR=LiveCollector(KUBE); MODELS=None; L2BUILDER=None; MANIFEST=None
POLL=float(os.getenv('MLSE_POLL_SECONDS','1.0')); LOG_SINCE=os.getenv('MLSE_LOG_SINCE','5s')
BACKING_WINDOW_SECONDS=float(os.getenv('MLSE_BACKING_WINDOW_SECONDS','30'))

@app.get('/',response_class=HTMLResponse)
def root(): return HTMLResponse((ROOT/'web/index.html').read_text(encoding='utf-8'), headers={'Cache-Control':'no-store, max-age=0', 'Pragma':'no-cache'})
@app.get('/api/state')
def api_state():
    # Reconcile Dashboard 4 at the API boundary on every poll, not only during
    # the background collector refresh. Dashboard 1's backed alert is the
    # authoritative record for a confirmed cross-layer session. This protects
    # against a stale L3-only copy surviving in the in-memory presentation list.
    payload = dict(STATE)
    # Rebuild from the current L3 list on every request. Do not trust a cached
    # dashboard4_sessions copy: Dashboard 1's backed alerts are authoritative.
    # Include the prior Dashboard 4 list as a secondary source so retained cards
    # are not lost during a transient collector refresh, then merge Dashboard 1.
    l3_sources = list(payload.get('l3_sessions') or []) + list(payload.get('dashboard4_sessions') or [])
    payload['dashboard4_sessions'] = reconcile_dashboard_sessions(
        l3_sources,
        payload.get('main_alerts') or [],
    )
    payload['dashboard4_backed_session_ids'] = sorted({
        str(item.get('session_id') or '').strip()
        for item in payload.get('main_alerts', [])
        if isinstance(item, dict) and (item.get('backed') or item.get('backing'))
        and str(item.get('session_id') or '').strip()
    } | {
        str(item.get('session_id') or '').strip()
        for item in payload['dashboard4_sessions']
        if item.get('backed') and str(item.get('session_id') or '').strip()
    })
    # Injector progress/status is deliberately excluded from the model dashboard API.
    # Layer-3 training features intentionally contain NaN when a session has no
    # duration observation. Convert those values to JSON null at the API boundary
    # so one missing feature never takes down the complete dashboard state.
    return JSONResponse(content=json_safe(payload), headers={'Cache-Control':'no-store, no-cache, must-revalidate', 'Pragma':'no-cache', 'Expires':'0'})
@app.get('/api/diagnostics')
def api_diagnostics():
    payload=dict(STATE.get('diagnostics',{}))
    payload['_runtime']={'status':STATE.get('status'),'last_update':STATE.get('last_update'),
                         'layer_state':STATE.get('layer_state',{}),
                         'layer_errors':STATE.get('layer_errors',{}),
                         'collector_errors':STATE.get('collector_errors',{}),
                         'backing_window_seconds':BACKING_WINDOW_SECONDS}
    return JSONResponse(content=json_safe(payload), headers={'Cache-Control':'no-store'})
@app.get('/api/health')
def health(): return {'status':STATE['status'],'models':STATE['model_status'],'last_update':STATE['last_update'],'errors':STATE['errors']}

async def process_l1(raws):
    global L1_FLAGS
    for service,raw in raws.items():
        feat=L1_STREAMS[service].add(raw)
        if feat is None: continue
        hist=L1_STREAMS[service].feature_history
        p1,gate=MODELS.predict_l1_hgb(feat)
        result={'service':service,'timestamp':raw['time'],'pod':raw['pod'],'m1prob':float(p1),'m1gate':bool(gate),'m2evaluated':False,'m2prob':None,'flag':False,'m2reason':None}
        seq=None
        if gate:
            # Score immediately using the available causal history. The training
            # script left-pads short histories by repeating their earliest
            # transformed observation, so Model 2 can retain its trained
            # [1, sequence_length, features] input shape without waiting for
            # 30 live polling intervals.
            seq=feature_history_matrix(hist,getattr(MODELS,'l1features',L1_FEATURES))
            if seq:
                p2,flag=MODELS.predict_l1_lstm(seq)
                result.update(m2evaluated=True,m2prob=float(p2),flag=bool(flag),m2reason='evaluated')
                if flag:
                    L1_FLAGS.append({'service':service,'timestamp':raw['time'],'probability':float(p2),'pod':raw['pod'],'model':'L1 Model 2 LSTM'})
            else:
                result['m2reason']='no_valid_feature_rows'
        else:
            result['m2reason']='m1_gate_false'
        # Full ordered feature inputs and gate state are available through the
        # diagnostics API and optional JSONL audit, never rendered as dashboard flags.
        ordered=getattr(MODELS,'l1features',L1_FEATURES)
        diag={'timestamp':raw['time'],'pod':raw['pod'],'raw':{k:raw[k] for k in ('cpu_user','cpu_system','mem_usage','mem_rss','mem_ws')},
              'feature_count':len(ordered),'feature_names':list(ordered),'feature_values':{k:float(feat[k]) for k in ordered},
              'm1_probability':float(p1),'m1_gate':bool(gate),'m2_evaluated':bool(result['m2evaluated']),
              'm2_reason':result['m2reason'],'m2_probability':result['m2prob'],'m2_flag':bool(result['flag']),
              'm2_input_shape':[1,int(MODELS.l1seq),len(ordered)] if result['m2evaluated'] else None,
              'sequence_rows_available':len(hist),'m2_input':getattr(MODELS,'last_l1_input_info',None) if result['m2evaluated'] else None}
        STATE['diagnostics']['layer1'][service]=diag
        audit_record('layer1',{'service':service,'timestamp':raw['time'],'feature_names':list(ordered),'feature_values':diag['feature_values'],
            'm1_probability':float(p1),'m1_gate':bool(gate),'m2_evaluated':bool(result['m2evaluated']),
            'm2_reason':result['m2reason'],'m2_probability':result['m2prob'],'m2_flag':bool(result['flag']),
            'm2_input_shape':diag['m2_input_shape'],'m2_input':diag['m2_input']})
        # Graphs consume Model 2 only. Gate diagnostics are separate.
        STATE['layer_state'].setdefault('layer1',{})[service]={
            'timestamp':raw['time'], 'model1_gate':bool(gate),
            'model2_evaluated':bool(result['m2evaluated']),
            'model2_flag':bool(result['flag']), 'model2_probability':result['m2prob'],
            'decision':'anomaly' if result['flag'] else ('safe' if not gate or result['m2evaluated'] else 'pending')
        }
    L1_FLAGS[:]=[f for f in L1_FLAGS if time.time()-f['timestamp']<1800]

async def process_l2(timestamp,rates,errors):
    global L2_FLAGS
    if not rates or set(rates)!=set(SERVICES): return False
    arr,feature_rows=L2BUILDER.make_snapshot(timestamp,rates)
    if arr is None:return False
    feature_order=L2BUILDER.feature_order
    p1,gate=MODELS.predict_l2_rf(arr,feature_order)
    if np.any(gate): p2=MODELS.predict_l2_sage(arr.copy(),feature_order,gate)
    else: p2=np.zeros(len(gate),float)
    result=[]; diagnostics={}
    for i,service in enumerate(L2BUILDER.services):
        live='frontend' if service=='frontendservice' else service
        m2_eval=bool(gate[i])
        m2prob=float(p2[i]) if m2_eval else None
        flagged=bool(m2_eval and m2prob>=MODELS.l2threshold)
        item={'service':live,'timestamp':timestamp,'m2evaluated':m2_eval,'m2prob':m2prob,'flag':flagged}
        item['m1gate']=bool(gate[i])
        item['decision']='anomaly' if flagged else ('safe' if not gate[i] or m2_eval else 'pending')
        result.append(item)
        row_values={name:float(arr[i,j]) for j,name in enumerate(feature_order)}
        diagnostics[live]={'timestamp':timestamp,'feature_count':len(feature_order),'feature_names':list(feature_order),
            'feature_values':row_values,'m1_probability':float(p1[i]),'m1_gate':bool(gate[i]),
            'm2_evaluated':m2_eval,'m2_reason':'evaluated' if m2_eval else 'm1_gate_false',
            'm2_probability':m2prob,'m2_flag':flagged,'m2_input_shape':[1,len(L2BUILDER.services),len(feature_order)] if m2_eval else None,
            'm2_scored_node_index':i if m2_eval else None}
        audit_record('layer2',{'service':live,'timestamp':timestamp,'feature_names':list(feature_order),'feature_values':row_values,
            'm1_probability':float(p1[i]),'m1_gate':bool(gate[i]),'m2_evaluated':m2_eval,
            'm2_reason':'evaluated' if m2_eval else 'm1_gate_false','m2_probability':m2prob,'m2_flag':flagged,
            'graph_input_shape':[1,len(L2BUILDER.services),len(feature_order)] if m2_eval else None})
        if flagged:L2_FLAGS.append({'service':live,'timestamp':timestamp,'probability':m2prob,'model':'L2 Model 2 GraphSAGE'})
    graph_input=getattr(MODELS,'last_l2_input_info',None) if np.any(gate) else None
    STATE['diagnostics']['layer2']={'timestamp':timestamp,'node_order':list(L2BUILDER.services),'feature_order':list(feature_order),
        'nodes':diagnostics,'graphsage_input':graph_input}
    if graph_input is not None:
        audit_record('layer2_graphsage_input',{'timestamp':timestamp,'graphsage_input':graph_input,'m1_gate_mask':np.asarray(gate,dtype=bool).tolist(),'m1_probabilities':np.asarray(p1,dtype=float).tolist()})
    STATE['layer_state']['layer2']={'snapshot_timestamp':timestamp,'services':result,'m2_invoked':bool(np.any(gate))}
    L2_FLAGS[:]=[f for f in L2_FLAGS if time.time()-f['timestamp']<1800]
    return True

async def process_l3_events(events):
    global L3_FLAGS,SESSION_ALERTS
    changed=set()
    for ev in events:
        sid=ev['session_id']; EVENTS[sid].append(ev); EVENTS[sid].sort(key=lambda x:x['timestamp']); changed.add(sid)
        # Preserve the complete session sequence used by training; truncation at
        # an arbitrary 250 events changes TinyBERT's actual inference input.
    # Evaluate only sessions receiving new correlated log events. Avoid repeatedly
    # rerunning TinyBERT on unchanged session text during every collector tick.
    for sid in list(EVENTS):
        evs=EVENTS[sid]
        if not evs: continue
        tnow=time.time(); start=min(e['timestamp'] for e in evs); end=max(e['timestamp'] for e in evs)
        if tnow-end>1800: EVENTS.pop(sid,None); SESSION_ALERTS.pop(sid,None); STATE['diagnostics']['layer3'].pop(sid,None); continue
        if sid not in changed: continue
        text,evs=make_sequence(evs)
        services=sorted(set(e['service'] for e in evs))
        row={'session_id':sid,'event_count':len(evs),'services':services,'start_timestamp':start,'end_timestamp':end,'sequence_text':text}
        feats=l3_extract_features(row)
        p1,gate=MODELS.predict_l3_hgb(feats)
        alert={'session_id':sid,'event_count':len(evs),'services':services,'start_timestamp':start,'end_timestamp':end,'sequence_text':text,'m1_probability':p1,'m1_flag':gate,'m2_evaluated':False,'m2_probability':None,'m2_flag':False,'anomaly_type':'live_unlabelled'}
        tiny_info=None
        if gate:
            p2,flag=MODELS.predict_tinybert(text); alert.update(m2_evaluated=True,m2_probability=float(p2),m2_flag=bool(flag))
            tiny_info=getattr(MODELS,'last_tinybert_input_info',None)
        l3model=getattr(MODELS,'l3hgb',None)
        feature_columns=list(l3model.get('feature_columns',list(feats.keys()))) if isinstance(l3model,dict) else list(feats.keys())
        diag={'session_id':sid,'event_count':len(evs),'services':services,'sequence_length':len(text),
              'sequence_sha256':hashlib.sha256(text.encode('utf-8')).hexdigest(),'feature_count':len(feature_columns),
              'feature_names':feature_columns,'feature_values':{k:float(feats.get(k,0.0)) for k in feature_columns},
              'm1_probability':float(p1),'m1_gate':bool(gate),'m2_evaluated':bool(alert['m2_evaluated']),
              'm2_reason':'evaluated' if gate else 'm1_gate_false','m2_probability':alert['m2_probability'],
              'm2_flag':bool(alert['m2_flag']),'tinybert_input':tiny_info}
        STATE['diagnostics']['layer3'][sid]=diag
        audit_record('layer3',{'session_id':sid,'event_count':len(evs),'services':services,'sequence_length':len(text),
            'sequence_sha256':diag['sequence_sha256'],'feature_names':feature_columns,'feature_values':diag['feature_values'],
            'm1_probability':float(p1),'m1_gate':bool(gate),'m2_evaluated':bool(alert['m2_evaluated']),
            'm2_reason':diag['m2_reason'],'m2_probability':alert['m2_probability'],'m2_flag':bool(alert['m2_flag']),
            'tinybert_input':tiny_info})
        SESSION_ALERTS[sid]=alert
    L3_FLAGS[:]=[a.copy() for a in SESSION_ALERTS.values() if a.get('m2_flag') and time.time()-a['end_timestamp']<1800]

def retained_confirmed_flag(service, flags, decision_timestamp, now, retention_seconds=1800):
    """Return the latest retained M2 flag unless a newer decision superseded it."""
    latest = next((f for f in reversed(flags)
                   if f.get('service') == service
                   and 0 <= now-float(f.get('timestamp', 0)) <= retention_seconds), None)
    if latest is None:
        return None
    try:
        decision_ts = float(decision_timestamp)
    except (TypeError, ValueError, OverflowError):
        decision_ts = float('-inf')
    # A later clean/pending decision supersedes an older red alert. If the last
    # observed decision is the same event as the M2 flag, retain red for 30 min.
    return latest if float(latest['timestamp']) >= decision_ts - 1e-6 else None


async def refresh_state():
    now=time.time(); l1nodes=[]; l2nodes=[]; main=[]
    # A Model 1 non-flag is a SAFE screening decision and must be green.
    # Model 2 is required only to confirm a Model 1 positive; while that
    # confirmation sequence is warming up, the node remains unknown/pending.
    l1state=STATE.get('layer_state',{}).get('layer1',{})
    for s in SERVICES:
        item=l1state.get(s) or {}
        try: recent=bool(item and 0 <= now-float(item.get('timestamp')) <= 60)
        except (TypeError,ValueError,OverflowError): recent=False
        status=cascade_node_status(timestamp=item.get('timestamp'),now=now,
            model1_gate=item.get('model1_gate'),model2_evaluated=item.get('model2_evaluated'),
            model2_flag=item.get('model2_flag')) if item else 'unknown'
        retained=retained_confirmed_flag(s,L1_FLAGS,item.get('timestamp') if item else None,now)
        if status=='unknown' and retained is not None:
            status='flagged'
        flag=status=='flagged'
        l1nodes.append({'id':s,'label':s,'status':status,'flag':retained if flag else None,
                        'model2_evaluated':bool(item.get('model2_evaluated')),'decision':item.get('decision','unknown') if recent else 'stale'})
    # Same cascade semantics for Layer 2: RF-negative nodes are SAFE/green;
    # RF-positive nodes are green only after a clean GraphSAGE confirmation.
    l2state=STATE.get('layer_state',{}).get('layer2',{}); l2services={x['service']:x for x in l2state.get('services',[])}
    for s in SERVICES:
        item=l2services.get(s) or {}
        try: recent=bool(item and 0 <= now-float(item.get('timestamp')) <= 60)
        except (TypeError,ValueError,OverflowError): recent=False
        status=cascade_node_status(timestamp=item.get('timestamp'),now=now,
            model1_gate=item.get('m1gate'),model2_evaluated=item.get('m2evaluated'),
            model2_flag=item.get('flag')) if item else 'unknown'
        retained=retained_confirmed_flag(s,L2_FLAGS,item.get('timestamp') if item else None,now)
        if status=='unknown' and retained is not None:
            status='flagged'
        flag=status=='flagged'
        l2nodes.append({'id':s,'label':s,'status':status,'flag':retained if flag else None,
                        'model2_evaluated':bool(item.get('m2evaluated')),'decision':item.get('decision','unknown') if recent else 'stale'})
    # Recompute backing for every retained L3 alert on every refresh. A session
    # may first appear unbacked and become backed later when a time-correlated
    # L1/L2 Model 2 verdict arrives. Dashboard 4 must receive this refreshed
    # state, not the original L3 alert object.
    all_l3_sessions=[]
    for session in L3_FLAGS:
        back=[]
        for layer,flags in [('infrastructure',L1_FLAGS),('network',L2_FLAGS)]:
            for f in flags:
                if (f['service'] in session['services']
                        and session['start_timestamp']-BACKING_WINDOW_SECONDS <= f['timestamp'] <= session['end_timestamp']+BACKING_WINDOW_SECONDS):
                    back.append({'layer':layer,'service':f['service'],'timestamp':f['timestamp'],'probability':f['probability']})
        s=session.copy()
        s['backed']=bool(back)
        s['backing']=back
        all_l3_sessions.append(s)
        if back:
            main.append(s.copy())
    # Dashboard 4 is a union of all L3 Model-2 alerts and Dashboard 1's
    # confirmed-backed alerts. Dashboard 1 is authoritative for the backed
    # state, so both views cannot disagree for the same session.
    dashboard4_sessions = reconcile_dashboard_sessions(all_l3_sessions, main)
    STATE.update({'started':True,'status':'running','last_update':now,'infra_nodes':l1nodes,
        'network_nodes':l2nodes,'l3_sessions':all_l3_sessions,'dashboard4_sessions':dashboard4_sessions,'main_alerts':main,
        'topology':[{'source':('frontend' if a=='frontendservice' else a),'target':('frontend' if b=='frontendservice' else b)} for a,b in L2BUILDER.edges],
        'l1_flags':L1_FLAGS[-100:],'l2_flags':L2_FLAGS[-100:],'l3_flags':L3_FLAGS[-100:]})

async def run_layer1_loop():
    while True:
        try:
            raws=await asyncio.to_thread(COLLECTOR.collect_l1)
            await process_l1(raws)
            STATE['layer_errors']['layer1']=[]
        except Exception as e:
            STATE['layer_errors']['layer1']=[f'Collector/inference: {e}']
            logging.warning('L1 collection/inference error %s',e)
        await asyncio.sleep(POLL)

async def run_layer2_loop():
    while True:
        try:
            ts,rates,errors=await asyncio.to_thread(COLLECTOR.collect_l2_rates)
            STATE.setdefault('collector_errors',{})['layer2']=errors
            if COLLECTOR.pod_changes: L2BUILDER.reset_services(COLLECTOR.pod_changes)
            if len(rates)==len(SERVICES):
                await process_l2(ts,rates,errors)
                STATE['layer_errors']['layer2']=[]
            else:
                STATE['layer_errors']['layer2']=['Incomplete network telemetry sample; Model 2 not evaluated']
        except Exception as e:
            STATE['layer_errors']['layer2']=[f'Collector/inference: {e}']
            logging.warning('L2 collection/inference error %s',e)
        await asyncio.sleep(POLL)

async def run_layer3_loop():
    while True:
        try:
            events=await asyncio.to_thread(COLLECTOR.collect_l3,LOG_SINCE)
            STATE.setdefault('collector_errors',{})['layer3_logs']=COLLECTOR.log_errors
            await process_l3_events(events)
            STATE['layer_errors']['layer3']=[]
        except Exception as e:
            STATE['layer_errors']['layer3']=[f'Collector/inference: {e}']
            logging.warning('L3 collection/inference error %s',e)
        await asyncio.sleep(POLL)

async def run_state_refresh_loop():
    while True:
        try: await refresh_state()
        except Exception as e: logging.warning('Dashboard state refresh error %s',e)
        await asyncio.sleep(POLL)

async def run_loop():
    global MODELS,L2BUILDER,MANIFEST
    try:
        MODELS=ModelStore(MLSE_ROOT).load()
        MANIFEST=load_manifest(MLSE_ROOT/'layer2_infrastructure/data/processed/feature_manifest.json')
        L2BUILDER=L2FeatureBuilder(MANIFEST)
        STATE['model_status']='ready'; STATE['status']='running'
    except Exception as e:
        STATE['model_status']='error'; STATE['status']='model_error'; STATE['errors']=[str(e)]; logging.exception('Model startup failed'); return
    # Independent layer loops: a slow or unavailable collector never stalls the
    # other layers' inference cadence or prevents their dashboard updates.
    await asyncio.gather(run_layer1_loop(),run_layer2_loop(),run_layer3_loop(),run_state_refresh_loop())

@app.on_event('startup')
async def startup():
    asyncio.create_task(run_loop())
