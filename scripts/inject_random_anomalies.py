#!/usr/bin/env python3
"""Continuous, parallel anomaly injector for the MLSE live demonstration.

The scheduler emits short, overlapping L1/L2/L3 stimuli until Ctrl+C. Injection
metadata is written only to ground-truth files and is never passed to inference.
"""
from __future__ import annotations
import argparse, json, random, re, signal, subprocess, threading, time, uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin
import requests

PRODUCT_IDS = ['OLJCESPC7Z','66VCHSJNUP','0PUK6V6EV0','6E92ZMYYFZ','LS4PSXUNUM','1YMWWN1N4O','2ZYFJ3GM2N']
PATH_PROBES = ['/admin','/.env','/wp-login.php','/config','/server-status','/api/debug','/backup','/phpmyadmin','/.git/config','/robots.txt','/actuator','/console']
TYPES = ['rapid_request_burst','path_enumeration','product_scraping']
ALL_SERVICES = {'adservice','cartservice','checkoutservice','currencyservice','emailservice','frontend','paymentservice','productcatalogservice','recommendationservice','shippingservice'}
L3_SERVICES = {'frontend','cartservice','checkoutservice'}
PATTERN_WEIGHTS = {'rapid_request_burst': 0.40, 'path_enumeration': 0.30, 'product_scraping': 0.30}
# All seven combinations are possible; weights favor visible, mixed activity.
MIXED_MODES = [('l3',), ('l1',), ('l2',), ('l1','l2'), ('l3','l1'), ('l3','l2'), ('l3','l1','l2')]
MODE_WEIGHTS = [0.12, 0.12, 0.12, 0.12, 0.20, 0.16, 0.16]


def getargs():
    p=argparse.ArgumentParser(description='Continuously inject randomized parallel MLSE L1/L2/L3 anomalies until Ctrl+C')
    p.add_argument('--url',required=True,help='Online Boutique frontend URL')
    p.add_argument('--cookie-name',default='shop_session-id')
    p.add_argument('--min-gap',type=float,default=2.0,help='minimum seconds between new mixed injection events')
    p.add_argument('--max-gap',type=float,default=3.5,help='maximum seconds between new mixed injection events')
    p.add_argument('--l3-window-seconds',type=int,default=18,help='keep each L3 session active this long')
    p.add_argument('--l1-cpu-duration',type=int,default=18)
    p.add_argument('--l2-traffic-duration',type=int,default=18)
    p.add_argument('--workers',type=int,default=24,help='shared worker pool for concurrent injection tasks')
    p.add_argument('--diagnostics-url',default='http://127.0.0.1:8000/api/diagnostics')
    p.add_argument('--state-url',default='http://127.0.0.1:8000/api/state')
    p.add_argument('--diagnostics-file',default='logs/injection_diagnostics.jsonl')
    p.add_argument('--ground-truth',default='logs/injection_ground_truth.jsonl')
    p.add_argument('--poll-seconds',type=float,default=1.0,help='diagnostics sampling interval')
    p.add_argument('--seed',type=int,default=None)
    p.add_argument('--backing-window-seconds',type=float,default=30.0)
    p.add_argument('--max-active-events',type=int,default=8,help='maximum concurrently active mixed events')
    return p.parse_args()


def utcnow(): return datetime.now(timezone.utc).isoformat()


def append_jsonl(path,record,lock=None):
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    if lock:
        with lock:
            with path.open('a',encoding='utf-8') as f: f.write(json.dumps(record,ensure_ascii=False,allow_nan=False)+'\n')
    else:
        with path.open('a',encoding='utf-8') as f: f.write(json.dumps(record,ensure_ascii=False,allow_nan=False)+'\n')


def inject_pattern(session_id,typ,base,cookie_name,rng):
    if typ=='rapid_request_burst': paths,gaps=['/']*20,[0.08]*20
    elif typ=='path_enumeration':
        paths=rng.sample(PATH_PROBES,k=rng.randint(6,len(PATH_PROBES))); gaps=[0.18]*len(paths)
    elif typ=='product_scraping':
        paths=[f'/product/{x}' for x in rng.sample(PRODUCT_IDS,k=rng.randint(4,len(PRODUCT_IDS)))]; gaps=[0.22]*len(paths)
    else: raise ValueError(typ)
    sent=[]
    for path,gap in zip(paths,gaps):
        response=None; error=None; attempts=0
        for attempts in range(1,4):
            try:
                response=requests.get(urljoin(base.rstrip('/')+'/',path.lstrip('/')),cookies={cookie_name:session_id},timeout=3,allow_redirects=False); error=None; break
            except requests.RequestException as exc:
                error=str(exc)
                if attempts<3: time.sleep(0.15*attempts)
        delivered=response is not None
        sent.append({'path':path,'status':response.status_code if delivered else None,'attempts':attempts,'delivered':delivered,'http_success':bool(delivered and 200<=response.status_code<400),'error':error})
        if gap: time.sleep(gap)
    return sent


def run_kubectl(*args,timeout=30):
    return subprocess.run(['kubectl',*args],text=True,capture_output=True,timeout=timeout)


def running_probe_pod(service):
    r=run_kubectl('get','pods','-n','default','-l',f'app={service}','-o','json')
    if r.returncode: raise RuntimeError(r.stderr.strip() or r.stdout.strip())
    ready=[]
    for pod in json.loads(r.stdout).get('items',[]):
        if pod.get('status',{}).get('phase')!='Running': continue
        names={c.get('name') for c in pod.get('spec',{}).get('containers',[])}
        side=next((c for c in pod.get('status',{}).get('containerStatuses',[]) if c.get('name')=='mlse-netprobe'),None)
        pod_ready=any(c.get('type')=='Ready' and c.get('status')=='True' for c in pod.get('status',{}).get('conditions',[]))
        if 'mlse-netprobe' in names and side and side.get('ready') is True and pod_ready: ready.append(pod)
    if not ready: raise RuntimeError(f'{service} has no Running+Ready pod with a Ready mlse-netprobe sidecar')
    return sorted(ready,key=lambda x:x['metadata']['name'])[0]['metadata']['name']

def running_probe_pods():
    """Resolve all ten Ready network sidecars in one Kubernetes API request.

    Layer 2's trained graph expects the complete ten-service topology. Do not
    silently inject into a partial topology or claim L2 inference can run with
    a missing service.
    """
    r=run_kubectl('get','pods','-n','default','-o','json')
    if r.returncode: raise RuntimeError(r.stderr.strip() or r.stdout.strip())
    ready_by_service={service:[] for service in ALL_SERVICES}
    for pod in json.loads(r.stdout).get('items',[]):
        labels=pod.get('metadata',{}).get('labels',{})
        service=labels.get('app') or labels.get('app.kubernetes.io/name')
        if service not in ready_by_service or pod.get('status',{}).get('phase')!='Running': continue
        names={c.get('name') for c in pod.get('spec',{}).get('containers',[])}
        side=next((c for c in pod.get('status',{}).get('containerStatuses',[]) if c.get('name')=='mlse-netprobe'),None)
        pod_ready=any(c.get('type')=='Ready' and c.get('status')=='True' for c in pod.get('status',{}).get('conditions',[]))
        if 'mlse-netprobe' in names and side and side.get('ready') is True and pod_ready:
            name=pod.get('metadata',{}).get('name')
            if name: ready_by_service[service].append(name)
    resolved={service:sorted(names)[0] for service,names in ready_by_service.items() if names}
    missing=sorted(ALL_SERVICES-set(resolved))
    if missing:
        raise RuntimeError(
            'Layer 2 requires Ready mlse-netprobe sidecars on all ten services. '
            'Missing: '+', '.join(missing)+'. Repair them with: '
            'powershell -ExecutionPolicy Bypass -File .\\scripts\\install_netprobe.ps1 '
            'Then verify using: kubectl get pods -n default -o wide'
        )
    return resolved


def inject_cpu(service,pod,seconds):
    shell=('yes >/dev/null 2>&1 & p=$!; sleep 1; if ! kill -0 "$p" 2>/dev/null; then echo MLSE_CPU_RESULT=failed; exit 2; fi; '
           f'sleep {max(0,int(seconds)-1)}; kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; echo MLSE_CPU_RESULT=started')
    r=run_kubectl('exec','-n','default',pod,'-c','mlse-netprobe','--','sh','-c',shell,timeout=int(seconds)+35)
    started='MLSE_CPU_RESULT=started' in (r.stdout or '')
    return {'layer':'L1','kind':'cpu_load','service':service,'pod':pod,'seconds':seconds,'ok':r.returncode==0 and started,'started':started,'returncode':r.returncode,'stdout':(r.stdout or '').strip(),'stderr':r.stderr.strip()}


def inject_network(service,pod,seconds):
    base='http://frontend.default.svc.cluster.local'
    shell=(f'end=$(( $(date +%s) + {int(seconds)} )); run_worker() {{ ok=0; failed=0; i=0; while [ "$(date +%s)" -lt "$end" ]; do '
      f'case $((i % 4)) in 0) target="{base}/" ;; 1) target="{base}/product/OLJCESPC7Z" ;; 2) target="{base}/product/66VCHSJNUP" ;; 3) target="{base}/product/0PUK6V6EV0" ;; esac; '
      'if wget -q -T 3 -O /dev/null "$target"; then ok=$((ok+1)); else failed=$((failed+1)); fi; i=$((i+1)); done; '
      'echo MLSE_NETWORK_WORKER_OK=$ok; echo MLSE_NETWORK_WORKER_FAILED=$failed; }; run_worker & run_worker & run_worker & run_worker & wait')
    r=run_kubectl('exec','-n','default',pod,'-c','mlse-netprobe','--','sh','-c',shell,timeout=int(seconds)+35)
    ok=sum(int(x) for x in re.findall(r'MLSE_NETWORK_WORKER_OK=(\d+)',r.stdout or ''))
    failed=sum(int(x) for x in re.findall(r'MLSE_NETWORK_WORKER_FAILED=(\d+)',r.stdout or ''))
    return {'layer':'L2','kind':'network_traffic','service':service,'pod':pod,'seconds':seconds,'successful_requests':ok,'failed_requests':failed,'ok':r.returncode==0 and ok>=10,'returncode':r.returncode,'stdout':(r.stdout or '').strip(),'stderr':r.stderr.strip()}


def preflight(base,diag_url,state_url,backing_window_seconds):
    try:
        r=requests.get(base,timeout=5,allow_redirects=False)
        if not 200<=r.status_code<400: raise RuntimeError(f'frontend HTTP {r.status_code}')
        d=requests.get(diag_url,timeout=5); d.raise_for_status(); diagnostics=d.json()
        s=requests.get(state_url,timeout=5); s.raise_for_status(); state=s.json()
        if state.get('status')!='running' or state.get('model_status')!='ready': raise RuntimeError('MLSE API/model is not ready')
        if not all(x in diagnostics for x in ('layer1','layer2','layer3')): raise RuntimeError('diagnostics missing a layer')
        cfg=diagnostics.get('_runtime',{})
        actual=cfg.get('backing_window_seconds') if isinstance(cfg,dict) else None
        if actual is not None and abs(float(actual)-float(backing_window_seconds))>0.001: raise RuntimeError(f'backing window mismatch: injector={backing_window_seconds}s runtime={actual}s')
        return r.status_code
    except Exception as e: raise SystemExit(f'Preflight failed; no injection started: {e}')


def l3_session_task(args,session_id,pattern,event_id,rng_seed,stop_event):
    rng=random.Random(rng_seed); started=time.time(); sent=[]
    print(f'[{event_id[:8]}] L3 {pattern} started (session {session_id[:8]})',flush=True)
    while not stop_event.is_set() and time.time()-started < args.l3_window_seconds:
        batch=inject_pattern(session_id,pattern,args.url,args.cookie_name,rng); sent.extend(batch)
        if stop_event.wait(0.12): break
    return {'layer':'L3','event_id':event_id,'session_id':session_id,'pattern':pattern,'started_epoch':started,'ended_epoch':time.time(),'requests':len(sent),'delivered':sum(bool(x['delivered']) for x in sent),'http_success':sum(bool(x['http_success']) for x in sent)}


def sampler(stop_event,args,diagnostics_path,samples,errors,lock):
    while not stop_event.is_set():
        try:
            d=requests.get(args.diagnostics_url,timeout=4); d.raise_for_status()
            s=requests.get(args.state_url,timeout=4); s.raise_for_status()
            snap={'captured_utc':utcnow(),'captured_epoch':time.time(),'diagnostics':d.json(),'state':s.json()}
            append_jsonl(diagnostics_path,snap,lock); samples.append(snap)
        except Exception as exc:
            msg=str(exc)
            if not errors or errors[-1]!=msg: errors.append(msg)
        stop_event.wait(args.poll_seconds)


def choose_mode(rng): return rng.choices(MIXED_MODES,weights=MODE_WEIGHTS,k=1)[0]
def choose_layer_target(rng,correlated=False,available_services=None):
    available=set(available_services) if available_services is not None else set(ALL_SERVICES)
    candidates=sorted((L3_SERVICES & available) if correlated else (ALL_SERVICES & available))
    if not candidates:
        candidates=sorted(available)
    if not candidates:
        raise RuntimeError('No Ready network sidecar services are available for L1/L2 injection')
    # Frontend is the primary L3 log source, so prefer it for correlated events.
    # If it is unavailable, use another service whose logs are part of L3 capture.
    if correlated and 'frontend' in candidates:
        return 'frontend'
    return rng.choice(candidates)


def schedule_event(args,rng,pods,pool,stop_event,ground_truth,write_lock,active_sessions,mode_override=None):
    mode=mode_override or choose_mode(rng); event_id=str(uuid.uuid4()); now=time.time(); tasks=[]; intent={'l1':None,'l2':None,'l3':None}
    # For a combined event, target frontend for correlation with the generated frontend log session.
    # Other L1/L2-only events deliberately roam across all ten services.
    if 'l3' in mode:
        session_id=str(uuid.uuid4()); pattern=rng.choices(TYPES,weights=[PATTERN_WEIGHTS[x] for x in TYPES],k=1)[0]
        intent['l3']={'session_id':session_id,'pattern':pattern}; active_sessions.add(session_id)
        tasks.append(pool.submit(l3_session_task,args,session_id,pattern,event_id,rng.randrange(1,2**31),stop_event))
    else: session_id=None
    for layer in ('l1','l2'):
        if layer not in mode: continue
        service=choose_layer_target(rng,correlated=bool(session_id),available_services=pods.keys())
        intent[layer]={'service':service,'stimulus':'cpu_load' if layer=='l1' else 'network_traffic'}
        fn=inject_cpu if layer=='l1' else inject_network
        duration=args.l1_cpu_duration if layer=='l1' else args.l2_traffic_duration
        tasks.append(pool.submit(fn,service,pods[service],duration))
    record={'record_type':'injection_event','event_id':event_id,'started_utc':utcnow(),'started_epoch':now,'mode':'+'.join(mode),'intended':intent,'task_count':len(tasks),'note':'Intent records stimuli only; model detection is established only from diagnostics/state samples.'}
    append_jsonl(ground_truth,record,write_lock)
    print(f"[{event_id[:8]}] Dispatch {'+'.join(mode).upper()} | L1={intent['l1']} | L2={intent['l2']} | L3={intent['l3']}",flush=True)
    def collect(futures,rec=record,sid=session_id):
        results=[]
        for f in futures:
            try: results.append(f.result())
            except Exception as e: results.append({'ok':False,'error':str(e)})
        if sid: active_sessions.discard(sid)
        append_jsonl(ground_truth,{'record_type':'injection_event_result','event_id':event_id,'ended_utc':utcnow(),'results':results},write_lock)
        failed=[x for x in results if x.get('ok') is False]
        if failed: print(f'[{event_id[:8]}] completed with {len(failed)} failed stimulus task(s)',flush=True)
    collector=threading.Thread(target=collect,args=(tasks,),daemon=True)
    collector.start()
    return collector


def main():
    args=getargs(); rng=random.Random(args.seed)
    if args.min_gap<0 or args.max_gap<args.min_gap or args.workers<4 or args.max_active_events<1 or args.poll_seconds<=0: raise SystemExit('Invalid gaps, worker count, active-event limit, or poll interval')
    if min(args.l3_window_seconds,args.l1_cpu_duration,args.l2_traffic_duration)<1: raise SystemExit('Stimulus durations must be positive')
    preflight(args.url.rstrip('/'),args.diagnostics_url,args.state_url,args.backing_window_seconds)
    print('MLSE preflight passed. Resolving Ready mlse-netprobe sidecars...',flush=True)
    try: pods=running_probe_pods()
    except RuntimeError as exc: raise SystemExit(f'Network probe readiness check failed: {exc}')
    print(f'All {len(pods)} services have Ready network sidecars. Starting continuous parallel injection now.',flush=True)
    print('First event starts L1+L2+L3 together; later mixed events follow every %.1f–%.1fs. Ctrl+C stops all workers.'%(args.min_gap,args.max_gap),flush=True)
    stop_event=threading.Event(); file_lock=threading.Lock(); samples=[]; errors=[]; active_sessions=set(); active_lock=threading.Lock()
    sampler_thread=threading.Thread(target=sampler,args=(stop_event,args,Path(args.diagnostics_file),samples,errors,file_lock),daemon=True); sampler_thread.start()
    pool=ThreadPoolExecutor(max_workers=args.workers); event_futures=[]; started=time.time(); event_count=0
    try:
        while not stop_event.is_set():
            # Keep the scheduler responsive: reap finished event collectors and cap queued work.
            event_futures=[f for f in event_futures if f.is_alive()]
            if len(event_futures)<args.max_active_events:
                event_futures.append(schedule_event(args,rng,pods,pool,stop_event,Path(args.ground_truth),file_lock,active_sessions,mode_override=('l3','l1','l2') if event_count==0 else None)); event_count+=1
            else:
                print('Injection pool at active-event limit; allowing current stimuli to drain.',flush=True)
            stop_event.wait(rng.uniform(args.min_gap,args.max_gap))
    except KeyboardInterrupt:
        print('\nCtrl+C received. Stopping new injections and allowing active stimuli to terminate...',flush=True)
    finally:
        stop_event.set(); sampler_thread.join(timeout=max(2,args.poll_seconds+2))
        pool.shutdown(wait=True,cancel_futures=True)
        for collector in event_futures: collector.join(timeout=5)
        append_jsonl(args.ground_truth,{'record_type':'injector_stopped','stopped_utc':utcnow(),'elapsed_seconds':round(time.time()-started,2),'events_dispatched':event_count,'diagnostic_samples':len(samples),'diagnostic_errors':errors},file_lock)
        print(f"Stopped. Events dispatched={event_count}; diagnostics samples={len(samples)}; diagnostics errors={len(errors)}",flush=True)
    return 0

if __name__=='__main__': raise SystemExit(main())
