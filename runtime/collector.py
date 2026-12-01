"""Live Kubernetes collectors; uses kubectl/cAdvisor and netprobe sidecars only."""
import json, re, subprocess, time, uuid, logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from collections import defaultdict

SERVICES=['adservice','cartservice','checkoutservice','currencyservice','emailservice','frontend','paymentservice','productcatalogservice','recommendationservice','shippingservice']
L3_SERVICES=['frontend','cartservice','checkoutservice']

class Kubectl:
    def run(self,args,timeout=25):
        p=subprocess.run(['kubectl',*args],capture_output=True,text=True,timeout=timeout)
        if p.returncode: raise RuntimeError((p.stderr or p.stdout).strip())
        return p.stdout
    def pods_all(self):
        obj=json.loads(self.run(['get','pods','-n','default','-o','json']))
        result={s:[] for s in SERVICES}
        for item in obj.get('items',[]):
            app=item.get('metadata',{}).get('labels',{}).get('app')
            name=item.get('metadata',{}).get('name'); phase=item.get('status',{}).get('phase')
            if app in SERVICES and phase=='Running': result[app].append(name)
        return {s:sorted(v) for s,v in result.items()}
    def pods(self):
        return {s:v[0] for s,v in self.pods_all().items() if v}
    def cadvisor(self):
        node=self.run(['get','nodes','-o','jsonpath={.items[0].metadata.name}']).strip()
        return self.run(['get','--raw',f'/api/v1/nodes/{node}/proxy/metrics/cadvisor'],timeout=40)
    def network_sidecar(self,pod):
        command='cat /sys/class/net/eth0/statistics/rx_bytes; cat /sys/class/net/eth0/statistics/tx_bytes'
        out=self.run(['exec','-n','default',pod,'-c','mlse-netprobe','--','sh','-c',command],timeout=12)
        vals=[int(x.strip()) for x in out.splitlines() if x.strip().isdigit()]
        if len(vals)<2: raise RuntimeError(f'netprobe output did not contain two counters for {pod}: {out!r}')
        return vals[0],vals[1]
    def logs(self,pod,container,since):
        return self.run(['logs','-n','default',pod,'-c',container,'--since',since,'--timestamps'],timeout=15)

LABEL_RE=re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"])*)"')
def parse_metric_lines(text,metric_names):
    parsed={m:[] for m in metric_names}
    for line in text.splitlines():
        for m in metric_names:
            if not line.startswith(m+'{'): continue
            labels=dict(LABEL_RE.findall(line)); parts=line.rsplit(' ',2)
            if len(parts)<2: continue
            try: val=float(parts[1])
            except: continue
            parsed[m].append((labels,val))
    return parsed

class LiveCollector:
    def __init__(self,kube): self.kube=kube; self.pod_cache={}; self.network_baseline={}; self.pod_changes=set(); self.log_errors={}; self.last_l3_event_seen=set()
    def collect_l1(self):
        pods=self.kube.pods_all(); metrics=parse_metric_lines(self.kube.cadvisor(),['container_cpu_user_seconds_total','container_cpu_system_seconds_total','container_memory_usage_bytes','container_memory_rss','container_memory_working_set_bytes'])
        now=time.time(); rows={}
        for service,pod_list in pods.items():
            if not pod_list: continue
            row={'time':now,'pod':'|'.join(pod_list)}; complete=True
            for metric,key in [('container_cpu_user_seconds_total','cpu_user'),('container_cpu_system_seconds_total','cpu_system'),('container_memory_usage_bytes','mem_usage'),('container_memory_rss','mem_rss'),('container_memory_working_set_bytes','mem_ws')]:
                values=[]
                for pod in pod_list:
                    samples=[val for labels,val in metrics[metric] if labels.get('namespace')=='default' and labels.get('pod')==pod and labels.get('container','')=='']
                    if not samples: samples=[val for labels,val in metrics[metric] if labels.get('namespace')=='default' and labels.get('pod')==pod and labels.get('container','') not in ('','POD')]
                    if not samples: complete=False; break
                    values.append(sum(samples))
                if complete: row[key]=sum(values)
            if complete: rows[service]=row
        return rows
    def collect_l2_rates(self):
        pods=self.kube.pods_all(); now=time.time(); rates={}; errors={}; self.pod_changes=set()
        # Read every service's sidecar counters in one shared pool. A per-service
        # pool would still serialize the ten services and miss the fast cadence.
        current_by_service={service:{} for service in SERVICES}
        valid_by_service={service:True for service in SERVICES}
        targets=[(service,pod) for service,pod_list in pods.items() for pod in pod_list]
        with ThreadPoolExecutor(max_workers=min(20,max(1,len(targets)))) as pool:
            futures={pool.submit(self.kube.network_sidecar,pod):(service,pod) for service,pod in targets}
            for future in as_completed(futures):
                service,pod=futures[future]
                try: current_by_service[service][pod]=future.result()
                except Exception as e:
                    errors[f'{service}/{pod}']=str(e); valid_by_service[service]=False
        for service,pod_list in pods.items():
            if not pod_list: continue
            current=current_by_service[service]
            prev=self.network_baseline.get(service); self.network_baseline[service]=(current,now)
            if prev and set(current)!=set(prev[0]): self.pod_changes.add(service)
            if valid_by_service[service] and prev and set(current)==set(prev[0]) and now>prev[1]:
                dt=now-prev[1]; rxrate=0.0; txrate=0.0; valid=True
                for pod,(rx,tx) in current.items():
                    prx,ptx=prev[0][pod]
                    if rx<prx or tx<ptx: valid=False; break
                    rxrate+=(rx-prx)/dt; txrate+=(tx-ptx)/dt
                if valid: rates[service]=(rxrate,txrate)
        return now,rates,errors
    def collect_l3(self,since='5s'):
        pods=self.kube.pods_all(); events=[]; self.log_errors={}
        targets=[(service,pod) for service in L3_SERVICES for pod in pods.get(service,[])]
        with ThreadPoolExecutor(max_workers=min(12,max(1,len(targets)))) as pool:
            futures={pool.submit(self.kube.logs,pod,'server',since):(service,pod) for service,pod in targets}
            for future in as_completed(futures):
                service,pod=futures[future]
                try: raw=future.result()
                except Exception as exc:
                    self.log_errors[f'{service}/{pod}']=str(exc); continue
                for line in raw.splitlines():
                    event=normalize_event(service,line)
                    if event:
                        key=(event['session_id'],event['timestamp'],event['service'],event['safe_text'])
                        if key not in self.last_l3_event_seen: events.append(event); self.last_l3_event_seen.add(key)
        # bound dedupe set over long-running process
        if len(self.last_l3_event_seen)>20000: self.last_l3_event_seen=set(list(self.last_l3_event_seen)[-10000:])
        return events

def normalize_event(service,line):
    line=line.strip(); prefix_ts=None
    # kubectl --timestamps prefixes RFC3339 timestamp; container log itself can include timestamp.
    m=re.match(r'^(\S+)\s+(.*)$',line)
    if m:
        prefix_ts=m.group(1); line=m.group(2)
    if service=='frontend':
        try: rec=json.loads(line)
        except: return None
        session=str(rec.get('session') or '').strip(); reqid=str(rec.get('http.req.id') or '').strip()
        if not session or not reqid: return None
        ts=rec.get('timestamp') or prefix_ts
        method=str(rec.get('http.req.method') or 'UNKNOWN').upper(); path=str(rec.get('http.req.path') or '/')
        from urllib.parse import urlsplit
        path=urlsplit(path).path or '/'
        # Exclude probe sessions and known health endpoints from attack sessions.
        health_sessions={'x-readiness-probe','x-liveness-probe'}
        health_paths={'/_healthz','/healthz','/health','/readyz','/livez','/metrics'}
        if session in health_sessions or path.lower() in health_paths:
            return None
        msg=str(rec.get('message','')).strip().lower(); msg=msg if msg in {'request started','request complete'} else 'other_frontend_event'
        status=rec.get('http.resp.status',''); duration=rec.get('http.resp.took_ms',''); sev=str(rec.get('severity','unknown')).lower()
        safe=f'service=frontend severity={sev} method={method} path={path} event={msg}'
        if status!='': safe+=f' status={status}'
        if duration!='': safe+=f' duration_ms={duration}'
        epoch=to_epoch(ts)
        if epoch is None: return None
        return {'timestamp':epoch,'session_id':session,'service':'frontend','safe_text':safe,'method':method,'path':path,'status':status,'duration':duration,'event_type':msg}
    # service logs: timestamp prefix often RFC3339, normalize known UUID correlation.
    content=line
    if service=='cartservice':
        m=re.search(r'\b(GetCartAsync|AddItemAsync|EmptyCartAsync)\s+called with userId=([0-9a-fA-F-]{36})',content)
        if not m or prefix_ts is None: return None
        action,sid=m.groups(); prod=re.search(r'\bproductId=([A-Za-z0-9_-]+)',content); qty=re.search(r'\bquantity=(\d+)',content)
        safe=f'service=cartservice event={action}'
        if prod: safe+=f' product_id={prod.group(1)}'
        if qty: safe+=f' quantity={qty.group(1)}'
        epoch=to_epoch(prefix_ts)
        if epoch is None: return None
        return {'timestamp':epoch,'session_id':sid,'service':'cartservice','safe_text':safe,'event_type':action}
    if service=='checkoutservice':
        m=re.search(r'\[PlaceOrder\]\s+user_id="([0-9a-fA-F-]{36})"',content)
        if not m or prefix_ts is None:return None
        epoch=to_epoch(prefix_ts)
        if epoch is None: return None
        return {'timestamp':epoch,'session_id':m.group(1),'service':'checkoutservice','safe_text':'service=checkoutservice event=PlaceOrder','event_type':'PlaceOrder'}
    return None

def to_epoch(value):
    try:
        if isinstance(value,(float,int)): return float(value)
        v=str(value).replace('Z','+00:00'); parsed=datetime.fromisoformat(v)
        if parsed.tzinfo is None: parsed=parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    except (TypeError,ValueError,OverflowError): return None
