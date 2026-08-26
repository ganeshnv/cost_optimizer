#!/usr/bin/env python3 
"""Single-file read-only OKE cost + resource + HPA analyzer with OCI GenAI.""" 
from __future__ import annotations 
import argparse, concurrent.futures, json, os, re, shutil, subprocess, sys, time, textwrap 
from collections import defaultdict 
from datetime import datetime, timedelta, timezone 
from pathlib import Path 
from typing import Any 
 
import oci 
from oci.auth.signers import SecurityTokenSigner 
from oci.config import from_file 
from oci.signer import load_private_key_from_file 
from oci.usage_api import UsageapiClient 
from oci.usage_api.models import Dimension, Filter, RequestSummarizedUsagesDetails 
 
 
def req_env(name: str) -> str: 
    v = os.environ.get(name) 
    if not v: 
        raise SystemExit(f"Missing required environment variable: {name}") 
    return v 
 
 
def cfg(profile: str): 
    return from_file(profile_name=profile) 
 
 
def signer(profile: str): 
    c = cfg(profile) 
    tf, kf = c.get("security_token_file"), c.get("key_file") 
    if not tf or not kf: 
        raise RuntimeError(f'Profile "{profile}" is not configured for security-token auth') 
    token = Path(os.path.expanduser(tf)).read_text().strip() 
    key = load_private_key_from_file(os.path.expanduser(kf)) 
    return SecurityTokenSigner(token, key) 
 
 
def oke_client(profile: str): 
    c = cfg(profile) 
    return oci.container_engine.ContainerEngineClient(config=c, signer=signer(profile)) if 
c.get("security_token_file") else oci.container_engine.ContainerEngineClient(config=c) 
 
 
 
def compute_client(profile: str): 
    c = cfg(profile) 
    if c.get("security_token_file"): 
        return oci.core.ComputeClient(config=c, signer=signer(profile)) 
    return oci.core.ComputeClient(config=c) 
 
 
def instance_created_time(profile: str, instance_id: str): 
    """Return OCI Compute instance creation time, or None for deleted/unavailable instances.""" 
    try: 
        client = compute_client(profile) 
        return client.get_instance(instance_id).data.time_created 
    except Exception: 
        return None 
 
 
def enrich_node_creation_times(profile: str, workers: list[dict[str, Any]]) -> None: 
    """Fill time_created for active worker instances using OCI Compute.""" 
    active = [ 
        node for node in workers 
        if str(node.get("lifecycle_state", "")).upper() == "ACTIVE" 
        and node.get("node_id") 
    ] 
 
    if not active: 
        return 
 
    # Keep this read-only and reasonably bounded. 
    with concurrent.futures.ThreadPoolExecutor( 
        max_workers=min(6, len(active)) 
    ) as ex: 
        futures = { 
            ex.submit( 
                instance_created_time, 
                profile, 
                node["node_id"], 
            ): node 
            for node in active 
        } 
 
        for future in concurrent.futures.as_completed(futures): 
            node = futures[future] 
            try: 
                created = future.result() 
            except Exception: 
                created = None 
 
            if created is not None: 
                node["time_created"] = ( 
                    created.isoformat() 
                    if hasattr(created, "isoformat") 
                    else str(created) 
                ) 
 
 
def usage_client(profile: str): 
    c = cfg(profile) 
    client = UsageapiClient(config=c, signer=signer(profile)) if c.get("security_token_file") else 
UsageapiClient(config=c) 
    client.base_client.timeout = (10, 45) 
    return client 
 
 
def sdk_dict(x): 
    if x is None or isinstance(x, (str, int, float, bool)): return x 
    if isinstance(x, list): return [sdk_dict(v) for v in x] 
    if isinstance(x, dict): return {k: sdk_dict(v) for k, v in x.items()} 
    return oci.util.to_dict(x) 
 
 
def run(cmd, timeout=90): 
    try: 
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False) 
        return p.returncode, p.stdout, p.stderr 
    except FileNotFoundError: 
        return 127, "", f"Command not found: {cmd[0]}" 
    except subprocess.TimeoutExpired: 
        return 124, "", f"Command timed out: {' '.join(cmd)}" 
 
 
def kubectl_json(args): 
    rc, out, err = run(["kubectl", *args, "-o", "json"]) 
    if rc: raise RuntimeError(err.strip() or "kubectl failed") 
    return json.loads(out) 
 
 
def discover_cluster(profile, cluster_id): 
    c = oke_client(profile) 
    cluster = c.get_cluster(cluster_id).data 
    pools = oci.pagination.list_call_get_all_results(c.list_node_pools, 
compartment_id=cluster.compartment_id, cluster_id=cluster_id).data 
    node_pools, workers, ids = [], [], set() 
    for ps in pools: 
        pool = c.get_node_pool(ps.id).data 
        nodes=[] 
        for n in (pool.nodes or []): 
            iid = getattr(n, 'node_id', None) or getattr(n, 'id', None) 
            created = getattr(n, 'time_created', None) 
            row={ 
                "node_id":iid, 
                "name":getattr(n,'name',None), 
                "lifecycle_state":getattr(n,'lifecycle_state',None), 
                "time_created":created.isoformat() if hasattr(created, 'isoformat') else created, 
                "node_pool_id":pool.id, 
                "node_pool_name":getattr(pool,'name',None) 
            } 
            nodes.append(row); workers.append(row) 
            if iid: ids.add(iid) 
        
node_pools.append({"id":pool.id,"name":getattr(pool,'name',None),"node_shape":getattr(pool,'no
de_shape',None),"node_shape_config":sdk_dict(getattr(pool,'node_shape_config',None)),"node
s":nodes}) 
    enrich_node_creation_times(profile, workers) 
 
    return { 
        "cluster":{ 
            "id":cluster.id, 
            "name":cluster.name, 
            "compartment_id":cluster.compartment_id, 
            "kubernetes_version":cluster.kubernetes_version, 
            "lifecycle_state":cluster.lifecycle_state 
        }, 
        "node_pools":node_pools, 
        "worker_nodes":workers, 
        "worker_instance_ids":sorted(ids) 
    } 
 
 
def one_cost(profile, tenancy, rid, start, end, retries): 
    last='' 
    for attempt in range(retries): 
        try: 
            client=usage_client(profile) 
            
d=RequestSummarizedUsagesDetails(tenant_id=tenancy,time_usage_started=start,time_usage
_ended=end,granularity="DAILY",is_aggregate_by_time=True,query_type="COST",group_by=["
resourceId","service","skuName","currency"],compartment_depth=7,filter=Filter(operator="OR",d
imensions=[Dimension(key="resourceId",value=rid)])) 
            
r=client.request_summarized_usages(request_summarized_usages_details=d,retry_strategy=o
ci.retry.DEFAULT_RETRY_STRATEGY) 
            rows=[] 
            for x in r.data.items or []: 
                
rows.append({"resource_id":getattr(x,"resource_id",None),"service":getattr(x,"service",None),"sk
u_name":getattr(x,"sku_name",None),"region":getattr(x,"region",None),"currency":getattr(x,"curr
ency",None),"cost":float(getattr(x,"computed_amount",0) or 0)}) 
            return {"ok":True,"rows":rows,"error":None} 
        except Exception as e: 
            last=str(e); time.sleep(min(2**(attempt+1),6)) 
    return {"ok":False,"rows":[],"error":last} 
 
 
def collect_costs(profile, tenancy, ids, start, end, workers, retries, checkpoint, node_info=None): 
    cp=Path(checkpoint); done={} 
    if cp.exists(): 
        try: done=json.loads(cp.read_text()).get("completed",{}) 
        except Exception: done={} 
    pending=[i for i in ids if i not in done] 
    if done: print(f"Resuming checkpoint: {len(done)} node(s) already complete.",file=sys.stderr) 
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex: 
        futures={ex.submit(one_cost,profile,tenancy,r,start,end,retries):r for r in pending} 
        for n,f in enumerate(concurrent.futures.as_completed(futures),1): 
            rid=futures[f] 
            try: res=f.result() 
            except Exception as e: res={"ok":False,"rows":[],"error":str(e)} 
            done[rid]=res 
            
cp.write_text(json.dumps({"generated_at":datetime.now(timezone.utc).isoformat(),"completed":d
one},indent=2)) 
            amount=sum(x.get("cost",0) for x in res.get("rows",[])) 
            info=(node_info or {}).get(rid,{}) 
            node_name=info.get("name") or rid[-24:] 
            state=str(info.get("lifecycle_state") or "UNKNOWN").upper() 
            age=info.get("age") or "unknown" 
            no_cost_data = ( 
                res.get("ok") 
                and len(res.get("rows", [])) == 0 
            ) 
 
            if res.get("ok"): 
                cost_display = ( 
                    "COST DATA NOT FOUND" 
                    if no_cost_data 
                    else f"${amount:.4f}" 
                ) 
                print( 
                    f"  [{n:>2}/{len(pending)}] " 
                    f"{node_name:<55} " 
                    f"{state:<9} " 
                    f"{age:<12} -> {cost_display}", 
                    file=sys.stderr, 
                ) 
            else: 
                print( 
                    f"  [{n:>2}/{len(pending)}] " 
                    f"{node_name:<55} " 
                    f"{state:<9} " 
                    f"{age:<12} -> FAILED: {res.get('error')}", 
                    file=sys.stderr, 
                ) 
    rows=[] 
    for r in done.values(): rows.extend(r.get("rows",[])) 
    return rows 
 
 
def aggregate_costs(rows): 
    totals = {} 
    for row in rows: 
        key = ( 
            str(row.get("resource_id") or ""), 
            str(row.get("service") or ""), 
            str(row.get("sku_name") or ""), 
        ) 
        totals[key] = totals.get(key, 0.0) + float(row.get("cost") or 0) 
 
    return sorted( 
        [ 
            { 
                "resource_id": resource_id, 
                "service": service, 
                "sku_name": sku_name, 
                "cost": round(cost, 6), 
            } 
            for (resource_id, service, sku_name), cost in totals.items() 
        ], 
        key=lambda x: x["cost"], 
        reverse=True, 
    ) 
 
 
def parse_cpu(v): 
    if not v: return None 
    try: 
        if v.endswith('n'): return float(v[:-1])/1e6 
        if v.endswith('u'): return float(v[:-1])/1e3 
        if v.endswith('m'): return float(v[:-1]) 
        return float(v)*1000 
    except: return None 
 
 
def parse_mem(v): 
    if not v: return None 
    
mul={"Ki":1024,"Mi":1024**2,"Gi":1024**3,"Ti":1024**4,"K":1000,"M":1000**2,"G":1000**3,"T":10
00**4} 
    try: 
        for s,m in mul.items(): 
            if v.endswith(s): return float(v[:-len(s)])*m 
        return float(v) 
    except: return None 
 
 
def friendly(name): 
    if not name:return 'unknown' 
    ns,_,n=name.partition('/') 
    for k in ('ReplicaSet:','DaemonSet:','StatefulSet:','Deployment:'): n=n.replace(k,'') 
    n=re.sub(r'-[a-f0-9]{8,10}$','',n) 
    return f"{ns}/{n}" if ns else n 
 
 
def top_nodes(): 
    data = {} 
    rc, out, _ = run(["kubectl", "top", "nodes", "--no-headers"]) 
    if rc: 
        return data 
    by_name = {} 
    for line in out.splitlines(): 
        parts = line.split() 
        if len(parts) < 5: 
            continue 
        try: 
            by_name[parts[0]] = { 
                "cpu_percent": float(parts[2].rstrip("%")), 
                "memory_percent": float(parts[4].rstrip("%")), 
            } 
        except ValueError: 
            pass 
    rc2, node_json, _ = run(["kubectl", "get", "nodes", "-o", "json"]) 
    if rc2 == 0: 
        try: 
            doc = json.loads(node_json) 
            for item in doc.get("items", []): 
                name = item.get("metadata", {}).get("name") 
                provider = str(item.get("spec", {}).get("providerID") or "") 
                if name not in by_name: 
                    continue 
                if provider.startswith("oci://"): 
                    provider = provider[6:] 
                data[name] = dict(by_name[name]) 
                if provider: 
                    data[provider] = dict(by_name[name]) 
        except Exception: 
            pass 
    for name, metrics in by_name.items(): 
        data.setdefault(name, metrics) 
    return data 
 
def collect_pods(): 
    pods=kubectl_json(["get","pods","-A"]) 
    hpas=kubectl_json(["get","hpa","-A"]) 
    rc,out,err=run(["kubectl","top","pods","-A","--containers","--no-headers"]) 
    top={} 
    if not rc: 
        for line in out.splitlines(): 
            p=line.split() 
            if len(p)>=5: top[(p[0],p[1],p[2])] = {"cpu_m":parse_cpu(p[3]),"mem":parse_mem(p[4])} 
    workloads={}; containers=[] 
    for pod in pods.get('items',[]): 
        md=pod.get('metadata',{}); sp=pod.get('spec',{}); st=pod.get('status',{}) 
        ns=md.get('namespace',''); pn=md.get('name','') 
        owners = md.get('ownerReferences') or [] 
        primary = owners[0] if owners else {'kind':'Pod','name':pn} 
        wl_kind = primary.get('kind','Pod') 
        wl_name = primary.get('name',pn) 
        if wl_kind == 'ReplicaSet': 
            wl_name = re.sub(r'-[a-f0-9]{8,10}$','',wl_name) 
        wl = f"{ns} / {wl_name}" 
        statuses={s.get('name'):s for s in st.get('containerStatuses') or []} 
        restarts=sum(int(s.get('restartCount',0)) for s in statuses.values()) 
        issues=set() 
        for s in statuses.values(): 
            for src in (s.get('state') or {},s.get('lastState') or {}): 
                w=src.get('waiting') or {}; t=src.get('terminated') or {} 
                if w.get('reason'): issues.add(w['reason']) 
                if t.get('reason'): issues.add(t['reason']) 
        for c in sp.get('containers',[]): 
            r=c.get('resources') or {}; req=r.get('requests') or {}; lim=r.get('limits') or {} 
            cpu_r,mem_r=parse_cpu(req.get('cpu')),parse_mem(req.get('memory')); 
cpu_l,mem_l=parse_cpu(lim.get('cpu')),parse_mem(lim.get('memory')) 
            live=top.get((ns,pn,c.get('name')),{}); cpu_u,mem_u=live.get('cpu_m'),live.get('mem') 
            
row={"namespace":ns,"pod":pn,"container":c.get('name'),"node":sp.get('nodeName'),"workload":
wl,"workload_kind":wl_kind,"workload_name":wl_name,"cpu_request_m":cpu_r or 
0,"cpu_limit_m":cpu_l or 0,"cpu_usage_m_now":cpu_u or 
0,"cpu_request_utilization_now":(cpu_u/cpu_r*100 if cpu_u is not None and cpu_r else 
None),"memory_request_bytes":mem_r or 0,"memory_limit_bytes":mem_l or 
0,"memory_usage_bytes_now":mem_u or 
0,"memory_request_utilization_now":(mem_u/mem_r*100 if mem_u is not None and mem_r 
else None),"restarts":restarts,"issues":sorted(issues)} 
            containers.append(row) 
            
a=workloads.setdefault(wl,{"workload":wl,"namespace":ns,"workload_kind":wl_kind,"workload_n
ame":wl_name,"cpu_request_m":0,"cpu_usage_m_now":0,"memory_request_bytes":0,"memory
_usage_bytes_now":0,"restarts":0,"issues":set()}) 
            for k in 
('cpu_request_m','cpu_usage_m_now','memory_request_bytes','memory_usage_bytes_now'): 
a[k]+=row[k] 
            a['restarts']+=restarts; a['issues'].update(issues) 
    for a in workloads.values(): 
        a['cpu_request_utilization_now']=a['cpu_usage_m_now']/a['cpu_request_m']*100 if 
a['cpu_request_m'] else None 
        
a['memory_request_utilization_now']=a['memory_usage_bytes_now']/a['memory_request_bytes'
]*100 if a['memory_request_bytes'] else None 
        a['issues']=sorted(a['issues']) 
    hpa_rows=[] 
    for h in hpas.get('items',[]): 
        md=h.get('metadata',{}); sp=h.get('spec',{}); st=h.get('status',{}) 
        hpa_rows.append({ 
            "namespace": md.get("namespace"), 
            "name": md.get("name"), 
            "target": sp.get("scaleTargetRef") or {}, 
            "min_replicas": sp.get("minReplicas"), 
            "max_replicas": sp.get("maxReplicas"), 
            "current_replicas": st.get("currentReplicas"), 
            "desired_replicas": st.get("desiredReplicas"), 
            "metrics": sp.get("metrics") or [], 
            "behavior": sp.get("behavior") or {}, 
            "conditions": 
[{"type":c.get("type"),"status":c.get("status"),"reason":c.get("reason"),"message":c.get("message
")} for c in st.get("conditions") or []], 
        }) 
    # Explicitly attach the HPA that targets each workload. HPA scaleTargetRef 
    # normally names the Deployment while pods are owned by ReplicaSets. 
    for w in workloads.values(): 
        ns = w.get('namespace','') 
        base = re.sub(r'-ocisandbox1$','',w.get('workload_name','')) 
        match = None 
        for h in hpa_rows: 
            if h.get('namespace') != ns: 
                continue 
            target = h.get('target') or {} 
            target_name = re.sub(r'-ocisandbox1$','',target.get('name','')) 
            if target_name and (target_name == base or target_name.startswith(base+'-') or 
base.startswith(target_name+'-')): 
                match = h 
                break 
        w['hpa'] = match 
    return {"containers":containers,"workloads":sorted(workloads.values(),key=lambda 
x:x['cpu_request_m'],reverse=True),"hpa":hpa_rows,"node_top":top_nodes()} 
 
 
def summarize_pools(cluster, cost_rows, poddata): 
    cost = defaultdict(float) 
    for r in cost_rows: 
        cost[r.get("resource_id")] += float(r.get("cost") or 0) 
    nt = poddata["node_top"] 
    rows = [] 
    for p in cluster["node_pools"]: 
        active = [n for n in p["nodes"] if str(n.get("lifecycle_state", "")).upper() == "ACTIVE"] 
        cpu_values = [] 
        mem_values = [] 
        for n in active: 
            metrics = nt.get(n.get("node_id")) or nt.get(n.get("name")) or {} 
            if metrics.get("cpu_percent") is not None: 
                cpu_values.append(metrics["cpu_percent"]) 
            if metrics.get("memory_percent") is not None: 
                mem_values.append(metrics["memory_percent"]) 
        rows.append({ 
            "node_pool_name": p["name"], 
            "active_node_count": len(active), 
            "active_cost": round(sum(cost[n["node_id"]] for n in active), 6), 
            "node_shape": p["node_shape"], 
            "node_shape_config": p["node_shape_config"], 
            "avg_current_cpu_percent": round(sum(cpu_values) / len(cpu_values), 2) if cpu_values 
else None, 
            "avg_current_memory_percent": round(sum(mem_values) / len(mem_values), 2) if 
mem_values else None, 
        }) 
    return sorted(rows, key=lambda x: x["active_cost"], reverse=True) 
 
def short_hpa(h): 
    conditions = h.get('conditions', []) or [] 
    hard_failure_types = {'AbleToScale', 'ScalingActive'} 
    hard_failures = [c for c in conditions if c.get('type') in hard_failure_types and c.get('status') == 
'False'] 
    if hard_failures: 
        state = 'BROKEN' 
    elif h.get('current_replicas') is None: 
        state = 'NO_DATA' 
    elif h.get('desired_replicas') == 0: 
        state = 'DESIRED_0' 
    elif h.get('max_replicas') is not None and h.get('current_replicas') >= h.get('max_replicas'): 
        state = 'AT_MAX' 
    elif h.get('min_replicas') is not None and h.get('current_replicas') <= h.get('min_replicas'): 
        state = 'AT_MIN' 
    elif h.get('desired_replicas') is not None and h.get('current_replicas') != 
h.get('desired_replicas'): 
        state = 'SCALING' 
    else: 
        state = 'STABLE' 
    mets=[] 
    for m in h.get('metrics',[]): 
        if m.get('type')=='Resource': 
            r=m.get('resource') or {}; t=r.get('target') or {}; 
mets.append(f"{r.get('name')}:{t.get('averageUtilization',t.get('averageValue',t.get('value','?')))}") 
    return state,','.join(mets) or '-' 
 
 
def compact_for_ai(e): 
    workloads = e["pods"]["workloads"] 
 
    def slim_workload(x): 
        hpa = x.get("hpa") or {} 
        return { 
            "workload": friendly(x.get("workload", "")), 
            "cpu_request_m": round(float(x.get("cpu_request_m") or 0), 1), 
            "cpu_usage_m_now": round(float(x.get("cpu_usage_m_now") or 0), 1), 
            "cpu_request_utilization_now": x.get("cpu_request_utilization_now"), 
            "memory_request_gib": round(float(x.get("memory_request_bytes") or 0) / (1024 ** 3), 
2), 
            "memory_usage_gib_now": round(float(x.get("memory_usage_bytes_now") or 0) / (1024 
** 3), 2), 
            "memory_request_utilization_now": x.get("memory_request_utilization_now"), 
            "current_pods": hpa.get("current_replicas"), 
            "hpa_min": hpa.get("min_replicas"), 
            "hpa_max": hpa.get("max_replicas"), 
            "restarts": x.get("restarts", 0), 
            "issues": x.get("issues", []), 
        } 
 
    # Rank the evidence so GenAI has the most decision-relevant workloads first. 
    cpu_candidates = sorted( 
        [ 
            x for x in workloads 
            if x.get("cpu_request_utilization_now") is not None 
            and x.get("cpu_request_m", 0) >= 500 
        ], 
        key=lambda x: (x.get("cpu_request_m", 0), -(x.get("cpu_request_utilization_now") or 0)), 
        reverse=True, 
    )[:25] 
 
    memory_pressure = sorted( 
        [ 
            x for x in workloads 
            if x.get("memory_request_utilization_now") is not None 
            and x.get("memory_request_utilization_now") >= 100 
        ], 
        key=lambda x: x.get("memory_request_utilization_now") or 0, 
        reverse=True, 
    )[:25] 
 
    restart_risks = sorted( 
        [x for x in workloads if x.get("restarts", 0) > 0 or x.get("issues")], 
        key=lambda x: x.get("restarts", 0), 
        reverse=True, 
    )[:25] 
 
    fixed_or_max_hpas = [] 
    hpas = [] 
    for x in e["pods"]["hpa"]: 
        state, metric = short_hpa(x) 
        row = { 
            "namespace": x.get("namespace"), 
            "name": x.get("name"), 
            "target": x.get("target"), 
            "state": state, 
            "metric": metric, 
            "min": x.get("min_replicas"), 
            "max": x.get("max_replicas"), 
            "current": x.get("current_replicas"), 
            "desired": x.get("desired_replicas"), 
            "behavior": x.get("behavior"), 
            "failures": [c for c in x.get("conditions", []) if c.get("status") == "False"], 
        } 
        hpas.append(row) 
        if state in {"AT_MAX", "AT_MIN", "NO_DATA", "DESIRED_0"} or row["min"] == row["max"]: 
            fixed_or_max_hpas.append(row) 
 
    # Node-pool cost concentration is needed before suggesting infrastructure changes. 
    pools = sorted( 
        e.get("node_pool_summary", []), 
        key=lambda x: x.get("active_cost", 0), 
        reverse=True, 
    ) 
 
    return { 
        "cluster_cost": e["cluster_cost_summary"], 
        "node_pools": pools, 
        "workload_count": len(workloads), 
        "all_workloads": [slim_workload(x) for x in workloads], 
        "cpu_rightsizing_candidates": [slim_workload(x) for x in cpu_candidates], 
        "memory_pressure_candidates": [slim_workload(x) for x in memory_pressure], 
        "restart_or_error_candidates": [slim_workload(x) for x in restart_risks], 
        "hpa_candidates": fixed_or_max_hpas, 
        "hpas": hpas, 
    } 
 
 
def genai(profile,region,compartment,model,prompt): 
    from oci.generative_ai_inference import GenerativeAiInferenceClient 
    from oci.generative_ai_inference.models import 
ChatDetails,GenericChatRequest,Message,OnDemandServingMode,TextContent 
    c=cfg(profile); 
kw={"config":c,"service_endpoint":f"https://inference.generativeai.{region}.oci.oraclecloud.com","
timeout":(10,90)} 
    if c.get('security_token_file'): kw['signer']=signer(profile) 
    client=GenerativeAiInferenceClient(**kw) 
    
r=client.chat(chat_details=ChatDetails(compartment_id=compartment,serving_mode=OnDeman
dServingMode(model_id=model),chat_request=GenericChatRequest(api_format='GENERIC',m
essages=[Message(role='USER',content=[TextContent(text=prompt)])],max_tokens=25000,temp
erature=0.1))) 
    d=getattr(r.data,'chat_response',None) or r.data; ch=getattr(d,'choices',[]) or [] 
    if not ch:return str(d) 
    m=getattr(ch[0],'message',None); c=getattr(m,'content',[]) or [] 
    return '\n'.join(getattr(x,'text',None) for x in c if getattr(x,'text',None)).strip() or str(m) 
 
 
def ai_prompt(e): 
    return """You are an OCI OKE optimization engineer. 
 
Analyze ONE OKE cluster using: - node-pool utilization and cost for the supplied lookback period - workload CPU request versus current usage - workload memory request versus current usage - restarts, OOMKilled, CrashLoopBackOff and availability issues - HPA current/min/max/desired state and metrics 
Return ONLY these two sections. 
## OPTIMIZATION STEPS 
First list ALL optimization steps in the exact order they should be performed. 
Format: 
1. <short step name> 
2. <short step name> 
3. <short step name> 
Rules: - Include every material optimization step supported by the evidence. - Do not list affected resources here. - Keep each step name short. - Put stability/resource corrections before node-pool reduction. - End with validating actual OCI cost impact. 
## AFFECTED RESOURCES 
Then list the affected resources for every step using the SAME step numbers. 
Format: 
STEP 1: <short step name> - <resource> - <resource> - <resource> 
STEP 2: <short step name> - <resource> - <resource> 
Rules: - Only list resources directly affected by that step. - Use actual namespace/workload/HPA/node-pool names from the evidence. - Include useful current numbers only when they help identify the resource, for example: 
`ocisandbox1/rcc-circuit-breaker (CPU 2.4% of request; memory 268%)` - Do not repeat the same resource unnecessarily across unrelated steps. - Do not explain why. - Do not provide commands. - Do not provide validation steps. - Do not provide a closing summary. 
- Do not output Markdown tables. - Do not invent resources or values. - Current kubectl usage is a snapshot, not historical usage. 
 
Evidence: 
""" + json.dumps(compact_for_ai(e), indent=2, default=str) 
 
def _split_md_sections(md: str) -> dict[str, str]: 
    sections = {} 
    current = None 
    buf = [] 
 
    for line in md.splitlines(): 
        stripped = line.strip() 
        if stripped.startswith("## "): 
            if current: 
                sections[current] = "\n".join(buf).strip() 
            current = stripped[3:].strip().upper() 
            buf = [] 
        elif current: 
            buf.append(line) 
 
    if current: 
        sections[current] = "\n".join(buf).strip() 
 
    return sections 
 
 
def _parse_md_table(block: str) -> list[list[str]]: 
    rows = [] 
 
    for line in block.splitlines(): 
        line = line.strip() 
 
        if not line.startswith("|") or not line.endswith("|"): 
            continue 
 
        cells = [c.strip() for c in line.strip("|").split("|")] 
 
        # Skip Markdown separator rows. 
        if cells and all( 
            set(c.replace(":", "").replace("-", "").strip()) == set() 
            for c in cells 
        ): 
            continue 
 
        rows.append(cells) 
 
    return rows 
 
 
def _clean_cell(value: str, max_len: int = 180) -> str: 
    value = value or "" 
    value = value.replace("`", "") 
    value = value.replace("**", "") 
    value = re.sub(r"\s+", " ", value).strip() 
 
    if len(value) > max_len: 
        return value[: max_len - 3].rstrip() + "..." 
 
    return value 
 
 
 
def format_ai_result(raw: str) -> str: 
    """Render roadmap first, then affected resources only.""" 
    sections = _split_md_sections(raw) 
 
    roadmap = sections.get("OPTIMIZATION STEPS", "") 
    resources = sections.get("AFFECTED RESOURCES", "") 
 
    terminal_columns = shutil.get_terminal_size(fallback=(160, 40)).columns 
    display_width = max(100, min(terminal_columns - 2, 220)) 
 
    def clean(value: str) -> str: 
        value = re.sub(r"`+", "", value or "") 
        value = re.sub(r"\*\*", "", value) 
        return re.sub(r"\s+", " ", value).strip() 
 
    out = [ 
        "", 
        "=" * display_width, 
        "OKE COST OPTIMIZATION PLAN", 
        "=" * display_width, 
        "", 
        "1. OPTIMIZATION STEPS", 
        "-" * display_width, 
    ] 
 
    steps = [] 
    for line in roadmap.splitlines(): 
        m = re.match(r"^\s*(\d+)\.\s*(.+)$", line.strip()) 
        if m: 
            steps.append((int(m.group(1)), clean(m.group(2)))) 
 
    seen_steps = set() 
    for number, name in steps: 
        key = (number, name.lower()) 
        if key in seen_steps: 
            continue 
        seen_steps.add(key) 
        out.append(f"{number}. {name}") 
 
    out.extend([ 
        "", 
        "2. AFFECTED RESOURCES", 
        "-" * display_width, 
    ]) 
 
    # Parse "STEP N: ..." followed by "- resource" lines. 
    current_step = None 
    current_name = None 
 
    for raw_line in resources.splitlines(): 
        line = raw_line.strip() 
        if not line: 
            continue 
 
        m = re.match(r"^STEP\s+(\d+)\s*:\s*(.+)$", line, re.IGNORECASE) 
        if m: 
            current_step = int(m.group(1)) 
            current_name = clean(m.group(2)) 
            out.append("") 
            out.append(f"STEP {current_step}: {current_name}") 
            continue 
 
        if current_step is not None: 
            if line.startswith("-"): 
                resource = clean(line[1:].strip()) 
                if resource: 
                    wrapped = textwrap.wrap( 
                        resource, 
                        width=max(40, display_width - 4), 
                        break_long_words=False, 
                        break_on_hyphens=False, 
                    ) 
                    out.append("  - " + wrapped[0]) 
                    out.extend("    " + x for x in wrapped[1:]) 
 
    out.extend(["", "=" * display_width]) 
    return "\n".join(out) 
 
 
def parse_memory_available(shape_config: dict[str, Any]) -> float: 
    value = shape_config.get("memoryInGBs") 
    if value is None: 
        value = shape_config.get("memory_in_gbs") 
    return float(value or 0) 
 
 
def cluster_resource_totals(cluster: dict[str, Any]) -> tuple[int, float, float]: 
    active_nodes = 0 
    total_cores = 0.0 
    total_memory_gib = 0.0 
    for pool in cluster.get("node_pools", []): 
        shape = pool.get("node_shape_config") or {} 
        ocpus = float(shape.get("ocpus") or 0) 
        # VM.Standard.E4.Flex exposes OCPU; use 2 Kubernetes-visible cores per OCPU. 
        cores_per_node = ocpus * 2 
        memory_per_node = parse_memory_available(shape) 
        for node in pool.get("nodes", []): 
            if str(node.get("lifecycle_state", "")).upper() == "ACTIVE": 
                active_nodes += 1 
                total_cores += cores_per_node 
                total_memory_gib += memory_per_node 
    return active_nodes, total_cores, total_memory_gib 
 
 
def workload_totals(workloads: list[dict[str, Any]]) -> tuple[float, float, float, float]: 
    cpu_req = sum(float(x.get("cpu_request_m") or 0) for x in workloads) 
    cpu_use = sum(float(x.get("cpu_usage_m_now") or 0) for x in workloads) 
    mem_req = sum(float(x.get("memory_request_bytes") or 0) for x in workloads) 
    mem_use = sum(float(x.get("memory_usage_bytes_now") or 0) for x in workloads) 
    return cpu_req, cpu_use, mem_req, mem_use 
 
 
 
 
def color_percent_cell(value, plain_text: str, width: int = 9) -> str: 
    """Color percentage cells: red when >80% or <25%; green otherwise.""" 
    padded=f"{plain_text:>{width}}" 
    if value is None or not sys.stdout.isatty() or os.environ.get("NO_COLOR") is not None: 
        return padded 
    try: 
        pct=float(value) 
    except (TypeError,ValueError): 
        return padded 
    reset="\033[0m" 
    if pct > 80 or pct < 25: 
        return f"\033[31m{padded}{reset}" 
    return f"\033[32m{padded}{reset}" 
 
 
def print_console(e: dict[str, Any]) -> None: 
    width = 158 
    print() 
    print("CLUSTER RESOURCE SUMMARY") 
    print("=" * width) 
    cost = e["cluster_cost_summary"] 
    total = cost.get("all_discovered_worker_node_cost") 
    active = cost.get("active_worker_node_cost") 
    historical = cost.get("deleted_or_historical_worker_node_cost") 
    lookback_days = int(e.get("lookback_days") or 0) 
    print(f"{lookback_days}-DAY CLUSTER COST : ${total:.2f}") 
    print(f"  Active nodes      : ${active:.2f}") 
    if historical: 
        print(f"  Historical nodes  : ${historical:.2f}") 
    unmatched = cost.get("unmatched_worker_node_cost", 0) 
    if unmatched: 
        print(f"  Unmatched cost     : ${unmatched:.2f}") 
 
    active_nodes, total_cores, total_memory_gib = cluster_resource_totals(e["cluster"]) 
    cpu_req_m, cpu_use_m, mem_req, mem_use = workload_totals(e["pods"]["workloads"]) 
    cpu_req_cores = cpu_req_m / 1000 
    cpu_use_cores = cpu_use_m / 1000 
    mem_req_gib = mem_req / (1024 ** 3) 
    mem_use_gib = mem_use / (1024 ** 3) 
    cpu_pct = cpu_use_cores / total_cores * 100 if total_cores else None 
    mem_pct = mem_use_gib / total_memory_gib * 100 if total_memory_gib else None 
 
    print() 
    
print(f"{'RESOURCE':<24}{'AVAILABLE':>16}{'POD_REQUESTS':>18}{'CURRENT_USAGE':>2
0}") 
    print("-" * 78) 
    print(f"{'CPU':<24}{total_cores:>13.1f} cores{cpu_req_cores:>11.1f} 
cores{cpu_use_cores:>10.1f} cores") 
    print(f"{'MEMORY':<24}{total_memory_gib:>13.1f} GiB{mem_req_gib:>13.1f} 
GiB{mem_use_gib:>15.1f} GiB") 
    print() 
    print(f"Active worker nodes      : {active_nodes}") 
    print(f"CPU usage / capacity     : {cpu_pct:.1f}%" if cpu_pct is not None else "CPU usage / 
capacity     : -") 
    print(f"Memory usage / capacity  : {mem_pct:.1f}%" if mem_pct is not None else "Memory 
usage / capacity  : -") 
 
    print() 
    print("NODE POOL UTILIZATION") 
    print("=" * width) 
    cost_header = f"{lookback_days}D_COST" 
    print(f"{'NODE_POOL':45} {'NODES':>5} {'CPU_PER_NODE':>14} {'MEM_PER_NODE':>14} 
{'TOTAL_CPU':>10} {'CPU_USED':>10} {'CPU_USAGE':>10} {'TOTAL_MEM':>10} 
{'MEM_USED':>10} {'MEM_USAGE':>10} {cost_header:>10}") 
    print("-" * 158) 
    for pool in e["node_pool_summary"]: 
        shape = pool.get("node_shape_config") or {} 
        ocpus = float(shape.get("ocpus") or 0) 
        cpu_per_node = ocpus * 2 
        mem_per_node = parse_memory_available(shape) 
        nodes = pool.get("active_node_count") or 0 
        total_cpu = cpu_per_node * nodes 
        total_mem = mem_per_node * nodes 
        cpu_now = pool.get("avg_current_cpu_percent") 
        mem_now = pool.get("avg_current_memory_percent") 
        cpu_used = total_cpu * cpu_now / 100 if cpu_now is not None else None 
        mem_used = total_mem * mem_now / 100 if mem_now is not None else None 
        cpu_used_txt = f"{cpu_used:.1f}c" if cpu_used is not None else "N/A" 
        mem_used_txt = f"{mem_used:.1f}Gi" if mem_used is not None else "N/A" 
        cpu_pct_txt = f"{cpu_now:.1f}%" if cpu_now is not None else "N/A" 
        mem_pct_txt = f"{mem_now:.1f}%" if mem_now is not None else "N/A" 
        cost_txt = f"${pool.get('active_cost', 0):.2f}" 
        print( 
            f"{str(pool.get('node_pool_name','-'))[:45]:45} " 
            f"{nodes:5d} " 
            f"{cpu_per_node:>11.0f}c " 
            f"{mem_per_node:>11.0f}Gi " 
            f"{total_cpu:>9.0f}c " 
            f"{cpu_used_txt:>10} " 
            f"{cpu_pct_txt:>10} " 
            f"{total_mem:>10.0f}Gi " 
            f"{mem_used_txt:>11} " 
            f"{mem_pct_txt:>10} " 
            f"{cost_txt:>10}" 
        ) 
 
    print() 
    print("ALL WORKLOADS") 
    print("=" * width) 
 
    workload_w = 64 
    print( 
        f"{'WORKLOAD':<{workload_w}}" 
        f"{'CPU_REQ':>10}" 
        f"{'CPU_USE':>10}" 
        f"{'CPU_%':>9}" 
        f"{'MEM_REQ':>10}" 
        f"{'MEM_USE':>10}" 
        f"{'MEM_%':>9}" 
        f"{'CURRENT_PODS':>18}" 
        f"{'HPA[MIN-MAX]':>15}" 
    ) 
    print("-" * (workload_w + 94)) 
 
    for item in e["pods"]["workloads"]: 
        hpa = item.get("hpa") 
        current = hpa.get("current_replicas") if hpa else None 
        minimum = hpa.get("min_replicas") if hpa else None 
        maximum = hpa.get("max_replicas") if hpa else None 
 
        current_txt = str(current) if current is not None else "NO_HPA" 
        minmax_txt = ( 
            f"[{minimum if minimum is not None else 'N/A'}-" 
            f"{maximum if maximum is not None else 'N/A'}]" 
            if hpa else "NO_HPA" 
        ) 
 
        mem_req = (item.get("memory_request_bytes") or 0) / (1024 ** 3) 
        mem_use = (item.get("memory_usage_bytes_now") or 0) / (1024 ** 3) 
 
        cpu_pct_value=item.get("cpu_request_utilization_now") 
        mem_pct_value=item.get("memory_request_utilization_now") 
 
        cpu_pct_plain=( 
            f"{cpu_pct_value:.1f}%" 
            if cpu_pct_value is not None 
            else "N/A" 
        ) 
        mem_pct_plain=( 
            f"{mem_pct_value:.1f}%" 
            if mem_pct_value is not None 
            else "N/A" 
        ) 
 
        cpu_pct_txt=color_percent_cell(cpu_pct_value,cpu_pct_plain,9) 
        mem_pct_txt=color_percent_cell(mem_pct_value,mem_pct_plain,9) 
 
        workload = friendly(item.get("workload", "")) 
        if len(workload) > workload_w - 1: 
            workload = workload[:workload_w - 4] + "..." 
 
        print( 
            f"{workload:<{workload_w}}" 
            f"{item.get('cpu_request_m', 0):>9.0f}m" 
            f"{item.get('cpu_usage_m_now', 0):>9.0f}m" 
            f"{cpu_pct_txt}" 
            f"{mem_req:>9.1f}Gi" 
            f"{mem_use:>9.1f}Gi" 
            f"{mem_pct_txt}" 
            f"{current_txt:>14}" 
            f"{minmax_txt:>15}" 
        ) 
 
 
def current_kubectl_context() -> str: 
    rc, out, _ = run(["kubectl", "config", "current-context"], timeout=15) 
    if rc != 0 or not out.strip(): 
        raise SystemExit( 
            "Unable to determine current kubectl context. " 
            "Run `kubectl config current-context`." 
        ) 
    return out.strip() 
 
 
def discover_cluster_id_from_current_context() -> str | None: 
    rc, out, _ = run( 
        ["kubectl", "config", "view", "--minify", "-o", "json"], 
        timeout=15, 
    ) 
    if rc != 0: 
        return None 
 
    try: 
        doc = json.loads(out) 
    except json.JSONDecodeError: 
        return None 
 
    current = doc.get("current-context") 
    user_name = None 
 
    for ctx in doc.get("contexts") or []: 
        if ctx.get("name") == current: 
            user_name = (ctx.get("context") or {}).get("user") 
            break 
 
    for user in doc.get("users") or []: 
        if user.get("name") != user_name: 
            continue 
 
        exec_cfg = (user.get("user") or {}).get("exec") or {} 
        args = exec_cfg.get("args") or [] 
 
        for i, arg in enumerate(args): 
            if arg == "--cluster-id" and i + 1 < len(args): 
                value = str(args[i + 1]).strip() 
                if value.startswith("ocid1.cluster."): 
                    return value 
 
    for cluster in doc.get("clusters") or []: 
        name = str(cluster.get("name") or "") 
        match = re.search(r"(ocid1\.cluster\.[A-Za-z0-9._-]+)", name) 
        if match: 
            return match.group(1) 
 
    return None 
 
 
def resolve_cluster_id(explicit: str | None = None) -> tuple[str, str]: 
    if explicit: 
        return explicit, "CLI argument" 
 
    cluster_id = discover_cluster_id_from_current_context() 
    if cluster_id: 
        return cluster_id, "current kubectl context" 
 
    fallback = os.environ.get("OKE_CLUSTER_ID") 
    if fallback: 
        return fallback, "OKE_CLUSTER_ID fallback" 
 
    raise SystemExit( 
        "Unable to determine OKE cluster ID from the current kubectl context. " 
        "Use --cluster-id <OCID> or set OKE_CLUSTER_ID." 
    ) 
 
 
def context_scoped_path(base_path: str, context_name: str, cluster_id: str, lookback_days: int) -> str: 
    path = Path(base_path) 
    safe_context = re.sub(r"[^A-Za-z0-9._-]+", "_", context_name).strip("_") or "default" 
    cluster_suffix = cluster_id[-16:] if cluster_id else "unknown" 
    window_suffix = f"{lookback_days}d" 
 
    if path.suffix: 
        return str( 
            path.with_name( 
                f"{path.stem}_{safe_context}_{cluster_suffix}_{window_suffix}{path.suffix}" 
            ) 
        ) 
 
    return str( 
        path.with_name( 
            f"{path.name}_{safe_context}_{cluster_suffix}_{window_suffix}" 
        ) 
    ) 
 
 
def main(): 
    ap=argparse.ArgumentParser(description='Single-file read-only OKE analyzer') 
    ap.add_argument('--days',type=int,default=30) 
    ap.add_argument('--workers',type=int,default=10) 
    ap.add_argument('--retries',type=int,default=3) 
    ap.add_argument('--checkpoint',default='cost_checkpoint.json') 
    ap.add_argument('--json-out',default='evidence.json') 
    ap.add_argument('--skip-genai',action='store_true') 
    ap.add_argument('--rerun',action='store_true',help='Ignore existing checkpoint, recollect all 
data, and overwrite evidence') 
    ap.add_argument('--cluster-id',default=None,help='Optional explicit OKE cluster OCID 
override') 
 
    a=ap.parse_args() 
    profile=req_env('OCI_PROFILE') 
    tenancy=req_env('OCI_TENANCY_ID') 
    region=req_env('OCI_REGION') 
 
    context_name=current_kubectl_context() 
    cluster_id, cluster_source=resolve_cluster_id(a.cluster_id) 
 
    checkpoint_path=context_scoped_path( 
        a.checkpoint, context_name, cluster_id, a.days 
    ) 
    json_out_path=context_scoped_path( 
        a.json_out, context_name, cluster_id, a.days 
    ) 
 
    model=os.environ.get('OCI_MODEL_ID') 
 
    if a.rerun: 
        checkpoint_file=Path(checkpoint_path) 
        evidence_file=Path(json_out_path) 
 
        if checkpoint_file.exists(): 
            checkpoint_file.unlink() 
 
        if evidence_file.exists(): 
            evidence_file.unlink() 
 
        print( 
            "Rerun requested: existing checkpoint/evidence cleared; " 
            "collecting all data again.", 
            file=sys.stderr, 
        ) 
 
    now=datetime.now(timezone.utc) 
    end=now.replace(hour=0,minute=0,second=0,microsecond=0) 
    start=end-timedelta(days=a.days) 
 
    print( 
        f"Profile: {profile}\n" 
        f"Region: {region}\n" 
        f"Kubectl context: {context_name}\n" 
        f"Cluster: {cluster_id}\n" 
        f"Cluster source: {cluster_source}\n" 
        f"Checkpoint: {checkpoint_path}\n" 
        f"Evidence: {json_out_path}\n" 
        f"Usage window: {start.isoformat()} to {end.isoformat()}", 
        file=sys.stderr, 
    ) 
 
    cluster=discover_cluster(profile,cluster_id) 
    ids=cluster['worker_instance_ids'] 
 
    now_for_nodes=datetime.now(timezone.utc) 
    node_info={} 
    for n in cluster.get("worker_nodes",[]): 
        rid=n.get("node_id") 
        created=n.get("time_created") 
        age="unknown" 
        if created: 
            try: 
                dt=datetime.fromisoformat(str(created).replace("Z","+00:00")) 
                if dt.tzinfo is None: 
                    dt=dt.replace(tzinfo=timezone.utc) 
                seconds=max(0,int((now_for_nodes-dt).total_seconds())) 
                if seconds < 3600: 
                    age=f"{max(1,seconds//60)} min" 
                elif seconds < 86400: 
                    age=f"{max(1,seconds//3600)} hours" 
                elif seconds < 30*86400: 
                    age=f"{max(1,seconds//86400)} days" 
                else: 
                    months=max(1,seconds//(30*86400)) 
                    age=f"{months} month" if months == 1 else f"{months} months" 
            except Exception: 
                age="unknown" 
 
        node_info[rid]={ 
            "name": n.get("name"), 
            "lifecycle_state": n.get("lifecycle_state"), 
            "age": age, 
        } 
 
    effective_workers=max(1,min(a.workers,12)) 
    print( 
        f"Found {len(cluster['node_pools'])} node pool(s) and " 
        f"{len(ids)} worker node(s).", 
        file=sys.stderr, 
    ) 
    print( 
        f"Collecting worker-node costs with {effective_workers} concurrent requests...", 
        file=sys.stderr, 
    ) 
 
    rows=collect_costs( 
        profile, 
        tenancy, 
        ids, 
        start, 
        end, 
        effective_workers, 
        max(1,min(a.retries,5)), 
        checkpoint_path, 
        node_info, 
    ) 
 
    pods=collect_pods() 
    pools=summarize_pools(cluster,rows,pods) 
 
    node_by_id={ 
        n.get('node_id'):n 
        for n in cluster.get('worker_nodes',[]) 
        if n.get('node_id') 
    } 
 
    active_ids={ 
        node_id 
        for node_id,node in node_by_id.items() 
        if str(node.get('lifecycle_state','')).upper()=='ACTIVE' 
    } 
 
    known_non_active_ids={ 
        node_id 
        for node_id,node in node_by_id.items() 
        if str(node.get('lifecycle_state','')).upper()!='ACTIVE' 
    } 
 
    active=sum( 
        float(r.get('cost') or 0) 
        for r in rows 
        if r.get('resource_id') in active_ids 
    ) 
 
    hist=sum( 
        float(r.get('cost') or 0) 
        for r in rows 
        if r.get('resource_id') in known_non_active_ids 
    ) 
 
    unmatched=sum( 
        float(r.get('cost') or 0) 
        for r in rows 
        if r.get('resource_id') not in active_ids 
        and r.get('resource_id') not in known_non_active_ids 
    ) 
 
    e={ 
        "generated_at":now.isoformat(), 
        "lookback_days":a.days, 
        "usage_window":{ 
            "start":start.isoformat(), 
            "end":end.isoformat() 
        }, 
        "cluster":cluster, 
        "cluster_cost_summary":{ 
            "active_worker_node_cost":round(active,6), 
            "deleted_or_historical_worker_node_cost":round(hist,6), 
            "unmatched_worker_node_cost":round(unmatched,6), 
            "all_discovered_worker_node_cost":round(active+hist+unmatched,6) 
        }, 
        "node_pool_summary":pools, 
        "pods":pods, 
        "cost_totals":aggregate_costs(rows), 
    } 
 
    Path(json_out_path).write_text( 
        json.dumps(e,indent=2,default=str) 
    ) 
 
    print_console(e) 
 
    if a.skip_genai: 
        print('\nGenAI skipped.') 
        return 
 
    if not model: 
        raise SystemExit( 
            'Missing required environment variable: OCI_MODEL_ID' 
        ) 
 
    print( 
        '\nSending cluster + pod + HPA evidence to OCI Generative AI...' 
    ) 
 
    print('\n=== OKE OPTIMIZATION RECOMMENDATIONS ===\n') 
 
    raw_ai=genai( 
        profile, 
        region, 
        os.environ.get( 
            'OCI_COMPARTMENT_ID', 
            cluster['cluster']['compartment_id'] 
        ), 
        model, 
        ai_prompt(e) 
    ) 
 
    print(format_ai_result(raw_ai))

if __name__ == "__main__":
    main()
