import io
import json
import os
from pathlib import Path
import random
import threading
import time
import uuid
from datetime import datetime, timezone

import boto3
import duckdb
import polars as pl
import redis
from botocore.client import Config
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from pydantic import ValidationError

from src.config import (
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    CONSUMER_GROUP,
    DLQ_STREAM,
    LIVE_LOG_KEY,
    RATE_LIMIT_PER_SEC,
    REDIS_HOST,
    REDIS_PORT,
    S3_BUCKET,
    S3_ENDPOINT,
    STREAM_NAME,
)
from src.local_runtime import BROKER, LOCAL_SILVER
from src.producer import FORNECEDORES, TEMPLATES, generate_batch
from src.worker import extract_with_llm_or_fallback

app = FastAPI(title="K8s GenAI & FinOps Control Plane")

ORDERED_HERO_NAMES = ["Atlas", "Apollo", "Athena", "Helios", "Orion", "Vega"]


def is_k8s_cluster_available() -> bool:
    if os.getenv("FORCE_STANDALONE", "").lower() == "true":
        return False
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, socket_connect_timeout=0.6)
        return bool(r.ping())
    except Exception:
        return False


K8S_MODE = is_k8s_cluster_available()
_standalone_started = False


def _standalone_worker_loop(hero_name: str, pod_id: str):
    worker_full = f"finops-genai-worker-{pod_id}-1"
    BROKER.consumers[worker_full] = {"name": worker_full, "friendly": f"Pod {hero_name} ({pod_id})", "pending": 0}
    BROKER.push_log(f"pod-{pod_id}", "BOOT", f"Pod {hero_name} online (Standalone Cloud Runtime)")
    buffer = []
    last_flush = time.time()

    while True:
        try:
            msg_id, payload = BROKER.stream_queue.get(timeout=1.0)
            BROKER.consumers[worker_full]["pending"] = 1
            try:
                BROKER.acquire_rate_token(RATE_LIMIT_PER_SEC)
                audited = extract_with_llm_or_fallback(payload)
                audited.worker_pod = worker_full
                buffer.append(audited.model_dump())
                lvl = "WARN" if audited.risco_auditoria == "DIVERGENCIA_FISCAL" else "OK"
                BROKER.push_log(
                    f"pod-{pod_id}",
                    lvl,
                    f"XACK {audited.doc_id} | {audited.fornecedor[:18]} | R$ {audited.valor_liquido:.2f} [{audited.risco_auditoria}]",
                )
            except (ValueError, ValidationError) as err:
                BROKER.dlq.appendleft({
                    "id": msg_id,
                    "error": str(err),
                    "worker_raw": worker_full,
                    "failed_at": datetime.now(timezone.utc).isoformat(),
                })
                BROKER.push_log(f"pod-{pod_id}", "DLQ", f"QUARENTENA {msg_id} -> {DLQ_STREAM} ({err})")
            finally:
                BROKER.consumers[worker_full]["pending"] = 0
                BROKER.stream_queue.task_done()
        except Exception:
            pass

        if len(buffer) >= 12 or (buffer and (time.time() - last_flush) >= 2.0):
            df = pl.DataFrame(buffer)
            dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            part_dir = LOCAL_SILVER / f"dt={dt_str}"
            part_dir.mkdir(parents=True, exist_ok=True)
            fname = f"part-{worker_full}-{int(time.time()*1000)}.parquet"
            df.write_parquet(part_dir / fname)
            BROKER.push_log(f"pod-{pod_id}", "S3-PUT", f"Flush {len(buffer)} registros -> silver/dt={dt_str}/{fname}")
            buffer.clear()
            last_flush = time.time()


def _standalone_generate_batch(total_docs: int):
    batch_id = f"batch-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    BROKER.push_log("PRODUCER-JOB", "INFO", f"XADD iniciado | lote={batch_id} | docs={total_docs} -> {STREAM_NAME}")
    for _ in range(total_docs):
        doc_id = f"DOC-{uuid.uuid4().hex[:8].upper()}"
        forn, cnpj, cc, _ = random.choice(FORNECEDORES)
        bruto = round(random.uniform(1200.0, 28500.0), 2)
        iss = round(bruto * 0.05, 2)
        irrf = round(bruto * 0.015, 2)
        desc = round(random.uniform(0.0, 350.0), 2)
        roll = random.random()
        if roll < 0.07:
            payload = {
                "doc_id": doc_id,
                "batch_id": batch_id,
                "raw_text": "###CORRUPTED_ENCODING_TRUNCATED_XML_0x00FF###",
            }
        else:
            liquido = round(bruto - iss - irrf + (450.0 if roll < 0.16 else 0.0), 2)
            text = random.choice(TEMPLATES).format(
                forn=forn, cnpj=cnpj, bruto=bruto, iss=iss, irrf=irrf,
                desc=desc, liquido=liquido, cc=cc, nf=random.randint(10000, 99999)
            )
            payload = {"doc_id": doc_id, "batch_id": batch_id, "raw_text": text}
        BROKER.publish(payload)
    BROKER.push_log("PRODUCER-JOB", "OK", f"Publicados {total_docs} eventos no Stream. Processando com 4 Pods...")


@app.on_event("startup")
def startup_runtime():
    global _standalone_started
    if not K8S_MODE and not _standalone_started:
        _standalone_started = True
        pods = [("Atlas", "atl01"), ("Apollo", "apo02"), ("Athena", "ath03"), ("Helios", "hel04")]
        for hero, pid in pods:
            t = threading.Thread(target=_standalone_worker_loop, args=(hero, pid), daemon=True)
            t.start()
        # Carga inicial automática para o dashboard já abrir populado na nuvem
        threading.Timer(0.8, _standalone_generate_batch, args=(96,)).start()


def assign_pod_names(raw_pods: list[str]) -> dict[str, str]:
    unique_bases = sorted({p.rsplit("-", 1)[0] if "-" in p else p for p in raw_pods if p})
    mapping = {}
    for idx, base in enumerate(unique_bases):
        hero = ORDERED_HERO_NAMES[idx] if idx < len(ORDERED_HERO_NAMES) else f"Node-{idx+1}"
        short_id = base.split("-")[-1][:5]
        mapping[base] = f"Pod {hero} ({short_id})"
    return mapping


def get_clients():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    return r, s3


@app.get("/api/metrics")
def get_metrics():
    frames = []
    parquet_count = 0
    stream_len = 0
    pending_count = 0
    dlq_len = 0
    raw_consumers = []
    dlq_samples = []
    live_logs = []

    if K8S_MODE:
        r, s3 = get_clients()
        stream_len = r.xlen(STREAM_NAME)
        dlq_len = r.xlen(DLQ_STREAM)
        try:
            pending_info = r.xpending(STREAM_NAME, CONSUMER_GROUP)
            pending_count = pending_info.get("pending", 0) if isinstance(pending_info, dict) else 0
            raw_consumers = r.xinfo_consumers(STREAM_NAME, CONSUMER_GROUP)
        except Exception:
            pass

        try:
            for msg_id, fields in r.xrevrange(DLQ_STREAM, count=6):
                dlq_samples.append({
                    "id": msg_id,
                    "error": fields.get("error", ""),
                    "worker_raw": fields.get("worker", ""),
                    "failed_at": fields.get("failed_at", ""),
                })
        except Exception:
            pass

        try:
            for item in r.lrange(LIVE_LOG_KEY, 0, 45):
                live_logs.append(json.loads(item))
        except Exception:
            pass

        resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix="silver/")
        objs = resp.get("Contents", [])
        parquet_count = len(objs)
        for obj in objs:
            body = s3.get_object(Bucket=S3_BUCKET, Key=obj["Key"])["Body"].read()
            frames.append(pl.read_parquet(io.BytesIO(body)))
    else:
        stream_len = BROKER.stream_total
        pending_count = BROKER.stream_queue.qsize()
        dlq_len = len(BROKER.dlq)
        dlq_samples = list(BROKER.dlq)[:6]
        live_logs = list(BROKER.live_logs)[:45]
        raw_consumers = [
            {"name": k, "pending": v["pending"], "idle": 0}
            for k, v in BROKER.consumers.items()
        ]
        files = sorted(LOCAL_SILVER.rglob("*.parquet"))
        parquet_count = len(files)
        for f in files:
            frames.append(pl.read_parquet(f))

    total_docs = 0
    total_bruto = 0.0
    total_liquido = 0.0
    alertas_fiscais = 0
    by_cc = []
    raw_pods_db = []
    raw_recent = []

    if frames:
        df = pl.concat(frames)
        total_docs = len(df)
        con = duckdb.connect()
        con.register("silver_docs", df)

        kpi = con.execute("""
            SELECT
                COALESCE(ROUND(SUM(valor_bruto), 2), 0),
                COALESCE(ROUND(SUM(valor_liquido), 2), 0),
                COALESCE(SUM(CASE WHEN risco_auditoria = 'DIVERGENCIA_FISCAL' THEN 1 ELSE 0 END), 0)
            FROM silver_docs
        """).fetchone()
        total_bruto, total_liquido, alertas_fiscais = float(kpi[0]), float(kpi[1]), int(kpi[2])

        by_cc = con.execute("""
            SELECT
                centro_custo,
                COUNT(*) AS qtd_docs,
                ROUND(SUM(valor_bruto), 2) AS total_bruto,
                ROUND(SUM(valor_liquido), 2) AS total_liquido,
                SUM(CASE WHEN risco_auditoria = 'DIVERGENCIA_FISCAL' THEN 1 ELSE 0 END) AS alertas
            FROM silver_docs
            GROUP BY centro_custo
            ORDER BY total_bruto DESC
        """).pl().to_dicts()

        raw_pods_db = con.execute("""
            SELECT worker_pod, COUNT(*) AS docs
            FROM silver_docs
            GROUP BY worker_pod
            ORDER BY docs DESC
        """).pl().to_dicts()

        raw_recent = con.execute("""
            SELECT doc_id, fornecedor, centro_custo, valor_bruto, valor_liquido, risco_auditoria, worker_pod
            FROM silver_docs
            ORDER BY processed_at DESC
            LIMIT 10
        """).pl().to_dicts()

    active_raw_names = [c.get("name", "") for c in raw_consumers if c.get("name")]
    all_raw_names = active_raw_names + [p["worker_pod"] for p in raw_pods_db]
    name_map = assign_pod_names(all_raw_names)

    def resolve_name(raw_w: str) -> str:
        base = raw_w.rsplit("-", 1)[0] if "-" in raw_w else raw_w
        return name_map.get(base, raw_w)

    pod_counts = {p["worker_pod"]: p["docs"] for p in raw_pods_db}

    consumers = []
    for c in raw_consumers:
        rn = c.get("name", "")
        consumers.append({
            "raw_name": rn,
            "friendly_name": resolve_name(rn),
            "pending": c.get("pending", 0),
            "idle_ms": c.get("idle", 0),
            "processed_total": pod_counts.get(rn, 0),
        })
    consumers.sort(key=lambda x: x["friendly_name"])

    by_pod = [
        {
            "raw_pod": p["worker_pod"],
            "worker_pod": resolve_name(p["worker_pod"]),
            "docs": p["docs"],
        }
        for p in raw_pods_db
    ]

    recent_docs = []
    for d in raw_recent:
        d["worker_friendly"] = resolve_name(d["worker_pod"])
        recent_docs.append(d)

    for item in dlq_samples:
        item["worker"] = resolve_name(item["worker_raw"])

    return {
        "runtime_mode": "kubernetes-k3s-cluster" if K8S_MODE else "cloud-standalone-emulated-k8s",
        "k8s": {
            "stream_total": stream_len,
            "pending_in_flight": pending_count,
            "dlq_count": dlq_len,
            "rate_limit_sec": RATE_LIMIT_PER_SEC,
            "parquet_files": parquet_count,
            "active_consumers": consumers,
            "live_logs": live_logs,
        },
        "finops": {
            "total_docs": total_docs,
            "total_bruto": total_bruto,
            "total_liquido": total_liquido,
            "alertas_fiscais": alertas_fiscais,
            "by_cc": by_cc,
            "by_pod": by_pod,
            "recent_docs": recent_docs,
            "dlq_samples": dlq_samples,
        },
    }


@app.post("/api/trigger-batch/{size}")
def trigger_batch(size: int = 120):
    safe_size = max(10, min(size, 500))
    if K8S_MODE:
        generate_batch(safe_size)
    else:
        _standalone_generate_batch(safe_size)
    return {"status": "ok", "injected": safe_size, "k8s_mode": K8S_MODE}


@app.get("/", response_class=HTMLResponse)
def index():
    return """<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>K8s GenAI & FinOps Control Plane</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
  <style>
    :root {
      --bg-page: #050914; --bg-card: #0f172a; --bg-sub: #1e293b;
      --border-card: #1e293b; --text-main: #f1f5f9; --text-muted: #94a3b8;
      --svg-bg: #080f1e; --svg-box: #0f172a; --svg-stroke: #334155;
    }
    html.light {
      --bg-page: #f1f5f9; --bg-card: #ffffff; --bg-sub: #f8fafc;
      --border-card: #cbd5e1; --text-main: #0f172a; --text-muted: #475569;
      --svg-bg: #f8fafc; --svg-box: #ffffff; --svg-stroke: #cbd5e1;
    }
    body { background-color: var(--bg-page); color: var(--text-main); transition: background-color 0.25s, color 0.25s; }
    .k8s-card { background-color: var(--bg-card); border: 1px solid var(--border-card); }
    .k8s-sub { background-color: var(--bg-sub); border: 1px solid var(--border-card); }
    .text-theme-main { color: var(--text-main); }
    .text-theme-muted { color: var(--text-muted); }
    @keyframes dashFlow { to { stroke-dashoffset: -28; } }
    @keyframes spinGear { from { transform: rotate(0deg); } to { transform: rotate(360deg); } }
    .pipe-anim { stroke-dasharray: 5 5; animation: dashFlow 1.2s linear infinite; }
    .pipe-fast { stroke-dasharray: 5 5; animation: dashFlow 0.35s linear infinite; }
    .gear-spin { transform-origin: center; transform-box: fill-box; animation: spinGear 7s linear infinite; }
    .gear-fast { transform-origin: center; transform-box: fill-box; animation: spinGear 1.4s linear infinite; }
  </style>
</head>
<body class="min-h-screen p-4 md:p-6 font-sans">
  <div class="max-w-7xl mx-auto space-y-6">
    <header class="k8s-card rounded-2xl p-5 flex flex-col lg:flex-row lg:items-center lg:justify-between gap-4">
      <div>
        <div class="inline-flex items-center gap-2 text-xs font-semibold text-sky-500 bg-sky-500/10 border border-sky-500/30 px-3 py-1 rounded-full mb-2">
          <span class="w-2 h-2 rounded-full bg-emerald-400 animate-ping"></span>
          <span id="runtime-badge">Kubernetes Cluster: finops-cluster • Namespace: finops-lakehouse</span>
        </div>
        <h1 class="text-2xl font-bold text-theme-main">☸️ K8s GenAI & FinOps Lakehouse — Control Plane</h1>
        <p class="text-xs text-theme-muted mt-1">Topologia ao vivo dos Pods Workers (Atlas, Apollo, Athena, Helios), telemetria Under the Hood e Lakehouse S3 + DuckDB.</p>
      </div>
      <div class="flex flex-wrap items-center gap-3">
        <button id="theme-toggle" type="button" onclick="toggleTheme()" class="k8s-sub hover:border-sky-500 text-xs font-semibold px-3.5 py-2.5 rounded-lg cursor-pointer transition flex items-center gap-2">
          <span id="theme-icon">☀️</span><span id="theme-label">Light Mode</span>
        </button>
        <button onclick="injectBatch(120)" id="btn-inject" class="bg-sky-500 hover:bg-sky-400 text-slate-950 font-bold text-xs px-4 py-2.5 rounded-lg cursor-pointer transition shadow-lg shadow-sky-500/20">
          ⚡ Injetar +120 Docs na Fila
        </button>
        <span id="last-sync" class="text-[11px] font-mono text-theme-muted k8s-sub px-3 py-2 rounded-lg">Sync...</span>
      </div>
    </header>

    <section class="grid grid-cols-1 xl:grid-cols-12 gap-6">
      <div class="k8s-card rounded-2xl p-5 xl:col-span-8 space-y-3">
        <div class="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
          <div>
            <h2 class="text-base font-bold text-theme-main">🗺️ Organograma Vivo do Cluster Kubernetes</h2>
            <p class="text-xs text-theme-muted">Os 4 Pods Workers consumindo em paralelo via Consumer Group.</p>
          </div>
          <span id="cluster-flow-badge" class="text-[11px] font-mono text-emerald-500 bg-emerald-500/10 border border-emerald-500/30 px-2.5 py-1 rounded self-start">WORKERS: 4 PODS ACTIVE</span>
        </div>
        <div class="w-full overflow-x-auto rounded-xl border" style="border-color: var(--border-card); background-color: var(--svg-bg);">
          <svg viewBox="0 0 980 410" class="w-full min-w-[760px] h-auto select-none">
            <defs>
              <marker id="arr-sky" viewBox="0 0 10 10" refX="7" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M 0 1 L 10 5 L 0 9 z" fill="#0ea5e9" /></marker>
              <marker id="arr-emerald" viewBox="0 0 10 10" refX="7" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M 0 1 L 10 5 L 0 9 z" fill="#10b981" /></marker>
              <marker id="arr-rose" viewBox="0 0 10 10" refX="7" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M 0 1 L 10 5 L 0 9 z" fill="#f43f5e" /></marker>
              <marker id="arr-amber" viewBox="0 0 10 10" refX="7" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M 0 1 L 10 5 L 0 9 z" fill="#f59e0b" /></marker>
              <path id="p-prod-redis" d="M 155 205 L 205 205" />
              <path id="p-r-w1" d="M 370 165 C 410 165, 420 82, 462 82" />
              <path id="p-r-w2" d="M 370 190 C 410 190, 420 164, 462 164" />
              <path id="p-r-w3" d="M 370 218 C 410 218, 420 246, 462 246" />
              <path id="p-r-w4" d="M 370 245 C 410 245, 420 328, 462 328" />
              <path id="p-w-s3-top" d="M 695 125 C 735 125, 745 145, 780 145" />
              <path id="p-w-s3-bot" d="M 695 245 C 735 245, 745 180, 780 180" />
              <path id="p-w-dlq" d="M 695 328 C 735 328, 745 328, 780 328" />
            </defs>
            <rect x="10" y="10" width="960" height="390" rx="14" fill="none" stroke="#0ea5e9" stroke-width="1.4" stroke-dasharray="6 5" opacity="0.55" />
            <text x="24" y="30" fill="#0ea5e9" font-size="10.5" font-weight="700" letter-spacing="0.8">☸️ NAMESPACE: finops-lakehouse (Multi-Pod Parallel Processing)</text>
            <rect x="22" y="125" width="132" height="160" rx="11" fill="var(--svg-box)" stroke="#38bdf8" stroke-width="1.8" />
            <rect x="22" y="125" width="132" height="25" rx="9" fill="#0284c7" />
            <text x="88" y="141" text-anchor="middle" fill="#ffffff" font-size="10" font-weight="700">Producer Job</text>
            <text x="88" y="168" text-anchor="middle" fill="var(--text-main)" font-size="11" font-weight="700">Batch Loader</text>
            <text x="88" y="188" text-anchor="middle" fill="var(--text-muted)" font-size="9.5">• Cloud &amp; SaaS</text>
            <text x="88" y="204" text-anchor="middle" fill="var(--text-muted)" font-size="9.5">• NFS-e / ISS</text>
            <text x="88" y="220" text-anchor="middle" fill="var(--text-muted)" font-size="9.5">• Contratos</text>
            <text x="88" y="236" text-anchor="middle" fill="#f43f5e" font-size="9.5">• ~7% Ruído DLQ</text>
            <text x="88" y="268" text-anchor="middle" fill="#38bdf8" font-size="9.5" font-family="monospace">XADD Stream</text>
            <use href="#p-prod-redis" fill="none" stroke="#0ea5e9" stroke-width="2" marker-end="url(#arr-sky)" class="pipe-anim" />
            <circle r="4" fill="#38bdf8"><animateMotion dur="0.9s" repeatCount="indefinite"><mpath href="#p-prod-redis" /></animateMotion></circle>

            <rect x="212" y="105" width="158" height="200" rx="11" fill="var(--svg-box)" stroke="#a855f7" stroke-width="1.8" />
            <rect x="212" y="105" width="158" height="25" rx="9" fill="#7e22ce" />
            <text x="291" y="121" text-anchor="middle" fill="#ffffff" font-size="10" font-weight="700">Broker: redis-service</text>
            <text x="291" y="148" text-anchor="middle" fill="var(--text-main)" font-size="11" font-weight="700">Redis Streams</text>
            <rect x="223" y="160" width="136" height="42" rx="7" fill="#a855f7" fill-opacity="0.12" stroke="#a855f7" stroke-width="1" />
            <text x="291" y="176" text-anchor="middle" fill="#c084fc" font-size="9.5" font-weight="700">finops:documents</text>
            <text id="svg-redis-total" x="291" y="192" text-anchor="middle" fill="var(--text-main)" font-size="9.5" font-family="monospace">Total: - | Pend: -</text>
            <rect x="223" y="212" width="136" height="42" rx="7" fill="#0ea5e9" fill-opacity="0.12" stroke="#0ea5e9" stroke-width="1" />
            <text x="291" y="228" text-anchor="middle" fill="#38bdf8" font-size="9.5" font-weight="700">Token Bucket</text>
            <text id="svg-rate-limit" x="291" y="244" text-anchor="middle" fill="var(--text-muted)" font-size="9.5" font-family="monospace">16 req/s Guard</text>
            <text x="291" y="286" text-anchor="middle" fill="var(--text-muted)" font-size="9.5">XREADGROUP &rarr; 4 Pods</text>

            <use href="#p-r-w1" fill="none" stroke="#10b981" stroke-width="1.8" marker-end="url(#arr-emerald)" class="pipe-anim" />
            <use href="#p-r-w2" fill="none" stroke="#10b981" stroke-width="1.8" marker-end="url(#arr-emerald)" class="pipe-anim" />
            <use href="#p-r-w3" fill="none" stroke="#10b981" stroke-width="1.8" marker-end="url(#arr-emerald)" class="pipe-anim" />
            <use href="#p-r-w4" fill="none" stroke="#10b981" stroke-width="1.8" marker-end="url(#arr-emerald)" class="pipe-anim" />
            <circle r="3.5" fill="#34d399"><animateMotion dur="1.1s" repeatCount="indefinite"><mpath href="#p-r-w1" /></animateMotion></circle>
            <circle r="3.5" fill="#34d399"><animateMotion dur="1.1s" begin="0.25s" repeatCount="indefinite"><mpath href="#p-r-w2" /></animateMotion></circle>
            <circle r="3.5" fill="#34d399"><animateMotion dur="1.1s" begin="0.5s" repeatCount="indefinite"><mpath href="#p-r-w3" /></animateMotion></circle>
            <circle r="3.5" fill="#34d399"><animateMotion dur="1.1s" begin="0.75s" repeatCount="indefinite"><mpath href="#p-r-w4" /></animateMotion></circle>

            <rect x="448" y="38" width="262" height="346" rx="13" fill="none" stroke="#10b981" stroke-width="1.5" stroke-dasharray="5 4" />
            <text x="579" y="54" text-anchor="middle" fill="#10b981" font-size="10" font-weight="700">Deployment + HPA (4 Réplicas Ativas)</text>

            <g><rect x="466" y="62" width="228" height="68" rx="9" fill="var(--svg-box)" stroke="#10b981" stroke-width="1.6" />
              <circle cx="484" cy="82" r="8" fill="none" stroke="#10b981" stroke-width="3" stroke-dasharray="3 2.5" class="gear-spin" />
              <text id="svg-w0-name" x="499" y="86" fill="var(--text-main)" font-size="11" font-weight="700">Pod Atlas</text>
              <text id="svg-w0-status" x="684" y="85" text-anchor="end" fill="#10b981" font-size="9" font-weight="700">● RUNNING</text>
              <text id="svg-w0-stats" x="478" y="114" fill="#38bdf8" font-size="10" font-weight="700" font-family="monospace">Auditados: 0 docs</text></g>

            <g><rect x="466" y="140" width="228" height="68" rx="9" fill="var(--svg-box)" stroke="#10b981" stroke-width="1.6" />
              <circle cx="484" cy="160" r="8" fill="none" stroke="#10b981" stroke-width="3" stroke-dasharray="3 2.5" class="gear-spin" />
              <text id="svg-w1-name" x="499" y="164" fill="var(--text-main)" font-size="11" font-weight="700">Pod Apollo</text>
              <text id="svg-w1-status" x="684" y="163" text-anchor="end" fill="#10b981" font-size="9" font-weight="700">● RUNNING</text>
              <text id="svg-w1-stats" x="478" y="192" fill="#38bdf8" font-size="10" font-weight="700" font-family="monospace">Auditados: 0 docs</text></g>

            <g><rect x="466" y="218" width="228" height="68" rx="9" fill="var(--svg-box)" stroke="#10b981" stroke-width="1.6" />
              <circle cx="484" cy="238" r="8" fill="none" stroke="#10b981" stroke-width="3" stroke-dasharray="3 2.5" class="gear-spin" />
              <text id="svg-w2-name" x="499" y="242" fill="var(--text-main)" font-size="11" font-weight="700">Pod Athena</text>
              <text id="svg-w2-status" x="684" y="241" text-anchor="end" fill="#10b981" font-size="9" font-weight="700">● RUNNING</text>
              <text id="svg-w2-stats" x="478" y="270" fill="#38bdf8" font-size="10" font-weight="700" font-family="monospace">Auditados: 0 docs</text></g>

            <g><rect x="466" y="296" width="228" height="68" rx="9" fill="var(--svg-box)" stroke="#10b981" stroke-width="1.6" />
              <circle cx="484" cy="316" r="8" fill="none" stroke="#10b981" stroke-width="3" stroke-dasharray="3 2.5" class="gear-spin" />
              <text id="svg-w3-name" x="499" y="320" fill="var(--text-main)" font-size="11" font-weight="700">Pod Helios</text>
              <text id="svg-w3-status" x="684" y="319" text-anchor="end" fill="#10b981" font-size="9" font-weight="700">● RUNNING</text>
              <text id="svg-w3-stats" x="478" y="348" fill="#38bdf8" font-size="10" font-weight="700" font-family="monospace">Auditados: 0 docs</text></g>

            <use href="#p-w-s3-top" fill="none" stroke="#f59e0b" stroke-width="1.8" marker-end="url(#arr-amber)" class="pipe-anim" />
            <use href="#p-w-s3-bot" fill="none" stroke="#f59e0b" stroke-width="1.8" marker-end="url(#arr-amber)" class="pipe-anim" />
            <use href="#p-w-dlq" fill="none" stroke="#f43f5e" stroke-width="1.8" marker-end="url(#arr-rose)" class="pipe-anim" />
            <circle r="3.5" fill="#fbbf24"><animateMotion dur="1.1s" repeatCount="indefinite"><mpath href="#p-w-s3-top" /></animateMotion></circle>
            <circle r="3.5" fill="#fbbf24"><animateMotion dur="1.1s" begin="0.4s" repeatCount="indefinite"><mpath href="#p-w-s3-bot" /></animateMotion></circle>
            <circle r="3.5" fill="#fb7185"><animateMotion dur="1.6s" repeatCount="indefinite"><mpath href="#p-w-dlq" /></animateMotion></circle>

            <rect x="784" y="64" width="170" height="184" rx="11" fill="var(--svg-box)" stroke="#f59e0b" stroke-width="1.8" />
            <rect x="784" y="64" width="170" height="25" rx="9" fill="#d97706" />
            <text x="869" y="80" text-anchor="middle" fill="#ffffff" font-size="10" font-weight="700">Storage: seaweedfs-s3</text>
            <text x="869" y="108" text-anchor="middle" fill="var(--text-main)" font-size="11" font-weight="700">S3 Data Lakehouse</text>
            <text x="869" y="128" text-anchor="middle" fill="var(--text-muted)" font-size="9.5">Camada Silver (Parquet)</text>
            <text x="869" y="145" text-anchor="middle" fill="var(--text-muted)" font-size="9.5">Partição dt=YYYY-MM-DD</text>
            <text x="869" y="162" text-anchor="middle" fill="#38bdf8" font-size="9.5">Gold Query: DuckDB + Polars</text>
            <text id="svg-s3-files" x="869" y="205" text-anchor="middle" fill="#f59e0b" font-size="10.5" font-weight="700" font-family="monospace">- arquivos .parquet</text>
            <text id="svg-gold-docs" x="869" y="226" text-anchor="middle" fill="#10b981" font-size="10.5" font-weight="700" font-family="monospace">- docs auditados</text>

            <rect x="784" y="268" width="170" height="104" rx="11" fill="var(--svg-box)" stroke="#f43f5e" stroke-width="1.6" />
            <text x="869" y="290" text-anchor="middle" fill="#f43f5e" font-size="10.5" font-weight="700">⚠️ Quarentena DLQ</text>
            <text x="869" y="308" text-anchor="middle" fill="var(--text-muted)" font-size="9.5">finops:documents:dlq</text>
            <text x="869" y="325" text-anchor="middle" fill="var(--text-muted)" font-size="9">Falhas de Schema / Ruído</text>
            <text id="svg-dlq-count" x="869" y="354" text-anchor="middle" fill="#fb7185" font-size="10.5" font-weight="700" font-family="monospace">- isolados</text>
          </svg>
        </div>
      </div>

      <div class="bg-[#04070f] border border-slate-800 rounded-2xl p-4 xl:col-span-4 flex flex-col justify-between h-[475px]">
        <div class="flex items-center justify-between pb-3 border-b border-slate-800">
          <div class="flex items-center gap-2">
            <span class="w-2.5 h-2.5 rounded-full bg-rose-500"></span>
            <span class="w-2.5 h-2.5 rounded-full bg-amber-400"></span>
            <span class="w-2.5 h-2.5 rounded-full bg-emerald-500"></span>
            <span class="text-xs font-mono font-bold text-slate-200 ml-1">under-the-hood@k3s:~# logs -f</span>
          </div>
          <span class="text-[10px] font-mono text-emerald-400 bg-emerald-500/10 px-2 py-0.5 rounded">LIVE STREAM</span>
        </div>
        <div id="live-terminal" class="flex-1 overflow-y-auto py-3 space-y-1.5 font-mono text-[11px] leading-relaxed">
          <div class="text-slate-500">Aguardando eventos do cluster...</div>
        </div>
        <div class="pt-2 border-t border-slate-800 flex items-center justify-between text-[10px] font-mono text-slate-400">
          <span>Stream: finops:live:logs</span>
          <span id="terminal-count">0 eventos</span>
        </div>
      </div>
    </section>

    <section class="grid grid-cols-2 lg:grid-cols-5 gap-4">
      <div class="k8s-card rounded-xl p-4"><span class="text-xs text-theme-muted">Docs Auditados (Silver)</span><div id="kpi-docs" class="text-2xl font-bold text-theme-main mt-1">-</div><span id="kpi-files" class="text-[11px] text-sky-500 font-mono">- arquivos Parquet</span></div>
      <div class="k8s-card rounded-xl p-4"><span class="text-xs text-theme-muted">Volume Bruto Auditado</span><div id="kpi-bruto" class="text-2xl font-bold text-emerald-500 mt-1">-</div><span id="kpi-liquido" class="text-[11px] text-theme-muted">Líquido: -</span></div>
      <div class="k8s-card rounded-xl p-4"><span class="text-xs text-theme-muted">Divergências Fiscais</span><div id="kpi-alertas" class="text-2xl font-bold text-amber-500 mt-1">-</div><span class="text-[11px] text-amber-500/80">Retenção fora da faixa</span></div>
      <div class="k8s-card rounded-xl p-4"><span class="text-xs text-theme-muted">Dead-Letter Queue (DLQ)</span><div id="kpi-dlq" class="text-2xl font-bold text-rose-500 mt-1">-</div><span id="kpi-dlq-sub" class="text-[11px] text-rose-500/80">Payloads isolados</span></div>
      <div class="k8s-card rounded-xl p-4 col-span-2 lg:col-span-1"><span class="text-xs text-theme-muted">Em Trânsito (Stream)</span><div id="kpi-pending" class="text-2xl font-bold text-purple-500 mt-1">-</div><span id="kpi-rate" class="text-[11px] text-theme-muted font-mono">Rate Limit: -/s</span></div>
    </section>

    <section class="grid grid-cols-1 lg:grid-cols-3 gap-6">
      <div class="k8s-card rounded-xl p-5 lg:col-span-2"><h2 class="text-sm font-bold text-theme-main mb-3">💰 Consolidado Financeiro por Centro de Custo (DuckDB Gold)</h2><div class="h-64"><canvas id="ccChart"></canvas></div></div>
      <div class="k8s-card rounded-xl p-5"><h2 class="text-sm font-bold text-theme-main mb-3">☸️ Balanceamento de Carga por Pod Worker</h2><div class="h-64"><canvas id="podChart"></canvas></div></div>
    </section>

    <section class="grid grid-cols-1 lg:grid-cols-3 gap-6">
      <div class="k8s-card rounded-xl p-5 lg:col-span-2 overflow-x-auto">
        <h2 class="text-sm font-bold text-theme-main mb-3">📄 Últimos Documentos Auditados no Lakehouse</h2>
        <table class="w-full text-left text-xs">
          <thead class="text-theme-muted border-b" style="border-color: var(--border-card);"><tr><th class="pb-2">Doc ID</th><th class="pb-2">Fornecedor</th><th class="pb-2">Centro Custo</th><th class="pb-2 text-right">Líquido</th><th class="pb-2">Status</th><th class="pb-2">Pod Worker</th></tr></thead>
          <tbody id="recent-tbody" class="divide-y divide-slate-700/30"></tbody>
        </table>
      </div>
      <div class="k8s-card rounded-xl p-5 overflow-x-auto"><h2 class="text-sm font-bold text-rose-500 mb-3">⚠️ Quarentena / Dead-Letter Queue (DLQ)</h2><div id="dlq-list" class="space-y-2.5 text-xs"></div></div>
    </section>
  </div>

  <script>
    let isLight = localStorage.getItem('k8s-dashboard-theme') === 'light';
    let ccChart = null, podChart = null;
    const brl = (v) => Number(v || 0).toLocaleString('pt-BR', { style: 'currency', currency: 'BRL' });

    function applyTheme(light) {
      isLight = light;
      document.documentElement.classList.toggle('light', light);
      document.getElementById('theme-icon').textContent = light ? '🌙' : '☀️';
      document.getElementById('theme-label').textContent = light ? 'Dark Mode' : 'Light Mode';
      localStorage.setItem('k8s-dashboard-theme', light ? 'light' : 'dark');
      const tickColor = light ? '#475569' : '#94a3b8';
      const gridColor = light ? '#e2e8f0' : '#1e293b';
      if (ccChart) { ccChart.options.scales.x.ticks.color = tickColor; ccChart.options.scales.y.ticks.color = tickColor; ccChart.options.scales.y.grid.color = gridColor; ccChart.update('none'); }
      if (podChart) { podChart.options.plugins.legend.labels.color = tickColor; podChart.update('none'); }
    }
    function toggleTheme() { applyTheme(!isLight); }

    async function injectBatch(size) {
      const btn = document.getElementById('btn-inject');
      const badge = document.getElementById('cluster-flow-badge');
      btn.disabled = true; btn.textContent = '⏳ Publicando no Stream...';
      badge.textContent = 'BURST ACTIVE: +120 DOCS IN STREAM';
      document.querySelectorAll('.pipe-anim').forEach(el => el.classList.add('pipe-fast'));
      document.querySelectorAll('.gear-spin').forEach(el => el.classList.add('gear-fast'));
      try { await fetch(`/api/trigger-batch/${size}`, { method: 'POST' }); setTimeout(refreshData, 400); }
      finally {
        setTimeout(() => {
          btn.disabled = false; btn.textContent = '⚡ Injetar +120 Docs na Fila';
          badge.textContent = 'WORKERS: 4 PODS ACTIVE';
          document.querySelectorAll('.pipe-anim').forEach(el => el.classList.remove('pipe-fast'));
          document.querySelectorAll('.gear-spin').forEach(el => el.classList.remove('gear-fast'));
        }, 4000);
      }
    }

    async function refreshData() {
      try {
        const res = await fetch('/api/metrics');
        const data = await res.json();
        const { k8s, finops, runtime_mode } = data;
        document.getElementById('runtime-badge').textContent = runtime_mode === 'kubernetes-k3s-cluster'
          ? 'Kubernetes Cluster: finops-cluster (k3s) • Namespace: finops-lakehouse'
          : 'Cloud Runtime: Multi-Pod Emulated Topology • Namespace: finops-lakehouse';
        document.getElementById('kpi-docs').textContent = finops.total_docs;
        document.getElementById('kpi-files').textContent = `${k8s.parquet_files} arquivos Parquet`;
        document.getElementById('kpi-bruto').textContent = brl(finops.total_bruto);
        document.getElementById('kpi-liquido').textContent = `Líquido: ${brl(finops.total_liquido)}`;
        document.getElementById('kpi-alertas').textContent = finops.alertas_fiscais;
        document.getElementById('kpi-dlq').textContent = k8s.dlq_count;
        document.getElementById('kpi-pending').textContent = k8s.pending_in_flight;
        document.getElementById('kpi-rate').textContent = `Rate Limit: ${k8s.rate_limit_sec} req/s`;
        document.getElementById('last-sync').textContent = `Sync: ${new Date().toLocaleTimeString('pt-BR')}`;

        document.getElementById('svg-redis-total').textContent = `Total: ${k8s.stream_total} | Pend: ${k8s.pending_in_flight}`;
        document.getElementById('svg-rate-limit').textContent = `${k8s.rate_limit_sec} req/s Guard`;
        document.getElementById('svg-s3-files').textContent = `${k8s.parquet_files} arquivos .parquet`;
        document.getElementById('svg-dlq-count').textContent = `${k8s.dlq_count} isolados`;
        document.getElementById('svg-gold-docs').textContent = `${finops.total_docs} docs auditados`;

        const workers = k8s.active_consumers || [];
        const defaults = ['Pod Atlas', 'Pod Apollo', 'Pod Athena', 'Pod Helios'];
        for (let i = 0; i < 4; i++) {
          const w = workers[i];
          document.getElementById(`svg-w${i}-name`).textContent = w ? w.friendly_name : defaults[i];
          document.getElementById(`svg-w${i}-stats`).textContent = w ? `Auditados: ${w.processed_total} docs | Pend: ${w.pending}` : 'Aguardando...';
          document.getElementById(`svg-w${i}-status`).textContent = w ? (w.pending > 0 ? '⚡ BUSY' : '● RUNNING') : '○ IDLE';
        }

        const term = document.getElementById('live-terminal');
        const logs = k8s.live_logs || [];
        document.getElementById('terminal-count').textContent = `${logs.length} eventos`;
        if (logs.length > 0) {
          term.innerHTML = logs.map(l => {
            const c = l.level === 'DLQ' ? 'text-rose-400' : l.level === 'WARN' ? 'text-amber-400' : l.level === 'S3-PUT' ? 'text-sky-400' : (l.level === 'INFO' || l.level === 'BOOT') ? 'text-purple-400' : 'text-emerald-400';
            return `<div class="border-b border-slate-900/90 pb-1"><span class="text-slate-500">[${l.ts}]</span> <span class="text-sky-300 font-semibold">[${l.actor}]</span> <span class="${c} font-bold">[${l.level}]</span> <span class="text-slate-300">${l.msg}</span></div>`;
          }).join('');
        }

        const tickColor = isLight ? '#475569' : '#94a3b8';
        const gridColor = isLight ? '#e2e8f0' : '#1e293b';
        const ccLabels = finops.by_cc.map(x => x.centro_custo), ccValues = finops.by_cc.map(x => x.total_bruto);
        if (!ccChart) {
          ccChart = new Chart(document.getElementById('ccChart'), {
            type: 'bar', data: { labels: ccLabels, datasets: [{ data: ccValues, backgroundColor: '#0ea5e9', borderRadius: 6 }] },
            options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { display: false } }, scales: { x: { ticks: { color: tickColor }, grid: { display: false } }, y: { ticks: { color: tickColor }, grid: { color: gridColor } } } }
          });
        } else { ccChart.data.labels = ccLabels; ccChart.data.datasets[0].data = ccValues; ccChart.update('none'); }

        const podLabels = finops.by_pod.map(x => x.worker_pod), podValues = finops.by_pod.map(x => x.docs);
        if (!podChart) {
          podChart = new Chart(document.getElementById('podChart'), {
            type: 'doughnut', data: { labels: podLabels, datasets: [{ data: podValues, backgroundColor: ['#38bdf8', '#10b981', '#a855f7', '#f59e0b'], borderWidth: 0 }] },
            options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { position: 'bottom', labels: { color: tickColor, font: { size: 11 } } } } }
          });
        } else { podChart.data.labels = podLabels; podChart.data.datasets[0].data = podValues; podChart.update('none'); }

        document.getElementById('recent-tbody').innerHTML = finops.recent_docs.map(d => {
          const badge = d.risco_auditoria === 'DIVERGENCIA_FISCAL' ? '<span class="px-2 py-0.5 rounded bg-amber-500/20 text-amber-500 font-semibold">DIVERGÊNCIA</span>'
            : d.risco_auditoria === 'CLAUSULA_REAJUSTE' ? '<span class="px-2 py-0.5 rounded bg-purple-500/20 text-purple-500 font-semibold">REAJUSTE</span>'
            : '<span class="px-2 py-0.5 rounded bg-emerald-500/20 text-emerald-500 font-semibold">CONFORME</span>';
          return `<tr><td class="py-2 font-mono text-sky-500 font-semibold">${d.doc_id}</td><td class="py-2 text-theme-main">${d.fornecedor}</td><td class="py-2 text-theme-muted">${d.centro_custo}</td><td class="py-2 text-right font-mono text-theme-main">${brl(d.valor_liquido)}</td><td class="py-2">${badge}</td><td class="py-2 font-mono text-[11px] text-emerald-500 font-semibold">${d.worker_friendly}</td></tr>`;
        }).join('');

        document.getElementById('dlq-list').innerHTML = finops.dlq_samples.length ? finops.dlq_samples.map(item =>
          `<div class="bg-rose-500/10 border border-rose-500/30 rounded-lg p-2.5"><div class="font-mono text-[11px] text-rose-500 font-semibold">${item.id}</div><div class="text-theme-main mt-0.5">${item.error}</div><div class="text-[10px] text-theme-muted mt-1">Isolado por: ${item.worker}</div></div>`
        ).join('') : '<div class="text-theme-muted">Nenhum registro na DLQ.</div>';
      } catch (e) { console.error(e); }
    }
    applyTheme(isLight); refreshData(); setInterval(refreshData, 1500);
  </script>
</body>
</html>"""
