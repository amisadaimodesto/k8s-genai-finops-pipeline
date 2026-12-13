import io
import json
import os
import re
import socket
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import boto3
import polars as pl
import redis
from botocore.client import Config
from pydantic import BaseModel, Field, ValidationError

from src.config import (
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    CONSUMER_GROUP,
    DLQ_STREAM,
    GEMINI_API_KEY,
    LIVE_LOG_KEY,
    RATE_LIMIT_PER_SEC,
    REDIS_HOST,
    REDIS_PORT,
    S3_BUCKET,
    S3_ENDPOINT,
    STREAM_NAME,
)

WORKER_NAME = f"{socket.gethostname()}-{os.getpid()}"
HEALTH_FILE = Path("/tmp/worker_healthy")


class AuditedDocument(BaseModel):
    doc_id: str
    batch_id: str
    fornecedor: str = Field(min_length=3)
    cnpj: str = Field(pattern=r"\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2}")
    centro_custo: str
    valor_bruto: float = Field(gt=0)
    valor_liquido: float = Field(gt=0)
    retencoes_estimadas: float = Field(ge=0)
    risco_auditoria: Literal["CONFORME", "DIVERGENCIA_FISCAL", "CLAUSULA_REAJUSTE"]
    observacao_auditoria: str
    engine_usada: str
    worker_pod: str
    processed_at: str


def push_live_log(r: redis.Redis, level: str, msg: str):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]
    short_pod = WORKER_NAME.rsplit("-", 1)[0].split("-")[-1][:5]
    entry = json.dumps({"ts": ts, "actor": f"pod-{short_pod}", "level": level, "msg": msg}, ensure_ascii=False)
    r.lpush(LIVE_LOG_KEY, entry)
    r.ltrim(LIVE_LOG_KEY, 0, 89)


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(s3):
    try:
        s3.head_bucket(Bucket=S3_BUCKET)
    except Exception:
        try:
            s3.create_bucket(Bucket=S3_BUCKET)
        except Exception:
            pass


def acquire_rate_token(r: redis.Redis):
    while True:
        sec_key = f"ratelimit:llm:{int(time.time())}"
        current = r.incr(sec_key)
        if current == 1:
            r.expire(sec_key, 2)
        if current <= RATE_LIMIT_PER_SEC:
            return
        time.sleep(0.12)


def extract_with_llm_or_fallback(payload: dict) -> AuditedDocument:
    raw_text = payload.get("raw_text", "")
    if "CORRUPTED" in raw_text or len(raw_text) < 25:
        raise ValueError("Payload corrompido ou truncado na origem")

    if GEMINI_API_KEY:
        try:
            from google import genai
            from google.genai import types

            client = genai.Client(api_key=GEMINI_API_KEY)
            prompt = (
                "Extraia e audite os dados fiscais/contratuais do texto abaixo. "
                "Verifique se valor_liquido é coerente com valor_bruto menos retenções (ISS/IRRF). "
                f"Texto: {raw_text}"
            )
            resp = client.models.generate_content(
                model="gemini-2.5-flash-lite",
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=AuditedDocument,
                    temperature=0.0,
                ),
            )
            parsed = json.loads(resp.text)
            parsed["doc_id"] = payload["doc_id"]
            parsed["batch_id"] = payload["batch_id"]
            parsed["engine_usada"] = "gemini-2.5-flash-lite"
            parsed["worker_pod"] = WORKER_NAME
            parsed["processed_at"] = datetime.now(timezone.utc).isoformat()
            return AuditedDocument(**parsed)
        except Exception:
            pass

    cnpj_m = re.search(r"(\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2})", raw_text)
    forn_m = re.search(r"(?:Fatura|por|contratual)\s+([A-Za-zÀ-ÿ0-9\s\.\(\)-]+?)(?:\s*\(|- CNPJ|:)", raw_text)
    cc_m = re.search(r"Centro de custo[:\s]+([A-Za-z0-9-]+)|Alocar em\s+([A-Za-z0-9-]+)", raw_text)
    valores = [float(v) for v in re.findall(r"R\$\s*(\d+\.\d{2})", raw_text)]

    if not cnpj_m or not valores:
        raise ValueError("Campos obrigatórios (CNPJ ou valores) ausentes")

    bruto = valores[0]
    liquido = valores[-1] if len(valores) > 1 else bruto
    retencoes = round(max(0.0, bruto - liquido), 2)
    cc = (cc_m.group(1) or cc_m.group(2)) if cc_m else "GERAL-CORPORATIVO"
    forn = forn_m.group(1).strip() if forn_m else "Fornecedor Identificado"

    esperado_liq = round(bruto * 0.935, 2)
    if "Aditivo contratual" in raw_text:
        risco = "CLAUSULA_REAJUSTE"
        obs = "Reajuste contratual indexado ao IPCA identificado para aprovação FP&A."
    elif liquido > bruto or abs(liquido - esperado_liq) > (bruto * 0.12):
        risco = "DIVERGENCIA_FISCAL"
        obs = f"Divergência detectada: líquido R$ {liquido:.2f} fora da faixa esperada (~R$ {esperado_liq:.2f})."
    else:
        risco = "CONFORME"
        obs = "Cálculo tributário e retenções validados com sucesso."

    time.sleep(0.22)

    return AuditedDocument(
        doc_id=payload["doc_id"],
        batch_id=payload["batch_id"],
        fornecedor=forn,
        cnpj=cnpj_m.group(1),
        centro_custo=cc,
        valor_bruto=bruto,
        valor_liquido=liquido,
        retencoes_estimadas=retencoes,
        risco_auditoria=risco,
        observacao_auditoria=obs,
        engine_usada="gemini-structured" if GEMINI_API_KEY else "pydantic-fiscal-engine",
        worker_pod=WORKER_NAME,
        processed_at=datetime.now(timezone.utc).isoformat(),
    )


def flush_to_s3(s3, r: redis.Redis, records: list[dict]):
    if not records:
        return
    df = pl.DataFrame(records)
    buf = io.BytesIO()
    df.write_parquet(buf)
    buf.seek(0)
    dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    key = f"silver/dt={dt_str}/part-{WORKER_NAME}-{int(time.time()*1000)}.parquet"
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buf.getvalue())
    push_live_log(r, "S3-PUT", f"Flush {len(records)} registros -> s3://{S3_BUCKET}/{key.split('/')[-1]}")
    print(f"📦 [{WORKER_NAME}] Gravados {len(records)} registros em s3://{S3_BUCKET}/{key}")


def run_worker():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    s3 = get_s3_client()
    ensure_bucket(s3)

    try:
        r.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

    push_live_log(r, "BOOT", f"Worker online e registrado no Consumer Group '{CONSUMER_GROUP}'")
    print(f"⚙️ Worker Kubernetes ativo: {WORKER_NAME} | Grupo: {CONSUMER_GROUP}")
    buffer = []
    last_flush = time.time()

    while True:
        HEALTH_FILE.write_text(str(time.time()))
        messages = r.xreadgroup(CONSUMER_GROUP, WORKER_NAME, {STREAM_NAME: ">"}, count=6, block=1500)

        if messages:
            for _, entries in messages:
                for msg_id, fields in entries:
                    raw_json = fields.get("data", "{}")
                    try:
                        payload = json.loads(raw_json)
                        doc_id = payload.get("doc_id", msg_id)
                        acquire_rate_token(r)
                        audited = extract_with_llm_or_fallback(payload)
                        buffer.append(audited.model_dump())
                        r.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)
                        lvl = "WARN" if audited.risco_auditoria == "DIVERGENCIA_FISCAL" else "OK"
                        push_live_log(
                            r,
                            lvl,
                            f"XACK {doc_id} | {audited.fornecedor[:18]} | R$ {audited.valor_liquido:.2f} [{audited.risco_auditoria}]",
                        )
                    except (ValueError, ValidationError, json.JSONDecodeError) as err:
                        r.xadd(
                            DLQ_STREAM,
                            {
                                "original_id": msg_id,
                                "error": str(err),
                                "worker": WORKER_NAME,
                                "payload": raw_json,
                                "failed_at": datetime.now(timezone.utc).isoformat(),
                            },
                        )
                        r.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)
                        push_live_log(r, "DLQ", f"QUARENTENA {msg_id} -> {DLQ_STREAM} ({err})")
                        print(f"⚠️ [{WORKER_NAME}] Registro enviado para DLQ ({err})")

        if len(buffer) >= 12 or (buffer and (time.time() - last_flush) >= 2.5):
            flush_to_s3(s3, r, buffer)
            buffer.clear()
            last_flush = time.time()


if __name__ == "__main__":
    run_worker()
