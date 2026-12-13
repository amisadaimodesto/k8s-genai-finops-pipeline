import json
import os
import random
import uuid
from datetime import datetime, timezone
import redis
from src.config import LIVE_LOG_KEY, REDIS_HOST, REDIS_PORT, STREAM_NAME

FORNECEDORES = [
    ("AWS Cloud Services Brasil", "00.000.000/0001-91", "TI-Infraestrutura", "CLOUD_SAAS"),
    ("Databricks Inc. (Brazil)", "12.345.678/0001-55", "Engenharia-Dados", "CLOUD_SAAS"),
    ("Transportadora Rápido Sul", "98.765.432/0001-10", "Logistica-Operacoes", "FRETE_B2B"),
    ("Consultoria Tributária Alpha", "45.123.789/0001-22", "Controladoria-FPA", "SERVICOS_JURIDICOS"),
    ("Telecom Corporativa Vivo", "02.558.157/0001-62", "TI-Telecom", "TELECOM_LINK"),
]

TEMPLATES = [
    "Fatura {forn} (CNPJ {cnpj}) ref. competência 12/2026. Valor bruto R$ {bruto:.2f}, retenção de ISS 5% (R$ {iss:.2f}) e IRRF 1,5% (R$ {irrf:.2f}). Valor líquido a pagar R$ {liquido:.2f}. Centro de custo: {cc}. Pagamento via boleto 30 DDL.",
    "NFS-e #{nf} emitida por {forn} - CNPJ {cnpj}. Escopo: licenciamento e processamento analítico. Total da nota R$ {bruto:.2f} com desconto contratual de R$ {desc:.2f}, líquido R$ {liquido:.2f}. Alocar em {cc}.",
    "Aditivo contratual {forn} ({cnpj}): reajuste anual IPCA aplicado sobre mensalidade base de R$ {bruto:.2f}. Centro de custo {cc}. Cláusula de SLA 99.9% com multa de 10% em caso de indisponibilidade.",
]


def push_live_log(r: redis.Redis, actor: str, level: str, msg: str):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]
    entry = json.dumps({"ts": ts, "actor": actor, "level": level, "msg": msg}, ensure_ascii=False)
    r.lpush(LIVE_LOG_KEY, entry)
    r.ltrim(LIVE_LOG_KEY, 0, 89)


def generate_batch(total_docs: int = 120):
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    batch_id = f"batch-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    push_live_log(r, "PRODUCER-JOB", "INFO", f"XADD iniciado | lote={batch_id} | docs={total_docs} -> {STREAM_NAME}")

    sent = 0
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
                "source_system": "ERP-LEGACY-SAP",
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            }
        else:
            if roll < 0.16:
                liquido = round(bruto - iss - irrf + 450.0, 2)
            else:
                liquido = round(bruto - iss - irrf, 2)

            text = random.choice(TEMPLATES).format(
                forn=forn,
                cnpj=cnpj,
                bruto=bruto,
                iss=iss,
                irrf=irrf,
                desc=desc,
                liquido=liquido,
                cc=cc,
                nf=random.randint(10000, 99999),
            )
            payload = {
                "doc_id": doc_id,
                "batch_id": batch_id,
                "raw_text": text,
                "source_system": random.choice(["API-FISCAL", "PORTAL-FORNECEDOR", "EMAIL-ROBOT"]),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            }

        r.xadd(STREAM_NAME, {"data": json.dumps(payload, ensure_ascii=False)})
        sent += 1

    push_live_log(r, "PRODUCER-JOB", "OK", f"Publicados {sent} eventos no Redis Stream. Aguardando Consumer Group...")
    print(f"✅ {sent} eventos publicados no Redis Stream '{STREAM_NAME}'.")


if __name__ == "__main__":
    count = int(os.getenv("BATCH_SIZE", "150"))
    generate_batch(count)
