import io
import boto3
import duckdb
import polars as pl
import redis
from botocore.client import Config
from src.config import (
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    DLQ_STREAM,
    REDIS_HOST,
    REDIS_PORT,
    S3_BUCKET,
    S3_ENDPOINT,
)


def build_gold_report():
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix="silver/")
    objs = resp.get("Contents", [])
    if not objs:
        print("Nenhum arquivo Parquet encontrado na camada Silver ainda.")
        return

    frames = []
    for obj in objs:
        body = s3.get_object(Bucket=S3_BUCKET, Key=obj["Key"])["Body"].read()
        frames.append(pl.read_parquet(io.BytesIO(body)))

    df_silver = pl.concat(frames)
    con = duckdb.connect()
    con.register("silver_docs", df_silver)

    resumo = con.execute("""
        SELECT
            centro_custo,
            COUNT(*) AS qtd_docs,
            ROUND(SUM(valor_bruto), 2) AS total_bruto,
            ROUND(SUM(valor_liquido), 2) AS total_liquido,
            SUM(CASE WHEN risco_auditoria = 'DIVERGENCIA_FISCAL' THEN 1 ELSE 0 END) AS alertas_fiscais
        FROM silver_docs
        GROUP BY centro_custo
        ORDER BY total_bruto DESC
    """).pl()

    pods = con.execute("""
        SELECT worker_pod, COUNT(*) AS docs_processados
        FROM silver_docs
        GROUP BY worker_pod
        ORDER BY docs_processados DESC
    """).pl()

    dlq_count = r.xlen(DLQ_STREAM)

    print("\n================ RELATÓRIO EXECUTIVO FINOPS (CAMADA GOLD) ================")
    print(f"Total de documentos auditados no Lakehouse S3: {len(df_silver)}")
    print(f"Total de payloads isolados na DLQ (Quarentena): {dlq_count}\n")
    print("--- Consolidado por Centro de Custo ---")
    print(resumo)
    print("\n--- Distribuição de Carga por Pod Worker Kubernetes ---")
    print(pods)
    print("==========================================================================\n")


if __name__ == "__main__":
    build_gold_report()
