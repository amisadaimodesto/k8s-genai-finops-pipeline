# ☸️ Kubernetes GenAI & FinOps Data Lakehouse Pipeline

> **🌐 Live Demo:** **[Acessar Control Plane ao Vivo (Render Cloud)](https://k8s-genai-finops-pipeline.onrender.com)**  
> *(Nota: Hospedado em instância gratuita — caso esteja hibernando por inatividade, o primeiro acesso leva ~40–50 segundos para inicializar o contêiner).*



Pipeline distribuído, assíncrono e tolerante a falhas projetado para rodar tanto em **Kubernetes (`k3d` / GKE / EKS)** quanto em **Cloud Standalone (Hugging Face Spaces / Docker)** para ingestão, auditoria fiscal/contratual com **IA Generativa (Gemini Structured Outputs + Fallback Determinístico)**, armazenamento colunar **Parquet (`SeaweedFS S3`)** e consolidação analítica **Gold (`DuckDB` + `Polars`)**.



## 🏗️ Arquitetura Cloud-Native



```mermaid

flowchart LR

    P[Producer Job<br/>Batch Sintético] -->|XADD| R[(Redis Streams<br/>Fila + Token Bucket)]

    R -->|Consumer Group| W1[Pod Atlas & Apollo]

    R -->|Consumer Group| W2[Pod Athena & Helios]

    W1 & W2 -->|Schemas Inválidos| DLQ[(Redis DLQ<br/>Quarentena)]

    W1 & W2 -->|Parquet Particionado| S3[(SeaweedFS S3<br/>Camada Silver)]

    S3 -->|SQL Vetorial| G[Gold Analytics & Control Plane<br/>DuckDB + Polars + FastAPI]

```



## 📂 Estrutura do Repositório



* `src/producer.py`: Gerador de carga sintética (faturas cloud, NFS-e, aditivos contratuais e ~7% de payloads corrompidos para testar quarentena).

* `src/worker.py`: Consumidor distribuído com validação rígida **Pydantic**, *Token Bucket Rate Limiter*, fallback determinístico/Gemini e escrita em Parquet.

* `src/gold_analytics.py`: Relatório executivo consolidado via **DuckDB + Polars**.

* `src/dashboard.py`: Control Plane web com organograma SVG animado, mini-terminal *Under the Hood* ao vivo e alternância Light/Dark Mode.

* `k8s/`: Manifestos completos para cluster local `k3d` (Namespace, ConfigMap, Secret, Redis, SeaweedFS S3, Deployment + HPA e Batch Jobs).

* `k8s/cloud/`: Manifestos adaptados para nuvem gerenciada com `PersistentVolumeClaim` e `LoadBalancer`.



## 🚀 Execução Local no Kubernetes (`k3d`)



```bash

k3d registry create finops-registry --port 5050

k3d cluster create finops-cluster --agents 2 --registry-use k3d-finops-registry:5050



docker build -t localhost:5050/finops-pipeline:v1 .

docker push localhost:5050/finops-pipeline:v1



kubectl apply -f k8s/

kubectl port-forward -n finops-lakehouse svc/finops-dashboard-service 8080:8080

```

