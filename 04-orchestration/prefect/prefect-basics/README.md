# 🌀 Prefect Basics

Orquestração de pipelines com Prefect 2.x: flows, tasks, deployments, schedules e observabilidade via Prefect Cloud — com menos boilerplate que o Airflow.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph CODE["📝 Código Python"]
        F["@flow\n(pipeline)"]
        T["@task\n(unidade de trabalho)"]
        F --> T
    end

    subgraph PREFECT["☁️ Prefect Cloud / Server"]
        UI["UI de Monitoramento"]
        API["API de Deploy e Trigger"]
        LOG["Log Centralizado"]
    end

    subgraph INFRA["🖥️ Infraestrutura de Execução"]
        W1["Work Pool\n(Kubernetes / Process / Docker)"]
        W2["Worker\n(executa os flows)"]
        W1 --> W2
    end

    CODE -->|"prefect deploy"| PREFECT
    PREFECT -->|"agenda e monitora"| INFRA
    INFRA -->|"resultados e logs"| PREFECT
```

---

## 🧠 Conceitos Fundamentais

### Prefect vs Airflow — a diferença de filosofia

Airflow: você define o DAG como grafo de operadores. A lógica de negócio fica dentro dos operators. O pipeline é a estrutura.

Prefect: você escreve código Python puro com decorators `@flow` e `@task`. O pipeline é o código. Menos boilerplate, mais Pythônico, mais fácil de testar localmente sem infraestrutura.

O Prefect é especialmente superior para: pipelines que precisam ser testados como funções Python normais, equipes sem experiência profunda em Airflow, e casos onde o deploy precisa ser rápido.

### Flows e Tasks

Um **Flow** é uma função Python decorada com `@flow`. Define o pipeline e pode chamar tasks ou outros flows (subflows).

Uma **Task** é uma função decorada com `@task`. Unidade de trabalho com retry, cache e observabilidade automáticos. Tasks dentro de um flow rodam em paralelo automaticamente quando não têm dependências entre si.

### Deployments — como o Prefect agenda execuções

Um Deployment é a configuração de como um flow deve ser executado: qual infra usar, qual schedule, quais parâmetros default. Você cria via `prefect deploy` ou `prefect.yaml`.

---

## 🐍 Código

```python
# pipeline/orders_pipeline.py
from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash
from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule
from datetime import timedelta, date
import pandas as pd


# ─────────────────────────────────────────────
# Tasks: unidades de trabalho com retry e cache
# ─────────────────────────────────────────────

@task(
    name="extract-orders",
    retries=3,
    retry_delay_seconds=30,
    retry_jitter_factor=0.5,
    # Cache: não re-executa se a mesma task com os mesmos inputs rodou nas últimas 24h
    cache_key_fn=task_input_hash,
    cache_expiration=timedelta(hours=24),
    tags=["extraction", "orders"],
)
def extract_orders(run_date: str) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info(f"Extracting orders for {run_date}")

    # Em produção: lê da API ou banco
    df = pd.DataFrame([
        {"order_id": "ORD-001", "total": 150.0, "status": "delivered"},
        {"order_id": "ORD-002", "total": 299.9, "status": "pending"},
    ])

    logger.info(f"Extracted {len(df):,} records")
    return df


@task(
    name="validate-orders",
    retries=1,
    tags=["validation"],
)
def validate_orders(df: pd.DataFrame, error_threshold: float = 0.05) -> pd.DataFrame:
    logger = get_run_logger()

    total = len(df)
    valid_df = df[df["order_id"].notna() & (df["total"] > 0)]
    error_rate = (total - len(valid_df)) / total

    logger.info(f"Validation: {len(valid_df)}/{total} valid ({error_rate:.1%} errors)")

    if error_rate > error_threshold:
        raise ValueError(f"Error rate {error_rate:.1%} above threshold {error_threshold:.1%}")

    return valid_df


@task(
    name="load-to-s3",
    retries=2,
    retry_delay_seconds=60,
    tags=["loading"],
)
def load_to_s3(df: pd.DataFrame, run_date: str) -> str:
    logger = get_run_logger()

    # Em produção: usa boto3 para escrever Parquet no S3
    output_path = f"s3://my-lake/silver/orders/date={run_date}/data.parquet"
    logger.info(f"Loaded {len(df):,} records to {output_path}")

    return output_path


@task(name="run-dbt-models", tags=["dbt"])
def run_dbt(select: str) -> bool:
    import subprocess
    result = subprocess.run(
        ["dbt", "build", "--select", select, "--profiles-dir", "/app/dbt"],
        capture_output=True, text=True
    )
    if result.returncode != 0:
        raise RuntimeError(f"dbt failed:\n{result.stderr}")
    return True


# ─────────────────────────────────────────────
# Flow principal
# ─────────────────────────────────────────────
@flow(
    name="orders-daily-pipeline",
    description="Pipeline diário de pedidos: extração, validação, carga e transformação",
    retries=0,  # Retries no flow level — prefer retries nas tasks
    log_prints=True,
)
def orders_pipeline(run_date: str = str(date.today())) -> dict:
    logger = get_run_logger()
    logger.info(f"Starting pipeline for {run_date}")

    # Extração (com cache — não re-executa se rodou hoje com o mesmo run_date)
    raw_df = extract_orders(run_date)

    # Validação
    valid_df = validate_orders(raw_df)

    # Carga
    s3_path = load_to_s3(valid_df, run_date)

    # Transformação dbt (tasks em paralelo quando sem dependência)
    staging_ok = run_dbt("staging")

    # dbt marts depende do staging — executa após
    if staging_ok:
        run_dbt("marts")

    result = {
        "run_date": run_date,
        "records_extracted": len(raw_df),
        "records_loaded": len(valid_df),
        "s3_path": s3_path,
        "status": "success",
    }

    logger.info(f"Pipeline complete: {result}")
    return result


# ─────────────────────────────────────────────
# Subflows — flows chamados por outros flows
# ─────────────────────────────────────────────
@flow(name="data-quality-checks")
def run_quality_checks(run_date: str) -> bool:
    """Subflow de qualidade — pode ser chamado por múltiplos flows."""
    logger = get_run_logger()
    logger.info(f"Running quality checks for {run_date}")
    # Em produção: queries de validação no DW
    return True


@flow(name="master-pipeline")
def master_pipeline(run_date: str = str(date.today())):
    """Flow master que orquestra múltiplos subflows."""
    # Executa o pipeline de pedidos
    orders_result = orders_pipeline(run_date=run_date)

    # Executa qualidade após o pipeline (dependência explícita via resultado)
    if orders_result["status"] == "success":
        run_quality_checks(run_date=run_date)


# ─────────────────────────────────────────────
# Deployment — agendamento via código
# ─────────────────────────────────────────────
if __name__ == "__main__":
    # Cria deployment com schedule diário
    deployment = Deployment.build_from_flow(
        flow=orders_pipeline,
        name="orders-daily",
        schedule=CronSchedule(cron="0 3 * * *", timezone="UTC"),
        parameters={"run_date": str(date.today())},
        tags=["orders", "daily", "production"],
        work_queue_name="default",
    )
    deployment.apply()
    print("✅ Deployment criado")
```

### `prefect.yaml` — configuração declarativa

```yaml
# prefect.yaml
name: data-engineering-pipelines
prefect-version: 2.14.0

build: null
push: null

pull:
  - prefect.deployments.steps.git_clone:
      repository: https://github.com/seu-usuario/data-engineering-fundamentals.git
      branch: main

deployments:
  - name: orders-daily
    entrypoint: pipeline/orders_pipeline.py:orders_pipeline
    schedule:
      cron: "0 3 * * *"
      timezone: UTC
    parameters:
      run_date: "{{ now | strftime('%Y-%m-%d') }}"
    work_pool:
      name: default-process-pool
    tags:
      - orders
      - daily
      - production
```

### Executar localmente e fazer deploy

```bash
# Instala Prefect
pip install prefect

# Roda o flow localmente (sem servidor)
python pipeline/orders_pipeline.py

# Inicia o servidor local
prefect server start

# Em outra janela: faz o deploy
prefect deploy --all

# Inicia um worker para executar os flows agendados
prefect worker start --pool default-process-pool

# Trigger manual via CLI
prefect deployment run orders-daily-pipeline/orders-daily --param run_date=2024-01-15
```

---

## ✅ Checklist de Produção

- [ ] Retries configurados nas tasks, não no flow (granularidade maior)
- [ ] Cache em tasks de extração idempotentes (`cache_key_fn=task_input_hash`)
- [ ] Secrets via `prefect.blocks` (não em variáveis de ambiente hardcoded)
- [ ] Tags para filtrar flows na UI
- [ ] `log_prints=True` no flow para capturar prints dos workers
- [ ] Work Pool configurado por ambiente (dev: Process, prod: Kubernetes)

---

## 🔗 Próximo Módulo

→ [05 — Modern Data Stack Scenarios](../../05-modern-data-stack/)
