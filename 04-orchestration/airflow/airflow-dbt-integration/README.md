# 🔗 Airflow + dbt Integration

Orquestração de projetos dbt com Airflow: estratégias de integração, dag gerada a partir do manifest.json, retries granulares por modelo e monitoramento de resultados.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph AIRFLOW["🌬️ Airflow"]
        D1["DAG: dbt_daily_pipeline"]
        subgraph TASKS["Tasks geradas do manifest.json"]
            T1["stg_orders"]
            T2["stg_customers"]
            T3["int_orders_enriched"]
            T4["fct_orders"]
            T5["rpt_revenue_daily"]
            T1 & T2 --> T3 --> T4 --> T5
        end
        D1 --> TASKS
    end

    subgraph DBT["🔧 dbt"]
        M["manifest.json\n(grafo de dependências)"]
        R["run_results.json\n(resultado de cada model)"]
    end

    AIRFLOW <-->|"CLI / Python API"| DBT
    DBT --> R -->|"parse e alerta"| AIRFLOW

    style T4 fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Três estratégias de integração — escolha a certa

**Estratégia 1 — BashOperator simples:** `dbt run --select staging`. Rápido de implementar, mas uma task para todo o grupo. Se `stg_customers` falha, nenhum modelo do grupo começa.

**Estratégia 2 — Uma task por modelo (manifest):** lê o `manifest.json` e cria uma task Airflow por modelo dbt, respeitando as dependências. Retry granular, visibilidade total na UI. Mais complexo de manter.

**Estratégia 3 — cosmos (Astronomer):** biblioteca que automatiza a estratégia 2. Recomendada para projetos grandes.

---

## 🐍 Código

### Estratégia 1 — BashOperator por camada (simples)

```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

DBT_DIR = "/opt/airflow/dbt"
DBT_CMD = f"cd {DBT_DIR} && dbt"

with DAG(
    dag_id="dbt_pipeline_simple",
    schedule="0 3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
) as dag:

    source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{DBT_CMD} source freshness --profiles-dir .",
    )

    build_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=f"{DBT_CMD} build --select staging --profiles-dir . --vars '{{\"run_date\": \"{{{{ ds }}}}\"}}'",
    )

    build_intermediate = BashOperator(
        task_id="dbt_build_intermediate",
        bash_command=f"{DBT_CMD} build --select intermediate --profiles-dir .",
    )

    build_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=f"{DBT_CMD} build --select marts --profiles-dir .",
    )

    source_freshness >> build_staging >> build_intermediate >> build_marts
```

### Estratégia 2 — Uma task por modelo (via manifest.json)

```python
import json
from pathlib import Path
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime


def load_dbt_manifest(manifest_path: str) -> dict:
    """Lê o manifest.json gerado pelo dbt compile."""
    with open(manifest_path) as f:
        return json.load(f)


def create_dbt_tasks(dag: DAG, manifest: dict, select: str = None) -> dict:
    """
    Cria uma task Airflow por modelo dbt, respeitando dependências.
    Retorna dicionário {node_id: task} para configurar upstream/downstream.
    """
    tasks = {}
    nodes = manifest.get("nodes", {})

    for node_id, node in nodes.items():
        if node["resource_type"] != "model":
            continue

        # Filtra por seleção se especificado
        if select and not node["name"].startswith(select):
            continue

        task = BashOperator(
            task_id=node["name"],
            bash_command=f"cd /opt/airflow/dbt && dbt run --select {node['name']} --profiles-dir .",
            dag=dag,
        )
        tasks[node_id] = task

    # Configura dependências a partir do manifest
    for node_id, node in nodes.items():
        if node_id not in tasks:
            continue

        for dep_id in node.get("depends_on", {}).get("nodes", []):
            if dep_id in tasks:
                tasks[dep_id] >> tasks[node_id]

    return tasks


with DAG(
    dag_id="dbt_pipeline_granular",
    schedule="0 3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    manifest = load_dbt_manifest("/opt/airflow/dbt/target/manifest.json")
    tasks = create_dbt_tasks(dag, manifest)
```

### Estratégia 3 — cosmos (recomendada para projetos grandes)

```python
from airflow import DAG
from airflow.utils.dates import days_ago
from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping


# cosmos lê o manifest e cria tasks automaticamente
dbt_dag = DbtDag(
    dag_id="dbt_cosmos_pipeline",
    project_config=ProjectConfig("/opt/airflow/dbt"),
    profile_config=ProfileConfig(
        profile_name="analytics",
        target_name="prod",
        profile_mapping=SnowflakeUserPasswordProfileMapping(
            conn_id="snowflake_default",
            profile_args={"database": "analytics", "schema": "marts"},
        ),
    ),
    execution_config=ExecutionConfig(
        dbt_executable_path="/usr/local/bin/dbt",
    ),
    schedule_interval="0 3 * * *",
    start_date=days_ago(1),
    catchup=False,
)
```

---

## ✅ Checklist de Produção

- [ ] `dbt source freshness` como primeira task — falha antes de processar dados velhos
- [ ] `--vars` passando `run_date` para modelos incrementais (evita processar data errada)
- [ ] Retry configurado por task (modelos de staging: 3 retries; marts: 1 retry)
- [ ] Parsing do `run_results.json` para alertas granulares por modelo

---

## 🔗 Próximo Submódulo

→ [Prefect Basics](../../prefect/prefect-basics/)
