# 🔀 DAG Patterns

Padrões avançados de DAGs no Airflow: TaskGroups, dynamic DAGs, XComs, Sensors e custom operators para pipelines de dados robustos.

---

## 📐 Padrões Principais

```mermaid
flowchart TD
    subgraph PATTERNS["⚙️ Padrões"]
        P1["TaskGroups\n(agrupa tasks visualmente)"]
        P2["Dynamic DAGs\n(geração programática)"]
        P3["XComs\n(passa dados entre tasks)"]
        P4["Sensors\n(aguarda condição externa)"]
        P5["Branching\n(execução condicional)"]
    end

    subgraph WHEN["🎯 Quando usar"]
        W1["Pipeline com muitas tasks\nde mesma categoria"]
        W2["Mesmo pipeline para\nmúltiplas tabelas/fontes"]
        W3["Task downstream\nprecisa de output da anterior"]
        W4["Task depende de\nevento externo"]
        W5["Lógica diferente por\ndia da semana / ambiente"]
    end

    P1 --> W1
    P2 --> W2
    P3 --> W3
    P4 --> W4
    P5 --> W5
```

---

## 🐍 Código — Padrões em Profundidade

### TaskGroups — organização visual

```python
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.sensors.s3_key_sensor import S3KeySensor
from airflow.utils.task_group import TaskGroup
from airflow.models.xcom_arg import XComArg
from datetime import datetime, timedelta


with DAG(
    dag_id="orders_pipeline_with_patterns",
    schedule="0 3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
) as dag:

    # ── TaskGroup: agrupa tasks relacionadas na UI
    with TaskGroup("ingestion", tooltip="Ingestão de dados brutos") as tg_ingestion:

        ingest_orders = BashOperator(
            task_id="ingest_orders",
            bash_command="python /opt/airflow/scripts/ingest_orders.py --date {{ ds }}",
        )

        ingest_customers = BashOperator(
            task_id="ingest_customers",
            bash_command="python /opt/airflow/scripts/ingest_customers.py --date {{ ds }}",
        )

        ingest_products = BashOperator(
            task_id="ingest_products",
            bash_command="python /opt/airflow/scripts/ingest_products.py",
        )

        # Todas as ingestões podem rodar em paralelo (sem dependência entre si)
        [ingest_orders, ingest_customers, ingest_products]

    with TaskGroup("transformation", tooltip="dbt build por camada") as tg_transform:
        dbt_staging = BashOperator(
            task_id="dbt_staging",
            bash_command="dbt build --select staging --profiles-dir /opt/airflow/dbt",
        )
        dbt_intermediate = BashOperator(
            task_id="dbt_intermediate",
            bash_command="dbt build --select intermediate --profiles-dir /opt/airflow/dbt",
        )
        dbt_marts = BashOperator(
            task_id="dbt_marts",
            bash_command="dbt build --select marts --profiles-dir /opt/airflow/dbt",
        )
        dbt_staging >> dbt_intermediate >> dbt_marts

    tg_ingestion >> tg_transform


# ─────────────────────────────────────────────
# Dynamic DAGs — geração programática
# Cria um DAG separado por tabela/fonte
# ─────────────────────────────────────────────
TABLES_TO_INGEST = [
    {"name": "orders",    "schedule": "0 3 * * *",  "priority": "high"},
    {"name": "customers", "schedule": "0 4 * * *",  "priority": "medium"},
    {"name": "products",  "schedule": "0 5 * * 1",  "priority": "low"},  # semanal
]

for table_config in TABLES_TO_INGEST:
    table_name = table_config["name"]

    with DAG(
        dag_id=f"ingest_{table_name}",
        schedule=table_config["schedule"],
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=[table_name, table_config["priority"]],
    ) as dynamic_dag:

        def make_ingest_task(tbl):
            def _ingest(**context):
                print(f"Ingerindo tabela: {tbl} para a data {context['ds']}")
                # Em produção: chama o pipeline real aqui
            return _ingest

        ingest = PythonOperator(
            task_id=f"ingest_{table_name}",
            python_callable=make_ingest_task(table_name),
        )

        validate = BashOperator(
            task_id=f"validate_{table_name}",
            bash_command=f"dbt test --select source:postgres_app.{table_name}",
        )

        ingest >> validate

    # Registra o DAG no módulo para o Scheduler encontrar
    globals()[f"dag_ingest_{table_name}"] = dynamic_dag


# ─────────────────────────────────────────────
# XComs — passa dados pequenos entre tasks
# Use para: status, contagens, paths de arquivo
# NÃO use para: DataFrames, arquivos grandes (use S3)
# ─────────────────────────────────────────────
with DAG("xcom_example", schedule=None, start_date=datetime(2024, 1, 1)) as dag_xcom:

    def extract_and_count(**context):
        """Extrai dados e retorna a contagem via XCom."""
        records = [{"id": 1}, {"id": 2}, {"id": 3}]  # Simulado

        # Push implícito: valor de return vira XCom automaticamente
        return {"record_count": len(records), "status": "success"}

    def transform_with_count(**context):
        """Usa o XCom da task anterior para validar antes de transformar."""
        # Pull do XCom da task upstream
        ti = context["task_instance"]
        extract_result = ti.xcom_pull(task_ids="extract", key="return_value")

        record_count = extract_result["record_count"]

        if record_count == 0:
            raise ValueError("Extract retornou 0 registros — abortando transformação")

        print(f"Transformando {record_count} registros...")
        return {"transformed": record_count}

    extract = PythonOperator(task_id="extract", python_callable=extract_and_count)
    transform = PythonOperator(task_id="transform", python_callable=transform_with_count)
    extract >> transform


# ─────────────────────────────────────────────
# Sensors — aguarda condição externa
# ─────────────────────────────────────────────
with DAG("sensor_example", schedule="0 6 * * *", start_date=datetime(2024, 1, 1)) as dag_sensor:

    # S3KeySensor: aguarda arquivo aparecer no S3 antes de processar
    wait_for_file = S3KeySensor(
        task_id="wait_for_orders_file",
        bucket_name="my-data-lake",
        bucket_key="bronze/orders/year={{ execution_date.year }}/month={{ execution_date.month:02d }}/day={{ execution_date.day:02d }}/*.json",
        aws_conn_id="aws_default",
        poke_interval=60,       # verifica a cada 60 segundos
        timeout=3600,           # desiste após 1 hora
        mode="reschedule",      # libera o worker entre verificações (mais eficiente)
    )

    # ExternalTaskSensor: aguarda task de outro DAG terminar
    wait_for_upstream = ExternalTaskSensor(
        task_id="wait_for_customers_dag",
        external_dag_id="ingest_customers",
        external_task_id="validate_customers",
        execution_delta=timedelta(hours=1),  # o outro DAG roda 1h antes
        timeout=3600,
        mode="reschedule",
    )

    process = BashOperator(
        task_id="process_orders",
        bash_command="dbt build --select staging.stg_orders",
    )

    [wait_for_file, wait_for_upstream] >> process


# ─────────────────────────────────────────────
# Branching — execução condicional
# ─────────────────────────────────────────────
with DAG("branching_example", schedule="0 3 * * *", start_date=datetime(2024, 1, 1)) as dag_branch:

    def choose_pipeline(**context):
        """Decide qual pipeline rodar baseado no dia da semana."""
        dow = context["execution_date"].weekday()

        if dow == 0:  # Segunda-feira: full refresh
            return "full_refresh_pipeline"
        else:         # Outros dias: incremental
            return "incremental_pipeline"

    branch = BranchPythonOperator(
        task_id="choose_pipeline",
        python_callable=choose_pipeline,
    )

    full_refresh = BashOperator(
        task_id="full_refresh_pipeline",
        bash_command="dbt run --select marts --full-refresh",
    )

    incremental = BashOperator(
        task_id="incremental_pipeline",
        bash_command="dbt run --select marts",
    )

    # EmptyOperator: ponto de convergência após o branch
    join = EmptyOperator(
        task_id="join",
        trigger_rule="none_failed_min_one_success",
    )

    branch >> [full_refresh, incremental] >> join
```

---

## ✅ Checklist de Produção

- [ ] TaskGroups para pipelines com mais de 10 tasks (melhora legibilidade na UI)
- [ ] `catchup=False` em todos os DAGs gerados dinamicamente
- [ ] Sensors com `mode="reschedule"` (não `poke`) para não bloquear workers
- [ ] XComs apenas para dados pequenos (strings, números, dicts simples)
- [ ] `trigger_rule="none_failed_min_one_success"` no join após branching
- [ ] Cada DAG com `tags` para filtrar na UI

---

## 🔗 Próximo Submódulo

→ [Airflow + dbt Integration](../airflow-dbt-integration/)
