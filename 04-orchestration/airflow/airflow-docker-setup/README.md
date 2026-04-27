# 🌬️ Airflow Docker Setup

Apache Airflow com Docker Compose: CeleryExecutor, Redis, PostgreSQL e configurações de produção para orquestração de pipelines de dados.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph AIRFLOW["🌬️ Apache Airflow"]
        W["Webserver\n:8080\n(UI + REST API)"]
        S["Scheduler\n(DAG parsing + task scheduling)"]
        subgraph WORKERS["Celery Workers"]
            W1["Worker 1"]
            W2["Worker 2"]
            W3["Worker N"]
        end
        T["Triggerer\n(deferrable operators)"]
    end

    subgraph INFRA["Infraestrutura"]
        R["Redis\n(message broker)"]
        P["PostgreSQL\n(metadata DB)"]
    end

    subgraph STORAGE["Storage"]
        D["DAGs\n/opt/airflow/dags"]
        L["Logs\n/opt/airflow/logs"]
    end

    S -->|"enfileira tasks"| R
    R -->|"distribui"| WORKERS
    WORKERS --> P
    W --> P
    S --> D
    WORKERS --> L

    style W fill:#1a3a5c,color:#fff
    style S fill:#1a3a5c,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Executors — a escolha mais importante

O Executor define como as tasks são executadas:

**SequentialExecutor:** uma task por vez no mesmo processo. Apenas para desenvolvimento/debug. Não use em produção.

**LocalExecutor:** tasks em paralelo no mesmo host via subprocess. Bom para cargas leves — sem infraestrutura adicional, mas limitado pelos recursos do host.

**CeleryExecutor:** tasks distribuídas entre múltiplos workers via fila de mensagens (Redis ou RabbitMQ). O padrão para produção — escala horizontalmente adicionando workers.

**KubernetesExecutor:** cada task roda em um Pod Kubernetes isolado. Máximo isolamento e controle de recursos. Complexidade operacional maior.

### DAG, Task e Operator

**DAG** (Directed Acyclic Graph): define as dependências entre tasks. Não executa nada — é o blueprint do pipeline.

**Task:** instância de um Operator em um DAG. O que efetivamente executa.

**Operator:** template de task. `PythonOperator` executa uma função Python. `BashOperator` executa um comando bash. `SparkSubmitOperator` submete um job Spark. O Airflow tem centenas de operators para AWS, GCP, dbt, Spark, etc.

### Scheduler — como o Airflow dispara runs

O Scheduler roda em loop, verificando DAGs e suas schedules. Quando a hora de um DAG chega, ele cria um DagRun e coloca as tasks prontas na fila do Executor.

Importante: o Scheduler não executa tasks — apenas enfileira. A execução é responsabilidade dos Workers (Celery) ou do próprio processo (LocalExecutor).

---

## 📁 Estrutura

```
airflow-docker-setup/
├── README.md
├── docker-compose.yml
├── .env                       # Variáveis de ambiente (não versionar)
├── dags/
│   └── example_dag.py
├── plugins/                   # Custom operators e hooks
└── requirements.txt           # Packages extras para os workers
```

---

## 🐳 docker-compose.yml

```yaml
version: '3.8'

x-airflow-common: &airflow-common
  image: apache/airflow:2.9.0
  environment:
    &airflow-env
    AIRFLOW__CORE__EXECUTOR: CeleryExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    AIRFLOW__CELERY__RESULT_BACKEND: db+postgresql://airflow:airflow@postgres/airflow
    AIRFLOW__CELERY__BROKER_URL: redis://:@redis:6379/0
    AIRFLOW__CORE__FERNET_KEY: ${FERNET_KEY}       # python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'true'
    AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
    AIRFLOW__API__AUTH_BACKENDS: airflow.api.auth.backend.basic_auth
    AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL: 30   # Verifica novos DAGs a cada 30s
    AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG: 16
    _PIP_ADDITIONAL_REQUIREMENTS: ${_PIP_ADDITIONAL_REQUIREMENTS:-}
  volumes:
    - ./dags:/opt/airflow/dags
    - ./logs:/opt/airflow/logs
    - ./plugins:/opt/airflow/plugins
    - ./requirements.txt:/requirements.txt
  depends_on:
    &airflow-common-depends-on
    redis:
      condition: service_healthy
    postgres:
      condition: service_healthy

services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "airflow"]
      interval: 10s
      retries: 5
    volumes:
      - postgres_data:/var/lib/postgresql/data

  redis:
    image: redis:7.2
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 10s
      retries: 5

  airflow-webserver:
    <<: *airflow-common
    command: webserver
    ports:
      - "8080:8080"
    healthcheck:
      test: ["CMD", "curl", "--fail", "http://localhost:8080/health"]
      interval: 30s
      retries: 5

  airflow-scheduler:
    <<: *airflow-common
    command: scheduler
    healthcheck:
      test: ["CMD", "airflow", "jobs", "check", "--job-type", "SchedulerJob", "--hostname", "$${HOSTNAME}"]
      interval: 30s
      retries: 5

  airflow-worker:
    <<: *airflow-common
    command: celery worker
    # Scale: docker-compose up --scale airflow-worker=3
    healthcheck:
      test: ["CMD-SHELL", 'celery --app airflow.executors.celery_executor.app inspect ping -d "celery@$${HOSTNAME}"']
      interval: 30s
      retries: 5

  airflow-triggerer:
    <<: *airflow-common
    command: triggerer

  airflow-init:
    <<: *airflow-common
    entrypoint: /bin/bash
    command:
      - -c
      - |
        airflow db migrate
        airflow users create --username admin --firstname Admin --lastname User \
          --role Admin --email admin@example.com --password admin

volumes:
  postgres_data:
```

---

## 🐍 DAG de Exemplo

```python
# dags/example_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": True,
    "email": ["data-alerts@empresa.com"],
}

with DAG(
    dag_id="orders_daily_pipeline",
    default_args=default_args,
    schedule="0 3 * * *",      # Todo dia às 3h UTC
    start_date=days_ago(1),
    catchup=False,             # Não executa runs atrasadas retroativamente
    tags=["orders", "daily"],
    doc_md="""
    ## Pipeline Diário de Pedidos
    Ingere, transforma e carrega dados de pedidos para o Data Warehouse.
    """,
) as dag:

    def check_source_freshness(**context):
        """Verifica se a fonte tem dados recentes antes de processar."""
        from datetime import datetime, timezone
        # Em produção: query no banco para verificar max(updated_at)
        print(f"✅ Source freshness check passed at {datetime.now(timezone.utc)}")

    check_freshness = PythonOperator(
        task_id="check_source_freshness",
        python_callable=check_source_freshness,
    )

    run_dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command="cd /opt/airflow/dbt && dbt source freshness --profiles-dir .",
    )

    run_dbt_build = BashOperator(
        task_id="dbt_build_staging",
        bash_command="cd /opt/airflow/dbt && dbt build --select staging --profiles-dir .",
    )

    run_dbt_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command="cd /opt/airflow/dbt && dbt build --select marts --profiles-dir .",
    )

    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=lambda **ctx: print(f"✅ Pipeline completed for {ctx['ds']}"),
    )

    # Dependências
    check_freshness >> run_dbt_source_freshness >> run_dbt_build >> run_dbt_marts >> notify_success
```

---

## ✅ Checklist de Produção

- [ ] `FERNET_KEY` gerada e armazenada em secrets manager
- [ ] `LOAD_EXAMPLES=false` — não carrega DAGs de exemplo
- [ ] `catchup=False` em todos os DAGs (evita backfills inesperados)
- [ ] `retries` + `retry_delay` configurados por DAG
- [ ] Workers com `--scale` para paralelismo horizontal
- [ ] Logs persistidos em volume externo ou S3
- [ ] Health checks configurados para todos os serviços

---

## 🔗 Próximo Submódulo

→ [DAG Patterns](../dag-patterns/) — TaskGroups, dynamic DAGs, XComs e sensors
