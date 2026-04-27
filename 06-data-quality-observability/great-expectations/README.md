# ✅ Great Expectations

Qualidade de dados como código com Great Expectations: Expectation Suites, Data Docs e integração com Airflow para validação automática nos pipelines.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph PIPELINE["⚙️ Pipeline de Dados"]
        P1["Ingestão Bronze"]
        P2["Transformação Silver"]
        P3["Carga Gold"]
    end

    subgraph GX["✅ Great Expectations"]
        E1["Expectation Suite\n(regras de qualidade)"]
        E2["Checkpoint\n(valida + salva resultado)"]
        E3["Data Docs\n(relatório HTML)"]
        E1 --> E2 --> E3
    end

    subgraph OUTCOMES["📊 Outcomes"]
        O1["✅ Passou: pipeline continua"]
        O2["❌ Falhou: pipeline para\n+ alerta enviado"]
    end

    P1 -->|valida| E2
    P2 -->|valida| E2
    E2 --> O1 & O2

    style O1 fill:#006400,color:#fff
    style O2 fill:#8B0000,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Por que Great Expectations além dos testes dbt?

dbt testa dados já transformados — no final do pipeline. GX testa dados **na entrada** do pipeline, antes de qualquer transformação. Isso detecta problemas na fonte antes que se propaguem.

Os casos de uso complementares: dbt testa invariantes de negócio nos modelos transformados; GX valida schema e qualidade dos dados brutos antes de ingerir. Juntos, cobrem toda a cadeia de qualidade.

### Expectations como código versionado

Uma Expectation Suite é um arquivo JSON versionado no Git. Isso significa que alterações nas regras de qualidade são revisadas em PR, têm histórico e são auditáveis — exatamente como mudanças de código.

---

## 🐍 Código

```python
# gx_pipeline.py
import great_expectations as gx
from great_expectations.checkpoint import SimpleCheckpoint
import pandas as pd


context = gx.get_context()

# ── Cria Expectation Suite para pedidos
suite_name = "orders_bronze_suite"

try:
    suite = context.get_expectation_suite(suite_name)
except:
    suite = context.create_expectation_suite(suite_name)

# ── Define Expectations
validator = context.get_validator(
    batch_request=context.sources.pandas_default.read_csv("bronze/orders.csv"),
    expectation_suite_name=suite_name,
)

# Schema
validator.expect_column_to_exist("order_id")
validator.expect_column_to_exist("customer_id")
validator.expect_column_to_exist("total")
validator.expect_column_to_exist("status")
validator.expect_column_to_exist("created_at")

# Unicidade e não-nulo
validator.expect_column_values_to_not_be_null("order_id")
validator.expect_column_values_to_be_unique("order_id")
validator.expect_column_values_to_not_be_null("customer_id")

# Domínio de valores
validator.expect_column_values_to_be_in_set(
    "status",
    ["pending", "processing", "delivered", "cancelled", "refunded"]
)

# Ranges numéricos
validator.expect_column_values_to_be_between("total", min_value=0, max_value=100000)
validator.expect_column_values_to_not_be_null("total")

# Volume: entre 100 e 1.000.000 linhas
validator.expect_table_row_count_to_be_between(min_value=100, max_value=1_000_000)

# Freshness: created_at não pode ser futura
validator.expect_column_max_to_be_between(
    "created_at",
    max_value=pd.Timestamp.now().isoformat(),
)

# Salva a suite
validator.save_expectation_suite()


# ── Cria Checkpoint (executa validação + gera docs)
checkpoint = SimpleCheckpoint(
    name="orders_bronze_checkpoint",
    data_context=context,
    validations=[{
        "batch_request": context.sources.pandas_default.read_csv("bronze/orders.csv"),
        "expectation_suite_name": suite_name,
    }],
    action_list=[
        {"name": "store_validation_result",
         "action": {"class_name": "StoreValidationResultAction"}},
        {"name": "update_data_docs",
         "action": {"class_name": "UpdateDataDocsAction"}},
        # Envia alerta Slack em caso de falha
        {"name": "slack_alert",
         "action": {
             "class_name": "SlackNotificationAction",
             "slack_webhook": "${SLACK_WEBHOOK}",
             "notify_on": "failure",
         }},
    ],
)

results = checkpoint.run()

# Resultado: True se passou, False se falhou
success = results["success"]
print(f"✅ Validação: {'PASSOU' if success else '❌ FALHOU'}")

if not success:
    # Em pipelines Airflow: raise para fazer a task falhar
    raise ValueError("Data quality check failed — pipeline abortado")
```

---

## 🔗 Integração com Airflow

```python
# Em um DAG Airflow — valida antes de transformar
from airflow.operators.python import PythonOperator

def run_gx_checkpoint(**context):
    import great_expectations as gx
    ctx = gx.get_context()
    results = ctx.run_checkpoint("orders_bronze_checkpoint")
    if not results["success"]:
        raise ValueError(f"GX validation failed: {results}")

validate_bronze = PythonOperator(
    task_id="validate_bronze_orders",
    python_callable=run_gx_checkpoint,
)

ingest_bronze >> validate_bronze >> transform_silver
```

---

## ✅ Checklist de Produção

- [ ] Expectations versionadas no Git (não só no contexto local)
- [ ] Checkpoint com `SlackNotificationAction` para alertas de falha
- [ ] Data Docs publicados em S3 com acesso para o time
- [ ] Volume expectations calibradas com dados históricos reais
- [ ] GX rodando como task Airflow ANTES de qualquer transformação

---

## 🔗 Próximo Submódulo

→ [Soda Core](../soda-core/)
