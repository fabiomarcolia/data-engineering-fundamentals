# 🔷 Azure Synapse Analytics — Basics

Deep dive no Synapse Analytics: Synapse Pipelines para orquestração, Spark Pool para transformações distribuídas, Serverless SQL Pool para exploração e integração com Power BI.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph INGEST["📥 Ingestão"]
        A1["Azure Data Factory\n/ Synapse Pipelines"]
        A2["Event Hubs Capture\n(streaming → ADLS)"]
        A3["Copy Activity\n(DB, API, Files)"]
    end

    subgraph SYNAPSE["🔷 Azure Synapse Workspace"]
        direction TB

        subgraph ORCHESTRATION["Synapse Pipelines"]
            B1["Triggers\n(Schedule, Event, Tumbling)"]
            B2["Activities\n(Copy, Notebook, SP, Script)"]
            B3["Monitoring & Alerts"]
        end

        subgraph SPARK["Spark Pool"]
            C1["PySpark Notebooks\n(transformação)"]
            C2["Delta Lake\n(ACID no ADLS)"]
            C3["Auto-scale 3-10 nodes"]
        end

        subgraph SQL_SERVERLESS["Serverless SQL Pool"]
            D1["OPENROWSET\n(Parquet, CSV, JSON)"]
            D2["External Tables\n(sem mover dados)"]
            D3["Pay per TB scanned"]
        end

        subgraph SQL_DEDICATED["Dedicated SQL Pool"]
            E1["MPP Engine\n(60 distribuições)"]
            E2["Columnstore Index\n(compressão 5x)"]
            E3["BI Workloads\n(latência baixa)"]
        end

        ORCHESTRATION --> SPARK & SQL_SERVERLESS & SQL_DEDICATED
    end

    subgraph ADLS["🗄️ ADLS Gen2"]
        F1["bronze/ silver/ gold/"]
    end

    subgraph CONSUMERS["📊 Consumers"]
        G1["Power BI\n(Direct Lake)"]
        G2["Azure ML\n(feature store)"]
        G3["Applications"]
    end

    INGEST --> ADLS
    ADLS <--> SYNAPSE
    SQL_DEDICATED & SQL_SERVERLESS --> CONSUMERS
```

---

## 🧠 Conceitos Fundamentais

### Synapse Pipelines vs Azure Data Factory

Synapse Pipelines é essencialmente o ADF embutido no workspace Synapse — mesma interface, mesmas activities, mesmo JSON de definição. A diferença é que dentro do Synapse você tem acesso nativo aos outros recursos do workspace (Spark Pool, SQL Pools, Notebooks) sem configurar linked services adicionais.

Se o projeto usa apenas Synapse, use Synapse Pipelines. Se você tem múltiplos workspaces e serviços fora do Synapse, ADF oferece mais flexibilidade de integração.

### O Serverless SQL Pool — o recurso mais subestimado do Synapse

O Serverless SQL Pool permite que analistas SQL façam queries em arquivos Parquet, CSV e JSON no ADLS **sem provisionar nada**. É o equivalente Azure do Athena (AWS) e do BigQuery para external tables.

O caso de uso ideal: transformações da camada Silver que não precisam de latência baixa. Em vez de materializar no Dedicated Pool (custo fixo alto), você cria uma External Table no Serverless Pool (custo por scan) e analistas consultam diretamente o ADLS.

Limitação importante: o Serverless Pool é read-only para External Tables. Para escrever resultados, use `CREATE EXTERNAL TABLE AS SELECT` ou escreva de volta para o ADLS via CETAS.

### Distributed Workloads no Dedicated Pool

O Dedicated SQL Pool usa uma arquitetura MPP similar ao Redshift: um nó Control distribui a query para 60 nós Compute. A performance depende de como os dados estão distribuídos entre esses 60 nós.

Ao contrário do Redshift (DISTKEY por coluna), o Synapse usa três estratégias:

**ROUND_ROBIN:** distribuição uniforme sem considerar valores. Sem overhead de skew, mas JOIN entre tabelas gera shuffle de dados. Bom para staging tables.

**HASH(coluna):** linhas com o mesmo valor de hash vão para o mesmo nó. JOINs na mesma coluna evitam shuffle. Use para tabelas de fatos grandes.

**REPLICATE:** cópia completa em cada um dos 60 nós. JOINs nunca geram shuffle. Limitado a tabelas pequenas (< 2 GB após compressão).

---

## 📁 Estrutura de Arquivos

```
synapse-basics/
├── README.md
├── notebooks/
│   ├── bronze_to_silver.py       # PySpark notebook: transformação Bronze → Silver
│   └── silver_to_gold.py         # PySpark notebook: modelagem Gold
├── pipelines/
│   └── daily_etl_pipeline.json   # Definição do pipeline Synapse
├── sql/
│   ├── serverless_views.sql      # Views sobre External Tables
│   └── dedicated_pool_ddl.sql    # DDL do Dedicated Pool
└── terraform/
    └── pipeline.tf               # Pipeline Synapse via Terraform
```

---

## 🐍 PySpark Notebooks no Synapse

### `notebooks/bronze_to_silver.py`

```python
# ─────────────────────────────────────────────
# Notebook PySpark no Synapse Spark Pool
# Lê Bronze do ADLS, transforma e escreve Silver em Delta Lake
# ─────────────────────────────────────────────
#
# No Synapse, a SparkSession já está configurada e disponível como 'spark'
# O ADLS é acessado via managed identity — sem configurar credenciais
# ─────────────────────────────────────────────

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, TimestampType
from delta.tables import DeltaTable
from datetime import datetime, date
import logging


# ── Parâmetros do pipeline (passados pelo Synapse Pipeline via notebook parameters)
STORAGE_ACCOUNT = spark.conf.get("spark.storage_account", "myprojectlake")
RUN_DATE        = spark.conf.get("spark.run_date", str(date.today()))
SOURCE          = "orders"

BRONZE_PATH = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/{SOURCE}"
SILVER_PATH = f"abfss://silver@{STORAGE_ACCOUNT}.dfs.core.windows.net/{SOURCE}"


# ── Leitura incremental do Bronze (apenas a partição do run_date)
year, month, day = RUN_DATE.split("-")

bronze_df = (
    spark.read.format("parquet")
    .load(f"{BRONZE_PATH}/year={year}/month={month}/day={day}/")
)

print(f"📥 Registros lidos do Bronze: {bronze_df.count():,}")


# ── Transformações Silver
silver_df = (
    bronze_df
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("total").cast(DecimalType(12, 2)) > 0)
    .withColumn("total",      F.col("total").cast(DecimalType(12, 2)))
    .withColumn("status",     F.lower(F.trim(F.col("status"))))
    .withColumn("created_at", F.col("created_at").cast(TimestampType()))
    .withColumn("year",       F.year("created_at"))
    .withColumn("month",      F.month("created_at"))
    .withColumn("_processed_at", F.current_timestamp())
    .dropDuplicates(["order_id"])
)

valid_count = silver_df.count()
print(f"✅ Registros válidos para Silver: {valid_count:,}")


# ── Escrita na Silver como Delta Lake
# O Synapse Spark Pool tem suporte nativo ao Delta Lake
if DeltaTable.isDeltaTable(spark, SILVER_PATH):
    # Incremental: MERGE para não sobrescrever partições históricas
    delta_silver = DeltaTable.forPath(spark, SILVER_PATH)

    (
        delta_silver.alias("silver")
        .merge(
            silver_df.alias("incoming"),
            # Limita o scan à partição atual — essencial para performance
            "silver.order_id = incoming.order_id AND silver.year = incoming.year AND silver.month = incoming.month"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"✅ MERGE concluído na Silver")

else:
    # Primeira execução
    (
        silver_df.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("year", "month")
        .save(SILVER_PATH)
    )
    print(f"✅ Tabela Silver criada: {SILVER_PATH}")


# ── Registra métricas para o Synapse Pipeline monitorar
mssparkutils.notebook.exit(str({
    "run_date": RUN_DATE,
    "bronze_records": bronze_df.count(),
    "silver_records": valid_count,
    "status": "success",
}))
```

### `notebooks/silver_to_gold.py`

```python
# ─────────────────────────────────────────────
# Gold Layer: modelagem dimensional com PySpark
# Lê Silver e constrói tabelas de negócio no Gold
# ─────────────────────────────────────────────

from pyspark.sql import functions as F
from pyspark.sql import Window


STORAGE_ACCOUNT = spark.conf.get("spark.storage_account", "myprojectlake")
SILVER_PATH = f"abfss://silver@{STORAGE_ACCOUNT}.dfs.core.windows.net/orders"
GOLD_PATH   = f"abfss://gold@{STORAGE_ACCOUNT}.dfs.core.windows.net"


silver_orders = spark.read.format("delta").load(SILVER_PATH)


# ── Revenue Daily
revenue_daily = (
    silver_orders
    .filter(F.col("status").isin(["delivered", "processing"]))
    .withColumn("order_date", F.to_date("created_at"))
    .groupBy("order_date")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.sum("total").alias("gross_revenue_brl"),
        F.avg("total").alias("avg_order_value_brl"),
        F.countDistinct("customer_id").alias("unique_customers"),
    )
    .withColumn(
        "revenue_growth_pct",
        F.round(
            (F.col("gross_revenue_brl") - F.lag("gross_revenue_brl", 1).over(Window.orderBy("order_date")))
            / F.lag("gross_revenue_brl", 1).over(Window.orderBy("order_date")) * 100,
            2
        )
    )
)

(
    revenue_daily.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/revenue_daily")
)
print("✅ Gold: revenue_daily construído")


# ── Customer LTV
customer_ltv = (
    silver_orders
    .filter(F.col("status") == "delivered")
    .groupBy("customer_id")
    .agg(
        F.sum("total").alias("lifetime_value_brl"),
        F.count("order_id").alias("total_orders"),
        F.avg("total").alias("avg_order_value_brl"),
        F.max(F.to_date("created_at")).alias("last_order_date"),
    )
    .withColumn(
        "ltv_segment",
        F.when(F.col("lifetime_value_brl") >= 5000, "VIP")
         .when(F.col("lifetime_value_brl") >= 1000, "High Value")
         .when(F.col("lifetime_value_brl") >= 200,  "Mid Value")
         .otherwise("Low Value")
    )
)

(
    customer_ltv.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/customer_ltv")
)
print("✅ Gold: customer_ltv construído")

mssparkutils.notebook.exit("success")
```

---

## ⚙️ Synapse Pipeline — Orquestração

### `pipelines/daily_etl_pipeline.json`

```json
{
  "name": "daily_orders_etl",
  "properties": {
    "description": "Pipeline diário: Bronze → Silver → Gold para pedidos",
    "activities": [
      {
        "name": "BronzeToSilver",
        "type": "SynapseNotebook",
        "typeProperties": {
          "notebook": { "referenceName": "bronze_to_silver", "type": "NotebookReference" },
          "parameters": {
            "run_date": { "value": "@formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd')", "type": "string" },
            "storage_account": { "value": "myprojectlake", "type": "string" }
          },
          "sparkPool": { "referenceName": "sparkpool01", "type": "BigDataPoolReference" }
        }
      },
      {
        "name": "SilverToGold",
        "type": "SynapseNotebook",
        "dependsOn": [
          { "activity": "BronzeToSilver", "dependencyConditions": ["Succeeded"] }
        ],
        "typeProperties": {
          "notebook": { "referenceName": "silver_to_gold", "type": "NotebookReference" },
          "parameters": {
            "storage_account": { "value": "myprojectlake", "type": "string" }
          },
          "sparkPool": { "referenceName": "sparkpool01", "type": "BigDataPoolReference" }
        }
      },
      {
        "name": "UpdateDedicatedPool",
        "type": "SqlPoolStoredProcedure",
        "dependsOn": [
          { "activity": "SilverToGold", "dependencyConditions": ["Succeeded"] }
        ],
        "typeProperties": {
          "storedProcedureName": "sp_refresh_gold_tables",
          "sqlPool": { "referenceName": "sqlpool01", "type": "SqlPoolReference" }
        }
      }
    ],
    "triggers": [
      {
        "name": "DailyTrigger",
        "type": "ScheduleTrigger",
        "typeProperties": {
          "recurrence": {
            "frequency": "Day",
            "interval": 1,
            "startTime": "2024-01-01T03:00:00Z",
            "timeZone": "UTC"
          }
        }
      }
    ]
  }
}
```

---

## 🗃️ SQL — Serverless Pool Views

### `sql/serverless_views.sql`

```sql
-- ─────────────────────────────────────────────
-- Views no Serverless Pool sobre o ADLS Gold
-- Analistas consultam como tabelas normais
-- ─────────────────────────────────────────────

CREATE DATABASE gold_views;
GO

USE gold_views;
GO

CREATE VIEW revenue_daily AS
SELECT *
FROM OPENROWSET(
    BULK 'https://myprojectlake.dfs.core.windows.net/gold/revenue_daily/**',
    FORMAT = 'DELTA'   -- Suporte nativo a Delta Lake no Serverless Pool
) AS [result];
GO

-- Analistas e Power BI podem usar:
SELECT
    order_date,
    gross_revenue_brl,
    total_orders,
    revenue_growth_pct
FROM revenue_daily
WHERE order_date >= DATEADD(day, -30, GETDATE())
ORDER BY order_date DESC;
```

---

## ✅ Checklist de Produção

- [ ] Managed Identity configurada — Synapse acessa ADLS sem secrets
- [ ] Spark Pool com auto-pause (15 min) em dev e staging
- [ ] Dedicated SQL Pool pausado fora do horário de trabalho (Azure Automation)
- [ ] Parâmetros de notebooks externalizados (não hardcoded) — passados pelo Pipeline
- [ ] `mssparkutils.notebook.exit()` retornando métricas para monitoramento do Pipeline
- [ ] Alertas configurados no Pipeline para falha de activity
- [ ] Serverless Pool com credencial de managed identity (não SAS token hardcoded)
- [ ] Power BI conectado via Direct Lake para queries sem importação de dados
- [ ] Política de retry configurada em cada activity do Pipeline

---

## 🔗 Próximo Módulo

→ [02 — Data Ingestion & Storage](../../02-data-ingestion-storage/) — Padrões de ingestão batch e streaming
