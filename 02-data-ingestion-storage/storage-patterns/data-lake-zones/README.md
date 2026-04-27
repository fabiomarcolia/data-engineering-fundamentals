# 🏅 Medallion Architecture — Bronze / Silver / Gold

Implementação prática da Medallion Architecture com Delta Lake: do dado bruto ao dado de negócio, com ACID transactions, schema evolution e time travel em cada camada.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Fontes"]
        A1["APIs / SaaS"]
        A2["Bancos Relacionais"]
        A3["Eventos Streaming"]
        A4["Arquivos / FTP"]
    end

    subgraph BRONZE["🔴 Bronze — Raw Zone"]
        B1["Dado bruto\nFormato original preservado\nSem transformação\nParticionado por data de ingestão"]
        B2["Schema: permissivo\nTodos os campos como string\nNunca deletado"]
    end

    subgraph SILVER["🟡 Silver — Cleaned Zone"]
        C1["Dado limpo e validado\nTipos corretos\nDuplicatas removidas\nColunas padronizadas"]
        C2["Schema: controlado\nValidações aplicadas\nAuditoria preservada"]
    end

    subgraph GOLD["🟢 Gold — Business Zone"]
        D1["Fatos e Dimensões\nAgregações de negócio\nKPIs calculados\nPronto para BI"]
        D2["Schema: estável\nDocumentado\nVersionado"]
    end

    subgraph SERVING["📊 Consumo"]
        E1["BI / Dashboards"]
        E2["Data Science / ML"]
        E3["APIs de Dados"]
    end

    SOURCES -->|"ingestão\n(idempotente)"| BRONZE
    BRONZE -->|"limpeza\n(spark / dbt)"| SILVER
    SILVER -->|"modelagem\n(dbt)"| GOLD
    GOLD --> SERVING

    style BRONZE fill:#8B0000,color:#fff
    style SILVER fill:#B8860B,color:#fff
    style GOLD fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Por que três camadas e não uma?

A resposta está em uma pergunta: o que acontece quando uma regra de negócio muda? Se você transforma os dados na ingestão e descarta o dado bruto, a resposta é: você reprocessa do zero — o que pode significar chamar a API novamente (se ainda estiver disponível), pagar pelo re-ingestion, e depender de uma fonte externa que pode ter mudado.

Com Medallion Architecture, o dado bruto está sempre disponível no Bronze. Quando a regra muda, você reprocessa do Bronze para o Silver e do Silver para o Gold — sem depender de nenhuma fonte externa. Isso transforma reprocessamento de incidente em operação rotineira.

Cada camada tem um contrato diferente com quem consome:

**Bronze:** "Este dado é exatamente como chegou. Não toque." O Bronze é o seguro contra mudanças de fonte e falhas de pipeline. Nunca é deletado, nunca é transformado.

**Silver:** "Este dado foi validado, limpo e tipado. Você pode confiar nos tipos e nas regras básicas de qualidade." Analistas e data scientists podem usar o Silver para exploração. Ainda é dado granular, evento a evento.

**Gold:** "Este dado está modelado para o negócio. Está agregado, documentado e pronto para dashboards e decisões." O Gold é o que alimenta relatórios executivos e métricas de produto.

### Delta Lake — por que não Parquet puro?

Parquet é um formato de arquivo excelente, mas não é um formato de tabela. Ele não tem transações, controle de concorrência, ou capacidade de atualizar registros. Se dois jobs escrevem no mesmo diretório Parquet simultaneamente, o resultado é corrompido.

O Delta Lake adiciona uma camada transacional sobre Parquet via um transaction log (`_delta_log/`). Cada operação cria uma entrada no log com o estado antes e depois. Isso habilita:

- **ACID transactions:** escritas atômicas, sem corrupção por concorrência
- **Time travel:** consulta o estado da tabela em qualquer ponto do passado
- **Schema enforcement:** rejeita escritas que violam o schema definido
- **Schema evolution:** adiciona colunas de forma controlada e retrocompatível
- **Upserts (MERGE):** atualiza registros existentes sem reescrever a tabela inteira

### Time Travel — auditoria e reprocessamento

O Delta Lake mantém o histórico completo de todas as versões de uma tabela. Você pode consultar o estado de qualquer tabela como estava em uma data específica ou versão específica:

```sql
SELECT * FROM silver.orders VERSION AS OF 42;
SELECT * FROM silver.orders TIMESTAMP AS OF '2024-01-15 14:00:00';
```

Em produção, isso resolve três casos de uso reais: auditoria de dados (qual era o dado quando o relatório foi gerado?), rollback de operações erradas (reverter um DELETE acidental), e reprocessamento reproduzível (garantir que o pipeline produza o mesmo resultado dado o mesmo input histórico).

---

## 📁 Estrutura de Arquivos

```
data-lake-zones/
├── README.md
├── docker-compose.yml           # MinIO (S3 local) + Spark + Delta Lake
├── notebooks/
│   ├── 01_bronze_ingestion.py   # Ingestão para Bronze com Delta
│   ├── 02_silver_cleaning.py    # Bronze → Silver com MERGE
│   └── 03_gold_modeling.py      # Silver → Gold com agregações
└── sql/
    └── time_travel_examples.sql # Exemplos de time travel e auditoria
```

---

## 🐳 docker-compose.yml — Stack Delta Lake Local

```yaml
version: '3.8'

services:
  # MinIO: S3-compatível para desenvolvimento local
  # Elimina a necessidade de conta AWS para desenvolver
  minio:
    image: minio/minio:latest
    ports:
      - "9000:9000"    # S3 API
      - "9001:9001"    # Console Web
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    command: server /data --console-address ":9001"
    volumes:
      - minio_data:/data

  # Cria o bucket automaticamente ao iniciar
  minio-setup:
    image: minio/mc:latest
    depends_on: [minio]
    entrypoint: >
      /bin/sh -c "
        mc alias set local http://minio:9000 minioadmin minioadmin;
        mc mb local/data-lake --ignore-existing;
        mc mb local/data-lake/bronze --ignore-existing;
        mc mb local/data-lake/silver --ignore-existing;
        mc mb local/data-lake/gold   --ignore-existing;
      "

  # Spark com suporte Delta Lake
  spark:
    image: bitnami/spark:3.5
    ports:
      - "4040:4040"    # Spark UI
    environment:
      SPARK_MODE: master
      # Configura acesso ao MinIO como se fosse S3
      AWS_ACCESS_KEY_ID: minioadmin
      AWS_SECRET_ACCESS_KEY: minioadmin
    volumes:
      - ./notebooks:/notebooks

volumes:
  minio_data:
```

---

## 🐍 Código — Implementação das Camadas

### `notebooks/01_bronze_ingestion.py` — Ingestão idempotente para Bronze

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip, DeltaTable
from datetime import datetime
import logging


logger = logging.getLogger(__name__)


def create_spark_with_delta() -> SparkSession:
    """SparkSession configurada com Delta Lake e acesso ao MinIO/S3."""
    builder = (
        SparkSession.builder
        .appName("Medallion-Bronze-Ingestion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # MinIO/S3 config
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def ingest_to_bronze(spark: SparkSession, source_data: list[dict], source_name: str) -> None:
    """
    Ingere dados brutos na camada Bronze como tabela Delta.

    Princípios do Bronze:
    - Dado preservado exatamente como veio (sem transformação de negócio)
    - Schema permissivo — todos os campos aceitam null
    - Metadados de ingestão adicionados (quando, por quem, de onde)
    - Idempotente via MERGE por _source_id (não cria duplicatas)
    """
    bronze_path = f"s3a://data-lake/bronze/{source_name}"
    now = datetime.utcnow().isoformat()

    # Cria DataFrame com dado bruto + metadados de ingestão
    df = (
        spark.createDataFrame(source_data)
        .withColumn("_ingested_at",    F.lit(now))
        .withColumn("_source_name",    F.lit(source_name))
        .withColumn("_schema_version", F.lit("1.0"))
        # Particionamento por data de ingestão (não de negócio)
        # Bronze usa data de chegada, Silver usa data do evento
        .withColumn("_ingestion_date", F.current_date())
    )

    # ── MERGE para idempotência ──
    # Se a tabela Bronze já existe, faz MERGE para não duplicar registros
    # Se não existe, cria com o primeiro write
    if DeltaTable.isDeltaTable(spark, bronze_path):
        delta_table = DeltaTable.forPath(spark, bronze_path)

        (
            delta_table.alias("existing")
            .merge(
                df.alias("incoming"),
                # Condição de match: mesmo registro da mesma fonte
                "existing.order_id = incoming.order_id AND existing._source_name = incoming._source_name"
            )
            # UPDATE: atualiza metadados se o registro mudou na fonte
            .whenMatchedUpdateAll()
            # INSERT: adiciona novos registros
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info(f"Bronze MERGE complete: {source_name}")

    else:
        # Primeira execução: cria a tabela Delta
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("_ingestion_date")
            .option("overwriteSchema", "true")
            .save(bronze_path)
        )
        logger.info(f"Bronze table created: {bronze_path}")

    # Retém histórico do Delta por 30 dias para time travel e debugging
    spark.sql(f"""
        ALTER TABLE delta.`{bronze_path}`
        SET TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 30 days')
    """)
```

### `notebooks/02_silver_cleaning.py` — Bronze → Silver com validação e MERGE

```python
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, TimestampType
from delta import DeltaTable
import logging


logger = logging.getLogger(__name__)

BRONZE_PATH = "s3a://data-lake/bronze/orders"
SILVER_PATH = "s3a://data-lake/silver/orders"

# ── Schema enforcement: tipos explícitos para a Silver ──
# A Silver tem schema controlado — diferente do Bronze permissivo
VALID_STATUSES = ["pending", "processing", "delivered", "cancelled", "refunded"]


def promote_bronze_to_silver(spark: SparkSession, run_date: str) -> dict:
    """
    Promove dados do Bronze para a Silver aplicando:
    1. Conversão de tipos
    2. Padronização de strings
    3. Validação de regras de negócio
    4. Remoção de duplicatas
    5. MERGE incremental (não reprocessa toda a tabela)

    Args:
        run_date: "2024-01-15" — processa apenas a partição deste dia

    Returns:
        Métricas de qualidade do batch
    """

    # ── Leitura incremental do Bronze ──
    # Só processa o bronze da data do run — incremental por design
    bronze_df = (
        spark.read.format("delta").load(BRONZE_PATH)
        .filter(F.col("_ingestion_date") == run_date)
    )

    logger.info(f"Bronze records read: {bronze_df.count():,}")

    # ── Transformações Silver ──
    silver_df, metrics = _apply_silver_rules(bronze_df)

    # ── MERGE incremental na Silver ──
    # MERGE é a operação correta para SCD Type 1 (sobrescreve com valor atual)
    # Para SCD Type 2 (histórico), use INSERT + update de valid_to
    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        silver_table = DeltaTable.forPath(spark, SILVER_PATH)

        (
            silver_table.alias("silver")
            .merge(
                silver_df.alias("incoming"),
                "silver.order_id = incoming.order_id"
            )
            # Se o registro mudou (status diferente), atualiza tudo
            .whenMatchedUpdate(
                condition="silver.status != incoming.status OR silver.total != incoming.total",
                set={col: f"incoming.{col}" for col in silver_df.columns}
            )
            # Novos pedidos: insere
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        silver_df.write.format("delta").mode("overwrite").partitionBy("year", "month").save(SILVER_PATH)

    logger.info(f"Silver promotion complete", extra=metrics)
    return metrics


def _apply_silver_rules(df: DataFrame) -> tuple[DataFrame, dict]:
    """
    Aplica regras de limpeza e validação.
    Separa válidos de inválidos e retorna métricas de qualidade.
    """
    total = df.count()

    # Validação: filtra inválidos e captura motivo
    df_valid = (
        df
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("total").cast(DoubleType()) > 0)
        .filter(F.lower(F.col("status")).isin(VALID_STATUSES))
    )

    # Transformações de limpeza
    df_transformed = (
        df_valid
        .withColumn("total",      F.col("total").cast(DoubleType()).cast("decimal(12,2)"))
        .withColumn("status",     F.lower(F.trim(F.col("status"))))
        .withColumn("created_at", F.col("created_at").cast(TimestampType()))
        .withColumn("year",       F.year(F.col("created_at")))
        .withColumn("month",      F.month(F.col("created_at")))
        # Colunas de auditoria Silver
        .withColumn("_silver_processed_at", F.current_timestamp())
        .withColumn("_bronze_ingested_at",  F.col("_ingested_at"))
        # Remove colunas internas do Bronze que não pertencem à Silver
        .drop("_ingested_at", "_schema_version", "_ingestion_date")
        # Deduplicação por order_id — mantém mais recente
        .dropDuplicates(["order_id"])
    )

    valid_count = df_transformed.count()

    metrics = {
        "total_bronze": total,
        "valid_silver": valid_count,
        "invalid_dropped": total - valid_count,
        "error_rate": f"{(total - valid_count) / total:.1%}" if total > 0 else "0%",
    }

    return df_transformed, metrics
```

### `notebooks/03_gold_modeling.py` — Silver → Gold com KPIs de negócio

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from delta import DeltaTable
import logging


logger = logging.getLogger(__name__)

SILVER_PATH = "s3a://data-lake/silver/orders"
GOLD_PATH   = "s3a://data-lake/gold"


def build_gold_layer(spark: SparkSession) -> None:
    """
    Constrói a camada Gold com tabelas de negócio prontas para BI.

    Gold não é apenas agregação — é modelagem.
    As tabelas Gold devem ter nomes e métricas que o negócio reconhece
    sem precisar de um engenheiro de dados para interpretar.
    """
    silver_orders = spark.read.format("delta").load(SILVER_PATH)

    # ── Tabela 1: Revenue Daily ──
    _build_revenue_daily(spark, silver_orders)

    # ── Tabela 2: Customer Lifetime Value ──
    _build_customer_ltv(spark, silver_orders)

    # ── Tabela 3: Order Funnel ──
    _build_order_funnel(spark, silver_orders)


def _build_revenue_daily(spark, orders_df):
    """Receita diária com métricas de crescimento D-1."""

    window_daily = Window.orderBy("order_date")

    revenue_daily = (
        orders_df
        .filter(F.col("status").isin(["delivered", "processing"]))
        .groupBy(F.to_date("created_at").alias("order_date"))
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total").alias("gross_revenue_brl"),
            F.avg("total").alias("avg_order_value_brl"),
            F.countDistinct("customer_id").alias("unique_customers"),
        )
        # Crescimento vs dia anterior
        .withColumn(
            "revenue_growth_pct",
            F.round(
                (F.col("gross_revenue_brl") - F.lag("gross_revenue_brl", 1).over(window_daily))
                / F.lag("gross_revenue_brl", 1).over(window_daily) * 100,
                2
            )
        )
        .orderBy("order_date")
    )

    revenue_daily.write.format("delta").mode("overwrite").save(f"{GOLD_PATH}/revenue_daily")
    logger.info("Gold: revenue_daily built")


def _build_customer_ltv(spark, orders_df):
    """Customer Lifetime Value com segmentação RFM simplificada."""

    today = F.current_date()

    customer_ltv = (
        orders_df
        .filter(F.col("status") == "delivered")
        .groupBy("customer_id")
        .agg(
            # Recency: dias desde o último pedido
            F.datediff(today, F.max(F.to_date("created_at"))).alias("days_since_last_order"),
            # Frequency: número de pedidos
            F.count("order_id").alias("total_orders"),
            # Monetary: valor total gasto
            F.sum("total").alias("lifetime_value_brl"),
            F.avg("total").alias("avg_order_value_brl"),
            F.min(F.to_date("created_at")).alias("first_order_date"),
            F.max(F.to_date("created_at")).alias("last_order_date"),
        )
        # Segmento por LTV
        .withColumn(
            "ltv_segment",
            F.when(F.col("lifetime_value_brl") >= 5000, "VIP")
             .when(F.col("lifetime_value_brl") >= 1000, "High Value")
             .when(F.col("lifetime_value_brl") >= 200,  "Mid Value")
             .otherwise("Low Value")
        )
    )

    customer_ltv.write.format("delta").mode("overwrite").save(f"{GOLD_PATH}/customer_ltv")
    logger.info("Gold: customer_ltv built")


def _build_order_funnel(spark, orders_df):
    """Funil de pedidos: taxa de conversão por status."""

    total_orders = orders_df.count()

    funnel = (
        orders_df
        .groupBy("status")
        .agg(F.count("order_id").alias("order_count"))
        .withColumn("percentage", F.round(F.col("order_count") / total_orders * 100, 2))
        .orderBy(F.desc("order_count"))
    )

    funnel.write.format("delta").mode("overwrite").save(f"{GOLD_PATH}/order_funnel")
    logger.info("Gold: order_funnel built")
```

---

## 🕰️ Time Travel e Auditoria

### `sql/time_travel_examples.sql`

```sql
-- ─────────────────────────────────────────────
-- Time Travel: consulta dados históricos sem ETL
-- Perfeito para auditoria, debugging e reprodutibilidade
-- ─────────────────────────────────────────────

-- Ver histórico de versões de uma tabela Delta
DESCRIBE HISTORY delta.`s3a://data-lake/silver/orders`;

-- Consulta o estado da Silver como estava em uma versão específica
SELECT COUNT(*), SUM(total)
FROM delta.`s3a://data-lake/silver/orders` VERSION AS OF 5;

-- Consulta o estado em um timestamp específico
-- Útil para: "qual era a receita quando o relatório de ontem foi gerado?"
SELECT *
FROM delta.`s3a://data-lake/gold/revenue_daily`
TIMESTAMP AS OF '2024-01-15 08:00:00'
WHERE order_date = '2024-01-14';

-- ─────────────────────────────────────────────
-- Rollback: restaurar tabela para versão anterior
-- ─────────────────────────────────────────────

-- Simula um DELETE acidental
DELETE FROM delta.`s3a://data-lake/silver/orders`
WHERE status = 'pending';

-- Restaura a versão antes do DELETE
-- (versão_do_delete - 1 = última versão boa)
RESTORE TABLE delta.`s3a://data-lake/silver/orders`
TO VERSION AS OF 10;  -- versão antes do DELETE

-- ─────────────────────────────────────────────
-- Comparação entre versões: o que mudou?
-- ─────────────────────────────────────────────
SELECT
    current_data.order_id,
    current_data.status     AS status_current,
    historical_data.status  AS status_historical,
    current_data.total      AS total_current,
    historical_data.total   AS total_historical
FROM delta.`s3a://data-lake/silver/orders` AS current_data
JOIN (
    SELECT * FROM delta.`s3a://data-lake/silver/orders` VERSION AS OF 3
) AS historical_data ON current_data.order_id = historical_data.order_id
WHERE current_data.status != historical_data.status  -- Apenas registros que mudaram

-- ─────────────────────────────────────────────
-- Vacuum: remove versões antigas para liberar espaço
-- Padrão: mantém 7 dias de histórico
-- ─────────────────────────────────────────────
VACUUM delta.`s3a://data-lake/silver/orders` RETAIN 168 HOURS;
```

---

## ✅ Checklist de Produção

- [ ] Bronze nunca deletado — é a fonte da verdade para reprocessamento
- [ ] Schema enforcement habilitado na Silver (`delta.schema.autoMerge.enabled=false`)
- [ ] MERGE em vez de overwrite para cargas incrementais
- [ ] `VACUUM` agendado com retenção adequada ao SLA de time travel
- [ ] `OPTIMIZE` periódico para compactar small files
- [ ] Z-ORDER em colunas de filtro frequente na Silver (ex: `OPTIMIZE ... ZORDER BY (created_at, customer_id)`)
- [ ] Alertas configurados para falhas de MERGE (schema mismatch, constraint violation)
- [ ] Gold reconstruível do Silver sem dependência externa

---

## 🔗 Próximo Submódulo

→ [Delta Lake Setup](../delta-lake-setup/) — Deep dive em transações, schema evolution e otimizações avançadas
