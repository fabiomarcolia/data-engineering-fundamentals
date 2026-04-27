# 🏠 Cenário 3 — Lakehouse Moderno com Apache Iceberg

**Problema:** Time de dados quer transações ACID, time travel e schema evolution em um Data Lake sem depender de um Data Warehouse pago separado — tudo rodando localmente com Docker.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph STORAGE["🪣 MinIO (S3 local)"]
        M1["warehouse/silver/orders/\n(Iceberg table)"]
        M2["warehouse/gold/\n(Iceberg tables)"]
    end

    subgraph CATALOG["📋 Iceberg REST Catalog"]
        C["Metadados e snapshots\ndas tabelas Iceberg"]
    end

    subgraph ENGINES["⚙️ Query Engines"]
        E1["Spark\n(transformações batch)"]
        E2["DuckDB\n(exploração local)"]
        E3["Trino\n(queries ad-hoc)"]
    end

    subgraph DBT["🔧 dbt-spark"]
        D["Modelos SQL\ncompilados para Spark"]
    end

    STORAGE <--> CATALOG
    ENGINES <--> CATALOG
    DBT --> E1

    style M2 fill:#006400,color:#fff
```

---

## 🧠 Decisões de Arquitetura

**Por que Iceberg e não Delta Lake neste cenário?** O objetivo é demonstrar o lakehouse sem lock-in de engine. Iceberg permite que Spark, DuckDB e Trino leiam as mesmas tabelas de forma consistente. Ideal para times com múltiplas ferramentas.

**Por que MinIO?** Substituto local do S3, 100% compatível com a API S3. Você desenvolve e testa localmente sem custos de cloud e sem internet.

**Por que dbt-spark?** Escreve SQL que compila para PySpark — as transformações ficam em SQL legível, mas executam na engine Spark com toda a performance distribuída.

---

## 📁 Estrutura

```
scenario-03-lakehouse/
├── README.md
├── docker-compose.yml           # Spark + MinIO + Iceberg REST Catalog + Trino
├── spark/
│   ├── ingest_to_iceberg.py     # Bronze → Silver com Iceberg
│   └── gold_models.py           # Modelagem Gold
├── dbt/
│   ├── profiles.yml             # Conexão Spark
│   └── models/
│       └── marts/
│           └── fct_orders.sql
└── duckdb/
    └── explore.sql              # Queries DuckDB nas tabelas Iceberg
```

---

## ⚙️ Stack Local

```yaml
# docker-compose.yml
version: '3.8'
services:
  minio:
    image: minio/minio:latest
    ports: ["9000:9000", "9001:9001"]
    environment:
      MINIO_ROOT_USER: admin
      MINIO_ROOT_PASSWORD: password
    command: server /data --console-address ":9001"

  iceberg-rest:
    image: tabulario/iceberg-rest:latest
    ports: ["8181:8181"]
    environment:
      CATALOG_WAREHOUSE: s3://warehouse/
      CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
      CATALOG_S3_ENDPOINT: http://minio:9000
      AWS_ACCESS_KEY_ID: admin
      AWS_SECRET_ACCESS_KEY: password

  spark:
    image: apache/spark:3.5-python3
    depends_on: [iceberg-rest, minio]
    ports: ["4040:4040"]
    environment:
      AWS_ACCESS_KEY_ID: admin
      AWS_SECRET_ACCESS_KEY: password
```

---

## 🐍 Pipeline Iceberg

```python
# spark/ingest_to_iceberg.py
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Iceberg-Lakehouse")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.iceberg.type", "rest")
    .config("spark.sql.catalog.iceberg.uri", "http://localhost:8181")
    .config("spark.sql.catalog.iceberg.warehouse", "s3://warehouse/")
    .getOrCreate()
)

# Cria tabela Iceberg com hidden partitioning
spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg.silver.orders (
        order_id    STRING NOT NULL,
        customer_id STRING NOT NULL,
        total       DECIMAL(12,2) NOT NULL,
        status      STRING NOT NULL,
        created_at  TIMESTAMP NOT NULL
    )
    USING iceberg
    PARTITIONED BY (months(created_at))
    TBLPROPERTIES ('write.update.mode' = 'merge-on-read')
""")

# Upsert incremental
spark.sql("""
    MERGE INTO iceberg.silver.orders AS target
    USING (
        SELECT order_id, customer_id,
               CAST(total AS DECIMAL(12,2)) AS total,
               LOWER(TRIM(status)) AS status,
               CAST(created_at AS TIMESTAMP) AS created_at
        FROM iceberg.bronze.orders_raw
        WHERE DATE(created_at) = CURRENT_DATE
    ) AS source
    ON target.order_id = source.order_id
    WHEN MATCHED AND target.status != source.status THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
```

```sql
-- duckdb/explore.sql
-- DuckDB lê tabelas Iceberg diretamente — sem configuração de cluster

INSTALL iceberg; LOAD iceberg;

-- Consulta tabela Iceberg no MinIO local
SELECT status, COUNT(*) AS orders, SUM(total) AS revenue
FROM iceberg_scan('http://localhost:8181/v1/namespaces/silver/tables/orders')
GROUP BY status;

-- Time travel: como estava ontem?
SELECT COUNT(*) FROM iceberg_scan(
    'http://localhost:8181/v1/namespaces/silver/tables/orders',
    version => 1
);
```

---

## ✅ Checklist do Cenário

- [ ] Iceberg REST Catalog rodando e acessível pelo Spark e DuckDB
- [ ] MinIO com bucket `warehouse` criado antes de escrever tabelas
- [ ] `REWRITE DATA FILES` agendado semanalmente para compactar MoR files
- [ ] Time travel validado: consulta snapshot anterior retorna resultado correto

---

## 🔗 Próximo Cenário

→ [Cenário 4 — ELT Pipeline Completo](../scenario-04-elt-pipeline/)
