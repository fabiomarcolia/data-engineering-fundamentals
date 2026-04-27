# 🔺 Delta Lake Setup

Deep dive no Delta Lake: transaction log, ACID transactions, schema evolution, MERGE avançado, otimizações de performance e comparação com Apache Iceberg.

---

## 📐 Arquitetura Interna

```mermaid
flowchart TD
    subgraph TABLE["📁 Delta Table — s3://lake/silver/orders/"]
        direction TB
        subgraph LOG["_delta_log/ (Transaction Log)"]
            L0["00000.json\n(CREATE TABLE)"]
            L1["00001.json\n(INSERT 10k rows)"]
            L2["00002.json\n(UPDATE status)"]
            L3["00003.checkpoint.parquet\n(snapshot compactado)"]
            L4["00004.json\n(MERGE)"]
            L0 --> L1 --> L2 --> L3 --> L4
        end

        subgraph DATA["Arquivos Parquet"]
            P1["part-00001.parquet\n(versão 1)"]
            P2["part-00002.parquet\n(versão 2)"]
            P3["part-00003.parquet\n(versão 3 — após MERGE)"]
        end
    end

    subgraph OPERATIONS["⚙️ Operações ACID"]
        O1["INSERT → append\n(novos arquivos parquet)"]
        O2["UPDATE → copy-on-write\n(reescreve arquivo afetado)"]
        O3["DELETE → marca remoção\n(arquivo original preservado)"]
        O4["MERGE → upsert\n(copy-on-write nas partições afetadas)"]
    end

    subgraph FEATURES["✨ Features"]
        F1["Time Travel\n(versões históricas)"]
        F2["Schema Evolution\n(addColumn sem reescrita)"]
        F3["Schema Enforcement\n(rejeita tipos errados)"]
        F4["OPTIMIZE + Z-ORDER\n(compactação + indexação)"]
    end

    OPERATIONS --> TABLE
    TABLE --> FEATURES

    style L0 fill:#1a1a2e,color:#fff
    style L3 fill:#16213e,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### O Transaction Log — como o Delta Lake funciona

O segredo do Delta Lake é o `_delta_log/`: um diretório de arquivos JSON que registra cada operação na tabela. Diferente de um banco de dados tradicional com WAL centralizado, o transaction log do Delta é armazenado junto com os dados no S3 — o que permite que múltiplos engines (Spark, Flink, Trino, DuckDB) acessem a mesma tabela de forma consistente.

Cada arquivo JSON no log (`00000.json`, `00001.json`, ...) contém:
- Arquivos Parquet **adicionados** pela operação
- Arquivos Parquet **removidos** pela operação (marcados como tombstones)
- Metadados de schema, particionamento e configuração

A cada 10 operações, o Delta compacta o log em um arquivo `checkpoint.parquet` para acelerar a leitura — sem o checkpoint, ler o estado atual exigiria ler todos os arquivos JSON desde o início.

### Copy-on-Write vs Merge-on-Read

O Delta Lake usa **Copy-on-Write** por padrão: quando você atualiza um registro, o arquivo Parquet inteiro que contém aquele registro é reescrito. O arquivo original é marcado como removido no log, mas permanece em disco até o próximo VACUUM.

Isso significa que UPDATEs e DELETEs em Delta são mais caros que INSERTs — cada operação de modificação reescreve pelo menos um arquivo Parquet. A mitigação é usar particionamento adequado: se você sempre atualiza registros da mesma partição (ex: `status` de pedidos dos últimos 7 dias), apenas essa partição é reescrita.

O Apache Iceberg, por sua vez, suporta **Merge-on-Read**: escrita de "delete files" separados que são mesclados em tempo de leitura. Leituras ficam mais lentas, mas escritas são muito mais baratas para cargas de alta frequência de atualização.

### MERGE — a operação mais poderosa e mais cara

`MERGE INTO` é o equivalente Spark do `UPSERT`: atualiza registros existentes e insere novos em uma única operação atômica. É perfeito para:
- Sincronização incremental (CDC → Silver)
- SCD Type 1 (sobrescreve com valor atual)
- Idempotência: roda o mesmo MERGE múltiplas vezes, resultado é o mesmo

O custo: MERGE escaneia ambas as tabelas para encontrar os registros que fazem match. Para tabelas grandes, particionar a condição de match (`AND silver.year = incoming.year`) é essencial para limitar o scan.

### Z-ORDER — indexação multidimensional

`OPTIMIZE ... ZORDER BY (col1, col2)` reorganiza fisicamente os arquivos Parquet para que registros com valores próximos nas colunas especificadas fiquem no mesmo arquivo. O Delta mantém estatísticas de min/max por arquivo — com Z-ORDER, uma query que filtra por `customer_id` pode pular 90% dos arquivos sem lê-los.

Z-ORDER não é gratuito: reescreve todos os arquivos e é caro computacionalmente. Agende em períodos de baixo uso e aplique apenas nas colunas mais usadas em filtros.

---

## 📁 Estrutura de Arquivos

```
delta-lake-setup/
├── README.md
├── docker-compose.yml
├── scripts/
│   ├── 01_create_tables.py         # DDL e configurações de tabela
│   ├── 02_merge_patterns.py        # Padrões avançados de MERGE
│   ├── 03_schema_evolution.py      # Schema evolution e enforcement
│   └── 04_optimize_zorder.py       # OPTIMIZE, Z-ORDER e VACUUM
```

---

## 🐍 Código — Delta Lake em Profundidade

### `scripts/01_create_tables.py` — DDL com propriedades avançadas

```python
from pyspark.sql import SparkSession
from delta import DeltaTable
from pyspark.sql.types import *


def create_silver_orders_table(spark: SparkSession, path: str) -> None:
    """
    Cria a tabela Silver com schema explícito, particionamento
    e propriedades de retenção de histórico.

    Em Delta, o schema da tabela é definido uma vez e enforced
    em todas as escritas subsequentes — schema-on-write, não schema-on-read.
    """

    SCHEMA = StructType([
        StructField("order_id",    StringType(),         nullable=False),
        StructField("customer_id", StringType(),         nullable=False),
        StructField("total",       DecimalType(12, 2),   nullable=False),
        StructField("status",      StringType(),         nullable=False),
        StructField("created_at",  TimestampType(),      nullable=False),
        StructField("updated_at",  TimestampType(),      nullable=True),
        # Colunas de partição
        StructField("year",        IntegerType(),        nullable=False),
        StructField("month",       IntegerType(),        nullable=False),
        # Auditoria
        StructField("_silver_processed_at", TimestampType(), nullable=True),
        StructField("_bronze_ingested_at",  TimestampType(), nullable=True),
    ])

    (
        DeltaTable.createIfNotExists(spark)
        .tableName("silver.orders")
        .addColumns(SCHEMA)
        .partitionedBy("year", "month")
        .property("delta.enableChangeDataFeed", "true")  # Habilita CDF — change data feed
        .property("delta.logRetentionDuration", "interval 30 days")
        .property("delta.deletedFileRetentionDuration", "interval 7 days")
        # Constraints de integridade — validados em cada escrita
        .property("delta.constraints.total_positive", "total > 0")
        .location(path)
        .execute()
    )

    print(f"✅ Tabela Silver criada: {path}")


def inspect_table_history(spark: SparkSession, path: str, num_versions: int = 10) -> None:
    """Exibe o histórico de operações de uma tabela Delta."""
    delta_table = DeltaTable.forPath(spark, path)

    history = delta_table.history(num_versions)
    history.select(
        "version", "timestamp", "operation",
        "operationMetrics.numOutputRows",
        "operationMetrics.numUpdatedRows",
        "operationMetrics.numInsertedRows",
        "operationMetrics.numDeletedRows",
    ).show(truncate=False)
```

### `scripts/02_merge_patterns.py` — Padrões avançados de MERGE

```python
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from delta import DeltaTable


def merge_scd_type1(spark: SparkSession, source_df: DataFrame, target_path: str) -> dict:
    """
    SCD Type 1: sobrescreve o valor atual sem guardar histórico.
    Usa o Delta Log como histórico de versões — você ainda pode
    consultar o valor anterior via time travel.

    Padrão mais comum para dados que mudam frequentemente
    e onde o histórico não precisa estar no modelo dimensional.
    """
    target = DeltaTable.forPath(spark, target_path)

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            # Condição de match inclui partição para limitar o scan
            "target.order_id = source.order_id AND target.year = source.year"
        )
        .whenMatchedUpdate(
            # Só atualiza se algo mudou — evita reescrever arquivos desnecessariamente
            condition="target.status != source.status OR target.total != source.total",
            set={
                "status":     "source.status",
                "total":      "source.total",
                "updated_at": "source.updated_at",
                "_silver_processed_at": F.current_timestamp(),
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Captura métricas da operação
    history = target.history(1).collect()[0]
    metrics = history["operationMetrics"]
    return {
        "inserted": metrics.get("numTargetRowsInserted", 0),
        "updated":  metrics.get("numTargetRowsUpdated", 0),
        "deleted":  metrics.get("numTargetRowsDeleted", 0),
    }


def merge_scd_type2(spark: SparkSession, source_df: DataFrame, target_path: str) -> None:
    """
    SCD Type 2: mantém histórico completo de mudanças.

    Quando um atributo muda, o registro atual recebe valid_to=now e is_current=False.
    Um novo registro é inserido com valid_from=now e is_current=True.

    Essencial para dimensões que precisam de histórico: customer segment,
    product category, employee department.
    """
    target = DeltaTable.forPath(spark, target_path)
    now = F.current_timestamp()

    # Identifica registros que mudaram (apenas colunas de negócio, não de auditoria)
    changed_records = (
        source_df.alias("source")
        .join(
            target.toDF().filter(F.col("is_current") == True).alias("target"),
            on="customer_id",
            how="inner"
        )
        .filter(
            (F.col("source.segment") != F.col("target.segment")) |
            (F.col("source.name")    != F.col("target.name"))
        )
        .select("source.*")
    )

    # Passo 1: fecha registros atuais que mudaram (valid_to + is_current=False)
    (
        target.alias("target")
        .merge(
            changed_records.alias("changed"),
            "target.customer_id = changed.customer_id AND target.is_current = true"
        )
        .whenMatchedUpdate(set={
            "valid_to":   now,
            "is_current": F.lit(False),
        })
        .execute()
    )

    # Passo 2: insere novas versões dos registros que mudaram
    new_versions = changed_records.withColumn("valid_from", now).withColumn("valid_to", F.lit(None)).withColumn("is_current", F.lit(True))

    (
        target.alias("target")
        .merge(
            new_versions.alias("new"),
            # Garante que não existe registro atual para este customer (evita duplicata)
            "target.customer_id = new.customer_id AND target.is_current = true"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Passo 3: insere registros completamente novos (sem histórico anterior)
    new_customers = (
        source_df.alias("source")
        .join(
            target.toDF().alias("target"),
            on="customer_id",
            how="left_anti"  # Clientes que não existem na tabela
        )
        .withColumn("valid_from", now)
        .withColumn("valid_to",   F.lit(None))
        .withColumn("is_current", F.lit(True))
    )

    new_customers.write.format("delta").mode("append").save(target_path)
```

### `scripts/03_schema_evolution.py` — Schema evolution controlada

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta import DeltaTable


def add_column_safe(spark: SparkSession, table_path: str, column_name: str, column_type: str, default_value=None) -> None:
    """
    Adiciona uma coluna a uma tabela Delta sem reescrever os dados.

    Delta suporta adição de colunas via ALTER TABLE — o arquivo Parquet
    existente não é modificado. Registros antigos retornam null para a nova
    coluna, a menos que você defina um default explícito via UPDATE.

    Nunca use mergeSchema=True em produção sem review do schema.
    Prefira ALTER TABLE explícito para ter controle e rastreabilidade.
    """
    # Adiciona a coluna com null para registros existentes
    spark.sql(f"""
        ALTER TABLE delta.`{table_path}`
        ADD COLUMN {column_name} {column_type}
    """)

    # Popula valor default para registros existentes (opcional)
    if default_value is not None:
        spark.sql(f"""
            UPDATE delta.`{table_path}`
            SET {column_name} = {default_value}
            WHERE {column_name} IS NULL
        """)

    print(f"✅ Column '{column_name}' added to {table_path}")


def rename_column_safe(spark: SparkSession, table_path: str, old_name: str, new_name: str) -> None:
    """
    Renomeia uma coluna com retrocompatibilidade.

    Delta suporta RENAME COLUMN no Spark 3.4+.
    Para versões anteriores: ADD nova coluna, UPDATE nova = velha, DROP velha.
    """
    spark.sql(f"""
        ALTER TABLE delta.`{table_path}`
        RENAME COLUMN {old_name} TO {new_name}
    """)

    print(f"✅ Column renamed: {old_name} → {new_name}")


def enforce_schema_strict(spark: SparkSession) -> None:
    """
    Demonstra schema enforcement: Delta rejeita escritas com schema errado.

    Em produção, isso protege a Silver de receber dados com tipos errados
    vindos de mudanças na fonte ou bugs no pipeline de ingestão.
    """
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType

    # Schema incorreto: total como String ao invés de Decimal
    wrong_schema_df = spark.createDataFrame(
        [("ORD-999", "CUST-1", "not-a-number", "delivered")],
        ["order_id", "customer_id", "total", "status"]
    )

    try:
        (
            wrong_schema_df.write
            .format("delta")
            .mode("append")
            # mergeSchema=False (default): rejeita se schema não bater
            .option("mergeSchema", "false")
            .save("s3a://data-lake/silver/orders")
        )
    except Exception as e:
        print(f"✅ Schema enforcement funcionou — escrita rejeitada: {e}")
```

### `scripts/04_optimize_zorder.py` — Compactação e indexação

```python
from pyspark.sql import SparkSession
from delta import DeltaTable


def optimize_table(spark: SparkSession, table_path: str, zorder_cols: list[str], partition_filter: str = None) -> None:
    """
    OPTIMIZE compacta small files e Z-ORDER reorganiza dados para
    acelerar queries com filtro nas colunas especificadas.

    Quando rodar: após cargas incrementais grandes, semanalmente em tabelas ativas.
    Duração: pode levar horas em tabelas grandes — agende em janelas de manutenção.

    Args:
        zorder_cols: colunas mais usadas em filtros de query
        partition_filter: limita o OPTIMIZE a uma partição específica
                         ex: "year = 2024 AND month = 1" — muito mais rápido
    """
    # OPTIMIZE com Z-ORDER em partição específica (muito mais eficiente)
    if partition_filter:
        spark.sql(f"""
            OPTIMIZE delta.`{table_path}`
            WHERE {partition_filter}
            ZORDER BY ({', '.join(zorder_cols)})
        """)
        print(f"✅ OPTIMIZE + Z-ORDER em partição: {partition_filter}")
    else:
        # Full table optimization — caro, use com moderação
        spark.sql(f"""
            OPTIMIZE delta.`{table_path}`
            ZORDER BY ({', '.join(zorder_cols)})
        """)
        print(f"✅ Full table OPTIMIZE + Z-ORDER")


def vacuum_table(spark: SparkSession, table_path: str, retain_hours: int = 168) -> None:
    """
    VACUUM remove arquivos Parquet obsoletos (marcados como tombstones no log).

    IMPORTANTE: VACUUM destrói a capacidade de time travel para versões
    mais antigas que retain_hours. Configure com base no SLA de auditoria.

    Padrão Delta: 168 horas (7 dias). Nunca use valor menor sem análise.
    """
    # Desabilita o check de retenção mínima (7 dias) apenas para ambientes de dev
    # Em produção, NUNCA desabilite este check
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

    spark.sql(f"""
        VACUUM delta.`{table_path}` RETAIN {retain_hours} HOURS
    """)

    print(f"✅ VACUUM complete: retaining {retain_hours}h ({retain_hours//24} days) of history")


def get_table_stats(spark: SparkSession, table_path: str) -> dict:
    """Estatísticas da tabela: tamanho, número de arquivos, fragmentação."""
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{table_path}`").collect()[0]

    return {
        "num_files":         detail["numFiles"],
        "size_bytes":        detail["sizeInBytes"],
        "size_gb":           round(detail["sizeInBytes"] / 1e9, 2),
        "partitioning":      detail["partitionColumns"],
        "avg_file_size_mb":  round(detail["sizeInBytes"] / detail["numFiles"] / 1e6, 2) if detail["numFiles"] > 0 else 0,
    }
```

---

## 🆚 Delta Lake vs Apache Iceberg

| Feature | Delta Lake | Apache Iceberg |
|---|---|---|
| Transaction Model | Copy-on-Write | Copy-on-Write + Merge-on-Read |
| Time Travel | ✅ Via Delta Log | ✅ Via snapshot metadata |
| Schema Evolution | ✅ ADD, RENAME, DROP | ✅ ADD, RENAME, TYPE CAST |
| Hidden Partitioning | ❌ Partição explícita | ✅ Inferida automaticamente |
| Engine Support | Spark, Flink, Trino, DuckDB | Spark, Flink, Trino, Athena, Hive |
| Cloud Native | Melhor no Databricks | Agnóstico de engine |
| Row-level Deletes | ✅ Copy-on-Write | ✅ Delete files (MoR) |
| Partition Evolution | ❌ Reescreve dados | ✅ Muda sem reescrever |
| **Quando usar** | Stack Spark/Databricks | Múltiplas engines, Athena, migração |

**Regra prática:** se você usa Databricks ou a stack é 100% Spark, Delta Lake é a escolha natural com melhor tooling. Se você precisa que múltiplas engines (Athena, Hive, Trino, Spark) acessem a mesma tabela sem dependência de um vendor, Iceberg é mais adequado.

---

## ✅ Checklist de Produção

- [ ] Schema definido explicitamente com constraints de integridade
- [ ] `delta.enableChangeDataFeed=true` para pipelines CDC downstream
- [ ] `OPTIMIZE` + `Z-ORDER` nas colunas de filtro mais frequentes
- [ ] `VACUUM` agendado com retenção alinhada ao SLA de auditoria
- [ ] MERGE com condição de partição para limitar scan
- [ ] Schema evolution via `ALTER TABLE` auditada — nunca `mergeSchema=True` sem review
- [ ] Checkpoints do Delta Log monitorados (tamanho e latência)

---

## 🔗 Próximo Submódulo

→ [Apache Iceberg Basics](../iceberg-basics/) — Hidden partitioning, row-level deletes e query federation
