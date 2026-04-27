# ⚡ Spark Ingestion

Ingestão distribuída com Apache Spark para volumes que Pandas não processa eficientemente. Cobre leitura de múltiplas fontes, controle de partições, schema enforcement e escrita otimizada no S3.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Sources"]
        A1["JDBC\n(PostgreSQL/MySQL)"]
        A2["S3 / HDFS\n(CSV, JSON, Parquet)"]
        A3["Kafka\n(batch read)"]
    end

    subgraph SPARK["⚡ Apache Spark Cluster"]
        direction TB
        B1["Driver\n(query planning + coordination)"]
        subgraph EXECUTORS["Executors"]
            B2["Executor 1\nPartition 1..N"]
            B3["Executor 2\nPartition 1..N"]
            B4["Executor N\nPartition 1..N"]
        end
        B1 --> EXECUTORS
    end

    subgraph OPTIMIZATIONS["🔧 Otimizações"]
        C1["Partition Pruning"]
        C2["Predicate Pushdown"]
        C3["Column Pruning"]
        C4["AQE — Adaptive Query Execution"]
    end

    subgraph STORAGE["🗄️ Bronze — S3"]
        D1["Parquet + Snappy\nParticionado por data"]
    end

    SOURCES --> B1
    OPTIMIZATIONS --> SPARK
    SPARK --> D1

    style D1 fill:#8B0000,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Quando migrar do Pandas para o Spark?

A resposta honesta: mais tarde do que a maioria das equipes imagina. Spark tem custo de setup e complexidade operacional. A migração faz sentido quando:

- O DataFrame não cabe em memória de uma única máquina (> 8-16 GB)
- O tempo de processamento do Pandas passa de minutos para horas
- Você precisa processar múltiplos arquivos em paralelo
- O pipeline roda em cluster (EMR, Databricks, Glue)

Abaixo dessas condições, Pandas com otimizações de chunking resolve.

### Lazy Evaluation — o núcleo do Spark

Toda transformação no Spark (`.filter()`, `.select()`, `.groupBy()`) é **lazy** — não executa imediatamente. O Spark acumula o plano de execução e só processa dados quando uma **action** é chamada (`.count()`, `.write()`, `.show()`).

Isso é uma vantagem enorme: o Catalyst Optimizer analisa o plano completo antes de executar e aplica otimizações que seriam impossíveis em execução linha-a-linha, como reordenar filtros, eliminar colunas desnecessárias e fazer pushdown de predicados para a fonte.

### Particionamento — o parâmetro que mais afeta performance

Cada partição é uma unidade de trabalho processada por um Executor. Partições muito pequenas geram overhead de task scheduling; partições muito grandes causam OOM. A regra prática:

- **Partição ideal:** 128 MB a 256 MB de dados em memória
- **Número de partições:** 2x a 4x o número de cores disponíveis no cluster
- **Repartition vs Coalesce:** `repartition()` embaralha dados pela rede (shuffle); `coalesce()` apenas agrupa partições existentes sem shuffle — use `coalesce()` para reduzir partições antes de escrever

### Predicate Pushdown

Quando você filtra um DataFrame lido de Parquet, o Spark não lê todos os dados para depois filtrar — ele empurra o filtro para o leitor de arquivo. O leitor usa os metadados do Parquet (min/max por Row Group) para pular blocos inteiros sem desserializá-los. Uma query com `filter(year == 2024)` em um arquivo de 10 GB pode ler apenas 100 MB se os dados estiverem bem organizados.

### Adaptive Query Execution (AQE)

Habilitado por padrão no Spark 3.x, o AQE ajusta o plano de execução **em tempo real** baseado em estatísticas coletadas durante a execução. Os três ajustes mais impactantes:

- **Coalescing shuffle partitions:** reduz automaticamente o número de partições após um shuffle se os dados forem menores que o esperado
- **Converting sort-merge join to broadcast join:** se uma tabela for pequena o suficiente, converte automaticamente para broadcast sem intervenção manual
- **Skew join optimization:** detecta e divide automaticamente partições desbalanceadas (skewed) que causariam um executor sobrecarregado

---

## 📁 Estrutura de Arquivos

```
spark-ingestion/
├── README.md
├── jobs/
│   ├── ingest_jdbc.py           # Leitura de banco relacional via JDBC
│   ├── ingest_files.py          # Leitura de arquivos no S3
│   └── schema_enforcement.py   # Schema explícito e evolução
└── config/
    └── spark_config.py          # Configurações do SparkSession
```

---

## 🐍 Código — Ingestão com Spark

### `config/spark_config.py` — SparkSession otimizada

```python
from pyspark.sql import SparkSession


def create_spark_session(app_name: str, env: str = "local") -> SparkSession:
    """
    Cria uma SparkSession com configurações otimizadas por ambiente.

    As configurações de memória e shuffle são os parâmetros que mais
    impactam performance em produção. Os valores abaixo são ponto de
    partida — ajuste baseado nos dados reais do seu pipeline.
    """
    builder = (
        SparkSession.builder
        .appName(app_name)

        # ── AQE: deixa o Spark otimizar o plano em tempo de execução ──
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")

        # ── Parquet: configurações de leitura otimizadas ──
        .config("spark.sql.parquet.filterPushdown", "true")
        .config("spark.sql.parquet.mergeSchema", "false")  # False = mais rápido

        # ── S3: configurações para acesso eficiente ──
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.multipart.size", "134217728")  # 128 MB

        # ── Shuffle: tamanho alvo de partição após operações de shuffle ──
        .config("spark.sql.shuffle.partitions", "200")  # default; AQE ajusta automaticamente
        .config("spark.sql.files.maxPartitionBytes", "134217728")  # 128 MB por partição
    )

    if env == "local":
        builder = builder.master("local[*]")
    # Em cluster (EMR, Databricks, Glue), o master é configurado externamente

    return builder.getOrCreate()
```

### `jobs/ingest_jdbc.py` — Leitura paralela de banco relacional

```python
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import logging

logger = logging.getLogger(__name__)


def ingest_from_jdbc(
    spark: SparkSession,
    jdbc_url: str,
    table: str,
    partition_column: str,
    num_partitions: int,
    output_path: str,
) -> None:
    """
    Lê uma tabela de banco relacional via JDBC em paralelo.

    O segredo da ingestão JDBC eficiente é a leitura paralela:
    o Spark divide o range da partition_column em N intervalos e
    abre uma conexão JDBC por partição simultaneamente.
    Sem isso, a leitura é single-threaded e pode levar horas.

    Args:
        partition_column: coluna numérica ou de data para dividir a leitura
        num_partitions: número de conexões paralelas (cuidado com o pool do banco)
    """

    # Descobre o range da coluna de partição para dividir igualmente
    bounds = spark.read.jdbc(
        url=jdbc_url,
        table=f"(SELECT MIN({partition_column}) as min_val, MAX({partition_column}) as max_val FROM {table}) t",
        properties={"driver": "org.postgresql.Driver"},
    ).collect()[0]

    logger.info(
        "Starting JDBC parallel read",
        extra={
            "table": table,
            "partition_column": partition_column,
            "min": bounds.min_val,
            "max": bounds.max_val,
            "num_partitions": num_partitions,
        }
    )

    df = spark.read.jdbc(
        url=jdbc_url,
        table=table,
        column=partition_column,
        lowerBound=bounds.min_val,
        upperBound=bounds.max_val,
        numPartitions=num_partitions,  # N conexões paralelas ao banco
        properties={
            "driver": "org.postgresql.Driver",
            "fetchsize": "10000",       # Registros por fetch — aumenta throughput
            "batchsize": "10000",
            "isolationLevel": "READ_COMMITTED",
        },
    )

    logger.info(f"Records read: {df.count():,}")

    # Adiciona colunas de partição e escreve no Bronze
    _write_bronze(df, output_path, partition_cols=["year", "month", "day"])


def _write_bronze(df: DataFrame, output_path: str, partition_cols: list[str]) -> None:
    """
    Escreve no Bronze com particionamento, coalesce para evitar small files
    e modo overwrite por partição (não apaga partições não afetadas).
    """
    # Adiciona colunas de partição se existir coluna de data
    if "created_at" in df.columns:
        df = (
            df
            .withColumn("year",  F.year("created_at"))
            .withColumn("month", F.month("created_at"))
            .withColumn("day",   F.dayofmonth("created_at"))
        )

    # ── Small Files Problem ──
    # Spark tende a criar muitos arquivos pequenos (um por partição de task).
    # coalesce(N) reduz para N arquivos por partição de dado sem shuffle.
    # Regra: ~128MB por arquivo. Para 1GB de dados, coalesce(8).
    df = df.coalesce(8)

    (
        df.write
        .mode("overwrite")
        # dynamic partition overwrite: sobrescreve apenas as partições
        # presentes no DataFrame, sem afetar partições históricas
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy(*partition_cols)
        .parquet(output_path)
    )

    logger.info("Bronze write complete", extra={"path": output_path})
```

### `jobs/schema_enforcement.py` — Schema explícito e evolução controlada

```python
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType, IntegerType, BooleanType
)
from pyspark.sql import functions as F
import logging

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# Schema explícito — nunca deixe o Spark inferir schema em produção
#
# Schema inference lê todos os arquivos para descobrir os tipos,
# custando tempo e compute. Pior: em JSON, um campo "total" que
# aparece como Int em um arquivo e Float em outro causa inconsistências.
# Schema explícito garante tipos corretos e é 10x mais rápido.
# ─────────────────────────────────────────────
ORDERS_SCHEMA = StructType([
    StructField("order_id",    StringType(),    nullable=False),
    StructField("customer_id", StringType(),    nullable=False),
    StructField("total",       DoubleType(),    nullable=True),
    StructField("status",      StringType(),    nullable=True),
    StructField("created_at",  TimestampType(), nullable=True),
    StructField("is_active",   BooleanType(),   nullable=True),
])


def read_with_schema(spark: SparkSession, path: str, format: str = "json") -> DataFrame:
    """
    Lê dados com schema explícito. Campos ausentes ficam nulos;
    campos extras são ignorados (schema-on-read flexível).
    """
    return (
        spark.read
        .schema(ORDERS_SCHEMA)
        .option("mode", "PERMISSIVE")       # Registros corrompidos viram linha com nulls
        .option("columnNameOfCorruptRecord", "_corrupt_record")  # Captura erros para análise
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss'Z'")
        .format(format)
        .load(path)
    )


def enforce_not_nulls(df: DataFrame, required_cols: list[str]) -> tuple[DataFrame, DataFrame]:
    """
    Separa registros válidos de inválidos.
    Registros inválidos são escritos em quarentena para análise posterior —
    nunca descarte silenciosamente dados corrompidos em produção.
    """
    mask_valid = F.reduce(
        lambda a, b: a & b,
        [F.col(c).isNotNull() for c in required_cols]
    )

    df_valid    = df.filter(mask_valid)
    df_invalid  = df.filter(~mask_valid)

    invalid_count = df_invalid.count()
    if invalid_count > 0:
        logger.warning(
            "Invalid records detected",
            extra={"count": invalid_count, "required_cols": required_cols}
        )

    return df_valid, df_invalid


def handle_schema_evolution(df: DataFrame, expected_schema: StructType) -> DataFrame:
    """
    Adapta um DataFrame ao schema esperado:
    - Adiciona colunas ausentes como null
    - Remove colunas extras
    - Converte tipos quando possível

    Útil quando a fonte de dados adiciona ou remove campos ao longo do tempo.
    """
    expected_cols = {field.name: field.dataType for field in expected_schema.fields}

    # Adiciona colunas ausentes como null com o tipo correto
    for col_name, col_type in expected_cols.items():
        if col_name not in df.columns:
            logger.warning(f"Column '{col_name}' missing — adding as null")
            df = df.withColumn(col_name, F.lit(None).cast(col_type))

    # Seleciona apenas as colunas esperadas na ordem correta
    return df.select(*expected_cols.keys())
```

---

## ✅ Checklist de Produção

- [ ] Schema explícito definido — nunca usar `inferSchema=True` em produção
- [ ] AQE habilitado (`spark.sql.adaptive.enabled = true`)
- [ ] Leitura JDBC com `numPartitions` configurado (leitura paralela)
- [ ] `coalesce()` antes de escrita para evitar small files problem
- [ ] `partitionOverwriteMode = dynamic` para sobrescrever apenas partições afetadas
- [ ] Registros corrompidos escritos em quarentena, nunca descartados silenciosamente
- [ ] Logs incluem contagem de registros lidos, escritos e descartados
- [ ] Memória do executor monitorada — ajustar `spark.executor.memory` se houver OOM
- [ ] Spark UI habilitado para análise de jobs em produção

---

## 🔗 Próximo Submódulo

→ [dbt Seeds & Sources](../dbt-seeds/) — Carregamento de dados estáticos e configuração de sources no dbt
