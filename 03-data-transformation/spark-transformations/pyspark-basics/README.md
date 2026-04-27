# ⚡ PySpark Basics

Fundamentos do Apache Spark com Python: arquitetura, DataFrames, lazy evaluation, transformações essenciais e boas práticas para quem está migrando do Pandas.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph DRIVER["🖥️ Driver Program"]
        D1["SparkContext\n(conexão com o cluster)"]
        D2["SparkSession\n(entry point unificado)"]
        D3["DAG Scheduler\n(plano de execução)"]
        D1 --> D2 --> D3
    end

    subgraph CLUSTER["⚙️ Cluster Manager\n(YARN / Kubernetes / Standalone)"]
        C1["Alocação de recursos"]
    end

    subgraph EXECUTORS["Workers — Executors"]
        E1["Executor 1\n4 cores / 16GB RAM\nPartição 0..N"]
        E2["Executor 2\n4 cores / 16GB RAM\nPartição 0..N"]
        E3["Executor N\n..."]
    end

    subgraph STORAGE["💾 Storage"]
        S1["S3 / HDFS / ADLS\n(fonte e destino)"]
        S2["Spark Cache\n(RDD em memória)"]
    end

    D3 --> CLUSTER --> EXECUTORS
    EXECUTORS <--> STORAGE

    style D2 fill:#1a3a5c,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Lazy Evaluation — nada acontece até uma action

É a propriedade mais importante do Spark e a fonte de mais confusão para quem vem do Pandas. Toda transformação (`.filter()`, `.select()`, `.groupBy()`, `.withColumn()`) é **lazy**: o Spark apenas registra a intenção, não executa nada. O plano só é executado quando uma **action** é chamada.

Actions: `.count()`, `.collect()`, `.show()`, `.write()`, `.take(N)`.

Por que isso importa na prática: se você faz `.filter()` seguido de `.groupBy()`, o Spark pode reordenar, combinar e otimizar essas operações antes de executar. Isso é impossível em execução row-by-row como o Pandas faz.

A implicação para debugging: um erro em uma transformação só aparece quando você chama uma action. Um stack trace que aponta para `.show()` significa que o erro real está em alguma transformação anterior.

### Transformations vs Actions

| Transformations (lazy) | Actions (executa o plano) |
|---|---|
| `select`, `filter`, `where` | `show()`, `count()` |
| `withColumn`, `drop` | `collect()`, `take(N)` |
| `groupBy`, `agg` | `write()` |
| `join`, `union` | `first()`, `head()` |
| `orderBy`, `sort` | `foreach()` |
| `repartition`, `coalesce` | `toPandas()` |

### Narrow vs Wide Transformations — quando há shuffle

**Narrow:** cada partição de output depende de apenas uma partição de input. Rápido, sem movimentação de dados pela rede. Exemplos: `filter`, `map`, `select`, `withColumn`.

**Wide:** cada partição de output pode depender de múltiplas partições de input. Exige **shuffle** — movimentação de dados entre workers pela rede. Lento e custoso. Exemplos: `groupBy`, `join`, `orderBy`, `distinct`, `repartition`.

Minimize shuffles: agrupe transformações narrow antes de fazer uma wide. Cada `groupBy` cria um stage boundary — o Spark materializa o resultado intermediário antes de continuar.

---

## 📁 Estrutura

```
pyspark-basics/
├── README.md
├── 01_dataframes_basics.py       # Criação, leitura e operações fundamentais
├── 02_transformations.py         # Transformações essenciais com exemplos
├── 03_aggregations.py            # GroupBy, Window Functions, pivot
└── 04_joins.py                   # Tipos de join e estratégias de otimização
```

---

## 🐍 Código — PySpark Essencial

### `01_dataframes_basics.py`

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType


# ── SparkSession: entry point único no Spark 2.x+
# Consolida SparkContext, SQLContext e HiveContext
spark = (
    SparkSession.builder
    .appName("PySpark-Basics")
    .master("local[*]")   # local: usa todos os cores da máquina
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)

# ─────────────────────────────────────────────
# Leitura com Schema Explícito
# Nunca use inferSchema=True em produção:
# - Lê todos os arquivos para inferir tipos (lento)
# - Tipos inferidos podem ser inconsistentes entre arquivos
# ─────────────────────────────────────────────
SCHEMA = StructType([
    StructField("order_id",    StringType(),    nullable=False),
    StructField("customer_id", StringType(),    nullable=False),
    StructField("total",       DoubleType(),    nullable=True),
    StructField("status",      StringType(),    nullable=True),
    StructField("created_at",  TimestampType(), nullable=True),
])

df = (
    spark.read
    .schema(SCHEMA)
    .option("mode", "PERMISSIVE")   # Linhas com erro → null, não exceção
    .json("s3a://my-lake/bronze/orders/")
)

# ── Informações básicas do DataFrame
print(f"Partições: {df.rdd.getNumPartitions()}")   # Grau de paralelismo
df.printSchema()   # Estrutura e tipos
df.show(5)         # Primeiras 5 linhas (action — executa o plano)

# ── Seleção de colunas
df.select("order_id", "total", "status").show()

# Múltiplas formas de referenciar colunas (todas equivalentes):
df.select(df.order_id, df["total"], F.col("status"))

# ─────────────────────────────────────────────
# Criação de DataFrame a partir de lista Python
# Útil para testes e dados de referência pequenos
# ─────────────────────────────────────────────
data = [
    ("ORD-001", "CUST-1", 150.0, "delivered"),
    ("ORD-002", "CUST-2", 299.9, "pending"),
    ("ORD-003", "CUST-1", 89.99, "cancelled"),
]

df_manual = spark.createDataFrame(data, ["order_id", "customer_id", "total", "status"])

# ─────────────────────────────────────────────
# Filtros — equivalente ao WHERE do SQL
# ─────────────────────────────────────────────
# .filter() e .where() são aliases — use qual preferir
df_delivered = df.filter(F.col("status") == "delivered")
df_high_value = df.where(F.col("total") > 200)

# Múltiplas condições
df_vip_delivered = df.filter(
    (F.col("status") == "delivered") &
    (F.col("total") > 500)
)

# Filtro com isin
df_active = df.filter(F.col("status").isin(["delivered", "processing"]))

# Filtro com isNull / isNotNull
df_valid = df.filter(F.col("order_id").isNotNull())
```

### `02_transformations.py`

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


# ─────────────────────────────────────────────
# withColumn: adiciona ou substitui uma coluna
# Imutável: sempre retorna um novo DataFrame
# ─────────────────────────────────────────────
df_enriched = (
    df
    # Conversão de tipo
    .withColumn("total", F.col("total").cast(DecimalType(12, 2)))

    # Normalização de string
    .withColumn("status", F.lower(F.trim(F.col("status"))))

    # Coluna derivada
    .withColumn("total_com_frete", F.col("total") * 1.1)

    # Coluna condicional
    .withColumn(
        "categoria_valor",
        F.when(F.col("total") >= 1000, "Alto")
         .when(F.col("total") >= 200,  "Médio")
         .otherwise("Baixo")
    )

    # Extração de data
    .withColumn("year",  F.year("created_at"))
    .withColumn("month", F.month("created_at"))
    .withColumn("hour",  F.hour("created_at"))

    # Hash determinístico — para IDs surrogate ou deduplicação
    .withColumn(
        "row_hash",
        F.md5(F.concat_ws("|", "order_id", "total", "status"))
    )

    # Remove colunas desnecessárias
    .drop("_raw_field", "_temp")
)

# ─────────────────────────────────────────────
# Deduplicação
# ─────────────────────────────────────────────
# Remove todas as linhas duplicadas (todas as colunas)
df_deduped = df.distinct()

# Remove duplicatas por colunas específicas (mantém primeira ocorrência)
df_deduped_by_id = df.dropDuplicates(["order_id"])

# Deduplicação controlada: mantém o mais recente por order_id
window_spec = Window.partitionBy("order_id").orderBy(F.desc("created_at"))
df_latest = (
    df
    .withColumn("rn", F.row_number().over(window_spec))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# ─────────────────────────────────────────────
# Manipulação de Strings
# ─────────────────────────────────────────────
df_strings = df.select(
    F.upper("status"),
    F.lower("status"),
    F.trim("status"),
    F.substring("order_id", 1, 3),    # 3 primeiros caracteres
    F.regexp_replace("order_id", "ORD-", ""),   # Remove prefixo
    F.concat_ws("-", "year", "month"),  # Concatena com separador
    F.split("order_id", "-").getItem(1),  # Split e pega elemento
)

# ─────────────────────────────────────────────
# Lidando com Nulls
# ─────────────────────────────────────────────
df_no_nulls = df.dropna(subset=["order_id", "customer_id"])  # Remove linhas com null
df_filled = df.fillna({                                         # Preenche nulls com defaults
    "status": "unknown",
    "total": 0.0,
})
df_coalesced = df.withColumn("total", F.coalesce("total", F.lit(0.0)))  # Primeiro não-null
```

### `03_aggregations.py`

```python
from pyspark.sql import functions as F
from pyspark.sql import Window


# ─────────────────────────────────────────────
# GroupBy básico
# Transforma N linhas em M linhas (M <= N)
# É uma wide transformation — causa shuffle
# ─────────────────────────────────────────────
revenue_by_status = (
    df
    .groupBy("status")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.sum("total").alias("total_revenue"),
        F.avg("total").alias("avg_order_value"),
        F.max("total").alias("max_order_value"),
        F.min("created_at").alias("first_order_date"),
        F.countDistinct("customer_id").alias("unique_customers"),
    )
)

# GroupBy múltiplo
monthly_revenue = (
    df
    .withColumn("year",  F.year("created_at"))
    .withColumn("month", F.month("created_at"))
    .groupBy("year", "month", "status")
    .agg(F.sum("total").alias("revenue"))
)

# ─────────────────────────────────────────────
# Window Functions — agregação SEM reduzir linhas
# Equivalente ao OVER() do SQL
# ─────────────────────────────────────────────
window_by_customer = Window.partitionBy("customer_id").orderBy("created_at")
window_all         = Window.orderBy("created_at")

df_with_windows = (
    df
    # Running total por cliente
    .withColumn("cumulative_spend", F.sum("total").over(window_by_customer.rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )))

    # Número do pedido do cliente (1st, 2nd, 3rd...)
    .withColumn("order_number", F.row_number().over(window_by_customer))

    # Pedido anterior do mesmo cliente
    .withColumn("previous_order_total", F.lag("total", 1).over(window_by_customer))

    # % do total geral
    .withColumn(
        "pct_of_total_revenue",
        F.round(F.col("total") / F.sum("total").over(window_all) * 100, 2)
    )

    # Rank por valor dentro do status
    .withColumn("rank_by_value",
        F.rank().over(Window.partitionBy("status").orderBy(F.desc("total")))
    )
)
```

### `04_joins.py`

```python
from pyspark.sql import functions as F


orders    = spark.read.parquet("s3a://lake/silver/orders/")
customers = spark.read.parquet("s3a://lake/silver/customers/")
products  = spark.read.parquet("s3a://lake/silver/products/")


# ─────────────────────────────────────────────
# Join básico — wide transformation, causa shuffle
# O Spark embaralha ambas as tabelas pela join key
# ─────────────────────────────────────────────
orders_enriched = orders.join(
    customers,
    on="customer_id",
    how="left"    # left, right, inner, outer, anti, semi
)

# ─────────────────────────────────────────────
# Broadcast Join — CRÍTICO para performance
#
# Se uma tabela é pequena (< ~100MB), o Spark pode enviá-la
# inteiramente para cada executor — eliminando o shuffle.
# É a otimização de JOIN mais impactante disponível.
# ─────────────────────────────────────────────
orders_with_product = orders.join(
    # F.broadcast() instrui o Spark a fazer broadcast da tabela
    F.broadcast(products),
    on="product_id",
    how="left"
)

# Alternativamente, configure o threshold automático:
# spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 100 * 1024 * 1024)  # 100 MB

# ─────────────────────────────────────────────
# Anti Join — linhas do LEFT sem match no RIGHT
# Equivalente ao NOT IN ou NOT EXISTS do SQL
# ─────────────────────────────────────────────
orders_without_customer = orders.join(
    customers,
    on="customer_id",
    how="left_anti"   # pedidos cujo customer_id não existe na tabela customers
)

# ─────────────────────────────────────────────
# Tratamento de Data Skew em JOINs
#
# Se customer_id tem uma distribuição muito desigual
# (um cliente com 70% dos pedidos), um executor fica sobrecarregado.
# AQE do Spark 3.x resolve automaticamente — mas às vezes precisa de ajuda.
# ─────────────────────────────────────────────

# Habilitar AQE e Skew Join (default no Spark 3.x)
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

# Alternativa manual: salting — adiciona ruído à key para distribuir
SALT_FACTOR = 10

orders_salted = orders.withColumn(
    "salted_key",
    F.concat(F.col("customer_id"), F.lit("_"), (F.rand() * SALT_FACTOR).cast("int"))
)

customers_exploded = customers.withColumn(
    "salt",
    F.explode(F.array([F.lit(i) for i in range(SALT_FACTOR)]))
).withColumn(
    "salted_key",
    F.concat(F.col("customer_id"), F.lit("_"), F.col("salt"))
)

# Agora o join é distribuído uniformemente
orders_salted.join(customers_exploded, on="salted_key", how="left")
```

---

## ✅ Checklist de Produção

- [ ] Schema explícito em todas as leituras — nunca `inferSchema=True`
- [ ] AQE habilitado (`spark.sql.adaptive.enabled=true`)
- [ ] Broadcast join para tabelas < 100MB
- [ ] `coalesce()` antes de escritas para controlar número de arquivos
- [ ] Nunca usar `.collect()` em DataFrames grandes — traz tudo para o driver
- [ ] Cache (`df.cache()`) apenas quando o DataFrame é usado múltiplas vezes no mesmo job
- [ ] `explain()` para debugar planos de execução e identificar shuffles desnecessários

---

## 🔗 Próximo Submódulo

→ [Spark Optimizations](../spark-optimizations/) — Partitioning, broadcast join, caching, AQE e tuning avançado
