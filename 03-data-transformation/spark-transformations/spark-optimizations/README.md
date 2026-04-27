# 🔧 Spark Optimizations

Tuning de performance no Apache Spark: particionamento, broadcast join, caching estratégico, AQE, eliminação de small files e diagnóstico via Spark UI.

---

## 📐 Diagnóstico de Performance

```mermaid
flowchart TD
    subgraph SYMPTOMS["🔴 Sintomas Comuns"]
        S1["Job lento sem motivo óbvio"]
        S2["Um executor sobrecarregado\n(data skew)"]
        S3["OOM — Out of Memory"]
        S4["Muitos small files no output"]
        S5["Shuffle excessivo"]
    end

    subgraph CAUSES["🟡 Causas Raiz"]
        C1["Partições desbalanceadas"]
        C2["Join sem broadcast em tabela pequena"]
        C3["Cache desnecessário / memória insuficiente"]
        C4["repartition() errado antes de write"]
        C5["groupBy sem partition pruning"]
    end

    subgraph SOLUTIONS["🟢 Soluções"]
        T1["Salting ou repartition por key uniforme"]
        T2["F.broadcast() na tabela pequena"]
        T3["StorageLevel correto / unpersist()"]
        T4["coalesce() para reduzir arquivos"]
        T5["AQE + partition pruning no predicado"]
    end

    S1 --> C5 --> T5
    S2 --> C1 --> T1
    S3 --> C3 --> T3
    S4 --> C4 --> T4
    S5 --> C2 --> T2

    style S1 fill:#8B0000,color:#fff
    style S2 fill:#8B0000,color:#fff
    style S3 fill:#8B0000,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### O problema dos Small Files

Cada partição Spark vira um arquivo no storage. Se um job tem 1000 partições e produz 1GB de dados, você terá 1000 arquivos de 1MB cada. Ler 1000 arquivos de 1MB é muito mais lento do que ler 8 arquivos de 128MB — o overhead de abertura de arquivo, leitura de metadados Parquet e conexão com o S3 se multiplica.

Arquivos ideais: **128MB a 256MB**. A fórmula: `num_arquivos = tamanho_total_GB * 1000 / 150` (aproximado para 150MB por arquivo).

A solução é simples: `coalesce(N)` antes de escrever, onde N é o número desejado de arquivos. Use `coalesce` (não `repartition`) pois ele apenas agrupa partições existentes sem criar shuffle.

### Particionamento de escrita vs particionamento de processamento

São duas coisas diferentes que causam confusão:

**Particionamento de processamento** (`repartition`, `coalesce`): controla quantos Executors trabalham em paralelo e o tamanho de cada fatia de dados em memória.

**Particionamento de escrita** (`partitionBy("year", "month")`): organiza os arquivos no storage em subdiretórios Hive, habilitando partition pruning em leituras futuras.

Você pode (e deve) usar ambos juntos: `repartition(8, "customer_id")` para controlar paralelismo, depois `.write.partitionBy("year", "month")` para organizar o output.

### Spark UI — onde o diagnóstico começa

Disponível em `http://driver-host:4040`. Os três tabs mais importantes:

**Stages:** mostra o tempo de cada stage e a distribuição entre tasks. Se uma task leva 10x mais que as outras → data skew.

**SQL:** mostra o plano de execução físico. Procure por `Exchange` (shuffle) — cada Exchange é custoso. BroadcastHashJoin sem Exchange = perfeito. SortMergeJoin com dois Exchanges = problema.

**Executors:** mostra GC time, memória usada, shuffle read/write. GC time > 5% do total = memória insuficiente por executor.

---

## 📁 Estrutura

```
spark-optimizations/
├── README.md
├── 01_partitioning.py          # Repartition, coalesce e small files
├── 02_caching.py               # Cache estratégico e StorageLevel
├── 03_aqe_and_joins.py         # AQE, broadcast e skew join
└── 04_tuning_configs.py        # Configurações de memória e shuffle
```

---

## 🐍 Código — Otimizações em Profundidade

### `01_partitioning.py`

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ─────────────────────────────────────────────
# Diagnóstico de partições
# ─────────────────────────────────────────────
def diagnose_partitions(df, label: str = ""):
    """Mostra distribuição de tamanhos de partição para identificar skew."""
    partition_sizes = df.rdd.mapPartitions(
        lambda it: [sum(1 for _ in it)]
    ).collect()

    total = sum(partition_sizes)
    max_p = max(partition_sizes)
    min_p = min(partition_sizes)
    avg_p = total / len(partition_sizes)

    print(f"\n📊 Partições {label}:")
    print(f"   Num partições: {len(partition_sizes)}")
    print(f"   Total registros: {total:,}")
    print(f"   Max/Min/Avg por partição: {max_p:,} / {min_p:,} / {avg_p:.0f}")
    print(f"   Skew ratio (max/avg): {max_p/avg_p:.1f}x")


# ─────────────────────────────────────────────
# repartition vs coalesce
# ─────────────────────────────────────────────

df = spark.read.parquet("s3a://lake/silver/orders/")
diagnose_partitions(df, "antes")

# repartition(N): redistribuição completa via shuffle — distribui uniformemente
# Caro: move dados pela rede. Use para AUMENTAR partições ou equilibrar skew.
df_repartitioned = df.repartition(200)

# repartition(N, col): particiona pelo hash da coluna
# Garante que todos os registros com mesmo valor vão para a mesma partição
# Essencial antes de operações que dependem de colocalização (groupBy, join)
df_by_customer = df.repartition(50, "customer_id")

# coalesce(N): reduz partições sem shuffle — apenas agrupa partições existentes
# Barato: não move dados entre workers. Use APENAS para REDUZIR partições.
# NUNCA use coalesce para aumentar — ele não faz nada nesse caso.
df_coalesced = df.coalesce(8)

diagnose_partitions(df_coalesced, "depois do coalesce")

# ─────────────────────────────────────────────
# Eliminando Small Files na escrita
# ─────────────────────────────────────────────
def write_without_small_files(df, output_path: str, partition_cols: list):
    """
    Escreve evitando o small files problem.

    O número de arquivos por partição de dado = número de partições Spark
    dentro daquele subset. Se você tem 200 partições Spark mas apenas
    10MB de dados, terá 200 arquivos de 50KB cada.

    A solução: repartition DENTRO de cada partição de dado antes de escrever.
    """
    # Estratégia 1: coalesce global antes de partitionBy
    # Simples mas pode criar arquivos desbalanceados entre partições
    (
        df.coalesce(50)
        .write
        .mode("overwrite")
        .partitionBy(*partition_cols)
        .parquet(output_path)
    )

    # Estratégia 2: repartition pelas colunas de partição + hash interno
    # Mais balanceado — cada combinação de partition values fica em N partições Spark
    (
        df.repartition(50, *partition_cols)   # distribui pelos valores de partição
        .write
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy(*partition_cols)
        .parquet(output_path)
    )
```

### `02_caching.py`

```python
from pyspark import StorageLevel


# ─────────────────────────────────────────────
# Quando usar cache?
# SOMENTE quando o DataFrame é usado múltiplas vezes no mesmo job.
# Cache consome memória e pode causar OOM se usado sem critério.
# ─────────────────────────────────────────────

# Caso de uso válido: DataFrame usado em múltiplas branches
orders = spark.read.parquet("s3a://lake/silver/orders/").filter(
    F.col("status").isin(["delivered", "processing"])
)

# Sem cache: 'orders' seria relido do S3 e filtrado 3 vezes
# Com cache: lido e filtrado uma vez, mantido em memória
orders.cache()  # equivale a StorageLevel.MEMORY_AND_DISK

# Agora os três DataFrames derivados reutilizam o cache
revenue      = orders.groupBy("order_date").agg(F.sum("total").alias("revenue"))
top_customers = orders.groupBy("customer_id").agg(F.count("*").alias("orders"))
avg_value    = orders.agg(F.avg("total").alias("avg"))

# Executa todas as operações (materializa o cache na primeira action)
revenue.write.parquet("s3a://lake/gold/revenue/")
top_customers.write.parquet("s3a://lake/gold/top_customers/")
print(f"Avg: {avg_value.collect()[0]['avg']:.2f}")

# CRÍTICO: libere o cache após o uso
# Sem unpersist(), o cache ocupa memória até o fim da aplicação
orders.unpersist()

# ─────────────────────────────────────────────
# StorageLevels — escolha baseada nos recursos disponíveis
# ─────────────────────────────────────────────
# MEMORY_ONLY: mais rápido, pode causar OOM e recomputa partições ao invés de spill
orders.persist(StorageLevel.MEMORY_ONLY)

# MEMORY_AND_DISK (padrão do cache()): spilla para disco se não couber em memória
orders.persist(StorageLevel.MEMORY_AND_DISK)

# DISK_ONLY: para DataFrames muito grandes que não cabem em memória
orders.persist(StorageLevel.DISK_ONLY)

# MEMORY_AND_DISK_SER: serializa antes de armazenar — usa menos memória, mais CPU
orders.persist(StorageLevel.MEMORY_AND_DISK_SER)
```

### `03_aqe_and_joins.py`

```python
from pyspark.sql import functions as F


# ─────────────────────────────────────────────
# AQE — Adaptive Query Execution
# Habilitado por padrão no Spark 3.x
# ─────────────────────────────────────────────
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")   # Reduz partições pós-shuffle
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")             # Divide partições skewed
spark.conf.set("spark.sql.adaptive.localShuffleReader.enabled", "true")   # Lê shuffle local quando possível

# AQE coalesce: quantas partições o Spark alvo por pós-shuffle
# Se o resultado é 10MB e cada partição alvo é 64MB → coalesce para 1 partição
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64MB")

# ─────────────────────────────────────────────
# Join Strategies — como o Spark escolhe
# ─────────────────────────────────────────────

orders    = spark.read.parquet("s3a://lake/silver/orders/")    # 100GB
customers = spark.read.parquet("s3a://lake/silver/customers/") # 500MB
products  = spark.read.parquet("s3a://lake/seeds/products/")   # 2MB

# SortMergeJoin (padrão para tabelas grandes):
# Ambas as tabelas são ordenadas pela join key e mescladas
# Requer 2 shuffles (um por tabela) — o mais caro
join_smj = orders.join(customers, on="customer_id", how="left")
join_smj.explain()  # Mostra "SortMergeJoin"

# BroadcastHashJoin (tabela pequena):
# A tabela pequena é enviada para cada executor — zero shuffle na tabela grande
# Automático quando tabela < spark.sql.autoBroadcastJoinThreshold (10MB padrão)
# Use F.broadcast() para forçar quando você sabe que a tabela é pequena mas > 10MB
join_broadcast = orders.join(F.broadcast(products), on="product_id", how="left")
join_broadcast.explain()  # Mostra "BroadcastHashJoin"

# Aumenta o threshold automático para 100MB (produtos/países pequenos)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(100 * 1024 * 1024))

# ─────────────────────────────────────────────
# Diagnóstico de Skew e Solução Manual
# ─────────────────────────────────────────────
def detect_skew(df, key_col: str, percentile: float = 0.99):
    """Identifica se uma coluna tem distribuição desigual (skew)."""
    stats = df.groupBy(key_col).count().orderBy(F.desc("count"))
    total = df.count()

    top_10 = stats.limit(10).collect()
    top_10_count = sum(r["count"] for r in top_10)
    pct_top_10 = top_10_count / total * 100

    print(f"Top 10 valores de '{key_col}' representam {pct_top_10:.1f}% dos dados")
    if pct_top_10 > 30:
        print("⚠️  Skew detectado — considere salting ou AQE skewJoin")

    return stats


# Solução: Salting para distribuir uma key concentrada
def join_with_salting(large_df, small_df, join_key: str, n_salts: int = 10):
    """
    Distribui artificialmente uma join key skewed usando salting.
    Replica a tabela pequena N vezes e adiciona salt aleatório na grande.
    """
    # Adiciona salt aleatório na tabela grande
    large_salted = large_df.withColumn(
        "salt_key",
        F.concat(F.col(join_key), F.lit("_"), (F.rand() * n_salts).cast("int").cast("string"))
    )

    # Replica a tabela pequena N vezes (uma por valor de salt)
    small_exploded = small_df.withColumn(
        "salt",
        F.explode(F.array([F.lit(i) for i in range(n_salts)]))
    ).withColumn(
        "salt_key",
        F.concat(F.col(join_key), F.lit("_"), F.col("salt").cast("string"))
    ).drop("salt")

    # Join pela chave salted — distribui uniformemente
    result = large_salted.join(
        F.broadcast(small_exploded),  # small ainda cabe em broadcast após replicação
        on="salt_key",
        how="left"
    ).drop("salt_key")

    return result
```

### `04_tuning_configs.py`

```python
# ─────────────────────────────────────────────
# Configurações de Memória
# ─────────────────────────────────────────────
# Cada Executor tem:
#   executor.memory: total
#   ├── spark.memory.fraction (0.6): para Spark (execution + storage)
#   │   ├── spark.memory.storageFraction (0.5): para cache
#   │   └── 50%: para execução (shuffles, sorts, joins)
#   └── 40%: para código do usuário (Python, JVM overhead)

configs = {
    # Memória por executor — ajuste baseado na máquina disponível
    "spark.executor.memory": "8g",
    "spark.executor.cores":  "4",

    # Memory overhead: memória fora da JVM (Python UDFs, off-heap)
    # Padrão: 10% do executor.memory, mínimo 384MB
    "spark.executor.memoryOverhead": "2g",

    # Driver memory: aumentar se collect() / toPandas() trouxer dados grandes
    "spark.driver.memory": "4g",
    "spark.driver.memoryOverhead": "1g",

    # ── Shuffle ──
    # Número de partições após shuffle (groupBy, join, orderBy)
    # Regra: cores_totais * 2 a 4
    "spark.sql.shuffle.partitions": "200",

    # Tamanho de buffer de shuffle — aumentar reduz spill para disco
    "spark.shuffle.file.buffer": "64k",

    # ── Parquet ──
    "spark.sql.files.maxPartitionBytes": str(128 * 1024 * 1024),  # 128 MB por partição de leitura
    "spark.sql.parquet.filterPushdown": "true",
    "spark.sql.parquet.mergeSchema":    "false",  # False = mais rápido na leitura

    # ── S3 ──
    "spark.hadoop.fs.s3a.fast.upload":     "true",
    "spark.hadoop.fs.s3a.multipart.size":  str(128 * 1024 * 1024),
    "spark.hadoop.fs.s3a.connection.maximum": "200",
}

for k, v in configs.items():
    spark.conf.set(k, v)
```

---

## ✅ Checklist de Otimização

- [ ] AQE habilitado — resolve automaticamente skew e coalesces pós-shuffle
- [ ] Broadcast join em tabelas < 100MB — elimina shuffle da tabela grande
- [ ] `coalesce()` antes de writes para controlar número de arquivos de saída
- [ ] `repartition(N, col)` antes de groupBy/join pela mesma coluna — evita reshuffle duplo
- [ ] Cache apenas quando DataFrame é usado 2+ vezes, com `unpersist()` após uso
- [ ] `spark.sql.shuffle.partitions` ajustado para o cluster (padrão 200 é alto para dados pequenos)
- [ ] Spark UI verificada para tasks com tempo muito acima da média (skew indicator)
- [ ] GC time < 5% do total (verificar no tab Executors da Spark UI)

---

## 🔗 Próximo Submódulo

→ [Spark Structured Streaming](../spark-streaming/) — Micro-batch e continuous processing com checkpointing
