# 🌊 Spark Structured Streaming

Processamento de streams com Spark Structured Streaming: micro-batch, continuous processing, watermarks, checkpointing e escrita no Delta Lake com exactly-once.

---

## 📐 Arquitetura

```mermaid
flowchart LR
    subgraph SOURCES["📥 Streaming Sources"]
        A1["Kafka\n(orders topic)"]
        A2["Delta Lake\n(readStream)"]
        A3["Socket / Rate\n(dev/teste)"]
    end

    subgraph SSS["⚡ Spark Structured Streaming"]
        direction TB
        B1["Trigger\n(ProcessingTime / Once / Continuous)"]
        B2["Micro-Batch Engine"]
        B3["Watermark\n(event time tolerance)"]
        B4["State Store\n(RocksDB)"]
        B5["Output Mode\n(append / update / complete)"]
        B1 --> B2 --> B3 --> B4 --> B5
    end

    subgraph SINKS["📤 Sinks"]
        C1["Delta Lake\n(exactly-once)"]
        C2["Kafka\n(downstream topic)"]
        C3["Console\n(debug)"]
    end

    SOURCES --> SSS --> SINKS

    style C1 fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Structured Streaming vs Flink — quando usar cada um

Spark Structured Streaming é a escolha natural quando você já tem Spark no stack. A API é idêntica ao batch — o mesmo código de transformação funciona para ambos. A latência é de segundos (micro-batch), não milissegundos.

Flink é superior para latência sub-segundo, janelas complexas em event time e joins entre streams com lógica temporal sofisticada. Para a maioria dos casos de analytics com latência de segundos, Structured Streaming entrega com muito menos complexidade operacional.

### Output Modes — append, update, complete

**append (padrão):** adiciona apenas as novas linhas ao sink. Funciona com watermark para janelas de tempo. Ideal para Delta Lake.

**update:** atualiza as linhas que mudaram desde o último trigger. Funciona sem watermark mas requer sink que suporte updates (Cassandra, Delta com merge).

**complete:** reescreve todo o resultado a cada trigger. Só funciona com agregações globais (sem windowing). Custo cresce com o volume total de dados.

### Checkpointing — a garantia de exactly-once

O checkpoint armazena o offset atual de cada fonte e o estado de operações stateful (aggregations, joins). Se o job falhar e reiniciar, ele retoma exatamente de onde parou — sem reprocessar dados duplicados nem perder dados.

O checkpoint deve estar em storage durável (S3, HDFS, ADLS) — nunca em disco local do driver.

---

## 🐍 Código

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType


spark = SparkSession.builder.appName("Streaming-Orders").getOrCreate()

# ── Schema do evento Kafka (payload JSON)
EVENT_SCHEMA = StructType([
    StructField("order_id",        StringType(),  nullable=False),
    StructField("customer_id",     StringType(),  nullable=False),
    StructField("total",           DoubleType(),  nullable=True),
    StructField("status",          StringType(),  nullable=True),
    StructField("event_timestamp", LongType(),    nullable=False),  # ms UTC
])

# ── Leitura do Kafka como stream
kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 10_000)  # Controla throughput por micro-batch
    .load()
)

# ── Deserializa o payload JSON do Kafka
orders_stream = (
    kafka_stream
    .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"))
    .select("data.*")
    .withColumn("event_time", (F.col("event_timestamp") / 1000).cast("timestamp"))
)

# ── Agregação com janela de tempo e watermark
windowed_revenue = (
    orders_stream
    # Watermark: tolera eventos com até 10 minutos de atraso
    .withWatermark("event_time", "10 minutes")
    .groupBy(
        F.window("event_time", "5 minutes"),  # Janela tumbling de 5 minutos
        F.col("status")
    )
    .agg(
        F.count("order_id").alias("order_count"),
        F.sum("total").alias("total_revenue"),
        F.avg("total").alias("avg_order_value"),
    )
    # Flatten da coluna window (struct com start e end)
    .withColumn("window_start", F.col("window.start"))
    .withColumn("window_end",   F.col("window.end"))
    .drop("window")
)

# ── Escrita no Delta Lake com exactly-once
query = (
    windowed_revenue.writeStream
    .format("delta")
    .outputMode("append")   # append: emite resultado final da janela após watermark
    .option("checkpointLocation", "s3a://lake/checkpoints/orders-5min-agg/")
    .option("path", "s3a://lake/gold/orders_streaming_agg/")
    # ProcessingTime: processa a cada 30 segundos (micro-batch)
    .trigger(processingTime="30 seconds")
    .start()
)

# Aguarda terminação (em produção, monitore o status da query)
query.awaitTermination()

# ── Monitoramento do stream
print(f"Status: {query.status}")
print(f"Progress: {query.lastProgress}")
print(f"Lag: {query.lastProgress.get('sources', [{}])[0].get('endOffset', 'N/A')}")
```

---

## ✅ Checklist de Produção

- [ ] Checkpoint em storage durável (S3, HDFS) — nunca em disco local
- [ ] `maxOffsetsPerTrigger` configurado para controlar latência vs throughput
- [ ] Watermark definido com análise do lag real da fonte de streaming
- [ ] Output mode `append` com watermark para Delta Lake (exactly-once)
- [ ] Monitoramento de `query.lastProgress` para alertas de atraso
- [ ] Graceful shutdown implementado para não perder offsets em deploys

---

## 🔗 Próximo Submódulo

→ [SQL Patterns — Window Functions](../../sql-patterns/window-functions/)
