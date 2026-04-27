# ⚡ Cenário 2 — Streaming de Eventos (Clickstream)

**Problema:** Um produto digital precisa processar eventos de navegação em tempo real para detectar abandono de carrinho, alimentar personalização e calcular métricas de produto com latência de segundos.

---

## 📐 Arquitetura

```mermaid
flowchart LR
    subgraph APP["📱 Aplicação"]
        A["SDK de Eventos\n(page_view, add_to_cart,\npurchase, abandon)"]
    end

    subgraph KAFKA["📨 Kafka"]
        K1["Topic: page-events\n(3 partições)"]
        K2["Topic: cart-events\n(3 partições)"]
    end

    subgraph SPARK["⚡ Spark Structured Streaming"]
        S1["Bronze Stream\n(raw events → Delta)"]
        S2["Silver Stream\n(sessionization)"]
        S3["Gold Stream\n(5-min aggregations)"]
        S1 --> S2 --> S3
    end

    subgraph LAKE["🗄️ Delta Lake"]
        D1["bronze/events/"]
        D2["silver/sessions/"]
        D3["gold/event_aggregates/"]
    end

    subgraph ALERTS["🔔 Alertas"]
        E["Kafka: cart-abandonment\n(downstream consumers)"]
    end

    APP --> KAFKA
    K1 & K2 --> S1
    S1 --> D1
    S2 --> D2
    S3 --> D3
    S3 --> E

    style D3 fill:#006400,color:#fff
```

---

## 🧠 Decisões de Arquitetura

**Por que Kafka e não direto para o Spark?** Kafka desacopla produção de consumo. O SDK da aplicação produz eventos sem saber quem os consome. Múltiplos consumidores (Spark, Elasticsearch, notificações) leem o mesmo stream independentemente. Se o Spark fica offline, os eventos ficam no Kafka — nada é perdido.

**Por que Delta Lake para streaming?** Delta oferece ACID transactions, permitindo que queries batch e streaming leiam a mesma tabela sem inconsistências. O Spark escrev micro-batches atomicamente; Metabase/dbt leem Gold sem ver dados parciais.

**Padrão Medallion para streaming:** Bronze recebe os eventos raw (exatamente como chegaram). Silver aplica sessionization (agrupa eventos por sessão de usuário). Gold calcula janelas de tempo para dashboards.

---

## 📁 Estrutura

```
scenario-02-streaming-events/
├── README.md
├── docker-compose.yml           # Kafka + Spark + MinIO (Delta Lake local)
├── producer/
│   └── event_producer.py        # Simula eventos do SDK
├── spark/
│   ├── bronze_stream.py         # Raw events → Delta Bronze
│   ├── silver_stream.py         # Sessionization
│   └── gold_aggregations.py     # Janelas de 5 minutos
└── schemas/
    └── event_schema.avsc        # Schema Avro dos eventos
```

---

## 🐍 Pipeline de Streaming

### `spark/bronze_stream.py` — Ingestão raw

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType


spark = SparkSession.builder.appName("Bronze-Events-Stream").getOrCreate()

EVENT_SCHEMA = StructType([
    StructField("event_id",        StringType(), False),
    StructField("user_id",         StringType(), False),
    StructField("session_id",      StringType(), False),
    StructField("event_type",      StringType(), False),
    StructField("page_url",        StringType(), True),
    StructField("product_id",      StringType(), True),
    StructField("event_timestamp", LongType(),   False),
])

# Lê do Kafka
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "page-events,cart-events")
    .option("startingOffsets", "latest")
    .load()
)

# Deserializa e adiciona metadados
bronze_stream = (
    raw_stream
    .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
            F.col("topic"), F.col("partition"), F.col("offset"))
    .select("e.*", "topic", "partition", "offset")
    .withColumn("event_time", (F.col("event_timestamp") / 1000).cast("timestamp"))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("event_date", F.to_date("event_time"))
)

# Escreve no Delta Lake Bronze
(
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "s3a://lake/checkpoints/bronze-events/")
    .option("path", "s3a://lake/bronze/events/")
    .partitionBy("event_date")
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination()
)
```

### `spark/gold_aggregations.py` — Janelas de 5 minutos

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = SparkSession.builder.appName("Gold-Event-Aggregations").getOrCreate()

# Lê Silver como stream (Delta Lake suporta readStream)
silver_stream = (
    spark.readStream
    .format("delta")
    .load("s3a://lake/silver/sessions/")
)

# Agregação por janela de 5 minutos
gold_stream = (
    silver_stream
    .withWatermark("session_start", "10 minutes")
    .groupBy(
        F.window("session_start", "5 minutes"),
        F.col("event_type")
    )
    .agg(
        F.count("event_id").alias("event_count"),
        F.countDistinct("user_id").alias("unique_users"),
        F.countDistinct("session_id").alias("unique_sessions"),
    )
    .withColumn("window_start", F.col("window.start"))
    .withColumn("window_end",   F.col("window.end"))
    .drop("window")
)

(
    gold_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "s3a://lake/checkpoints/gold-event-agg/")
    .option("path", "s3a://lake/gold/event_aggregates/")
    .trigger(processingTime="30 seconds")
    .start()
    .awaitTermination()
)
```

---

## ✅ Checklist do Cenário

- [ ] Schema Avro registrado no Schema Registry antes de produzir
- [ ] Watermark configurado com análise do lag real do SDK
- [ ] Checkpoints em storage durável (não disco local)
- [ ] Delta OPTIMIZE agendado diariamente para compactar small files do streaming
- [ ] Consumer group separado por caso de uso (analytics vs notificações)

---

## 🔗 Próximo Cenário

→ [Cenário 3 — Lakehouse Moderno](../scenario-03-lakehouse/)
