# 🌊 Flink Streaming

Processamento de streams stateful com Apache Flink: janelas de tempo, watermarks, exactly-once semantics e escrita no Delta Lake. O motor de streaming mais poderoso do ecossistema open source.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Sources"]
        A1["Kafka: orders\n(eventos de pedidos)"]
        A2["Kafka: page-views\n(eventos de navegação)"]
    end

    subgraph FLINK["⚡ Apache Flink Cluster"]
        direction TB
        B1["JobManager\n(scheduling + coordination)"]
        subgraph TM["TaskManagers"]
            B2["TaskManager 1\nSlots: 1..N"]
            B3["TaskManager 2\nSlots: 1..N"]
        end
        B1 --> TM

        subgraph OPERATORS["Operators"]
            C1["Source\n(Kafka Consumer)"]
            C2["Watermark\n(event time alignment)"]
            C3["KeyBy\n(customer_id)"]
            C4["Window\n(Tumbling 5min)"]
            C5["Aggregate\n(sum, count)"]
            C6["Sink\n(Delta Lake / Kafka)"]
            C1 --> C2 --> C3 --> C4 --> C5 --> C6
        end
    end

    subgraph STATE["💾 State Backend"]
        D1["RocksDB\n(estado local por key)"]
        D2["S3 Checkpoints\n(exactly-once recovery)"]
        D1 --> D2
    end

    subgraph OUTPUT["📤 Sinks"]
        E1["Delta Lake Bronze\n(raw stream)"]
        E2["Delta Lake Gold\n(windowed aggregations)"]
        E3["Kafka: alerts\n(anomalias detectadas)"]
    end

    SOURCES --> C1
    TM <--> STATE
    C6 --> OUTPUT

    style E2 fill:#006400,color:#fff
    style E1 fill:#8B0000,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Por que Flink ao invés de Spark Streaming?

Spark Structured Streaming e Flink resolvem o mesmo problema, mas com filosofias diferentes. Spark usa **micro-batches** — acumula eventos por um intervalo de tempo (ex: 10 segundos) e processa como um batch. Flink usa **processamento evento-a-evento** nativo, com micro-batch como opção.

Na prática, para a maioria dos casos de analytics com latência de segundos, ambos funcionam. Flink é superior quando você precisa de:

- Latência sub-segundo
- Janelas complexas baseadas em event time (não processing time)
- Joins entre streams com lógica temporal sofisticada
- Estado gerenciado com escala de TBs por job

### Event Time vs Processing Time — a distinção mais importante

Imagine um evento de compra gerado às 14:00 mas que chega no servidor às 14:05 por instabilidade de rede. Em **processing time**, este evento pertence à janela das 14:05. Em **event time**, ele pertence à janela das 14:00 — que é o que o negócio quer ver nos relatórios.

Processar por event time é mais correto mas mais difícil: você não sabe quando todos os eventos de uma janela chegaram. A solução do Flink é o **Watermark**.

### Watermarks — como o Flink lida com eventos atrasados

Um Watermark é um marcador de progresso no tempo: "estou razoavelmente confiante que todos os eventos com timestamp < T já chegaram". Quando um watermark T cruza o final de uma janela, o Flink emite o resultado da janela.

O trade-off é o **lag do watermark**: um watermark conservador (atraso de 30 segundos) garante que quase nenhum evento chega tarde, mas aumenta a latência dos resultados. Um watermark agressivo (2 segundos) reduz latência mas perde eventos atrasados.

Eventos que chegam após o watermark (late events) podem ser descartados, enviados para um side output ou processados em uma janela de correção — dependendo dos requisitos do negócio.

### Exactly-Once com Checkpoints

Flink garante **exactly-once** (cada evento processado exatamente uma vez, mesmo com falhas) via checkpoints distribuídos. A cada intervalo configurado, o Flink:

1. Pausa temporariamente o processamento
2. Salva o estado completo de todos os operadores no S3 (ou HDFS)
3. Retoma o processamento

Em caso de falha, o job restaura o último checkpoint e reprocessa os eventos desde aquele ponto. Para garantir exactly-once no sink (não apenas no processamento), o destino precisa suportar transações — o Delta Lake suporta nativamente.

### State Backend — onde o estado vive

Estado são dados que o Flink mantém entre eventos: contadores por janela, histórico de eventos por usuário, flags de deduplicação. Dois backends principais:

- **HashMapStateBackend:** estado em memória, rápido, limitado pela RAM do TaskManager. Ideal para desenvolvimento.
- **RocksDBStateBackend:** estado em disco local, praticamente ilimitado em tamanho. Necessário para produção com estado grande.

---

## 📁 Estrutura de Arquivos

```
flink-streaming/
├── README.md
├── docker-compose.yml              # Flink + Kafka local
├── src/
│   ├── job_order_aggregation.py    # Job de agregação por janela de tempo
│   ├── job_anomaly_detection.py    # Detecção de anomalias com estado
│   └── utils/
│       ├── kafka_source.py         # Configuração do Kafka source
│       └── delta_sink.py           # Sink para Delta Lake
└── config/
    └── flink_config.yaml
```

---

## 🐳 docker-compose.yml — Flink Local

```yaml
version: '3.8'

services:
  # JobManager: recebe jobs, distribui tarefas, monitora execução
  jobmanager:
    image: apache/flink:1.18-python3
    ports:
      - "8082:8081"    # Flink Web UI
    command: jobmanager
    environment:
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: jobmanager
        # Checkpoints a cada 60s, salvos no S3
        execution.checkpointing.interval: 60000
        execution.checkpointing.mode: EXACTLY_ONCE
        state.checkpoints.dir: s3://my-lake/flink-checkpoints/
        state.backend: rocksdb

  # TaskManagers: executam os operadores do job
  taskmanager:
    image: apache/flink:1.18-python3
    depends_on: [jobmanager]
    command: taskmanager
    scale: 2    # 2 TaskManagers para paralelismo
    environment:
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: jobmanager
        taskmanager.numberOfTaskSlots: 4
        taskmanager.memory.process.size: 2048m
```

---

## 🐍 Código — Jobs Flink com PyFlink

### `src/job_order_aggregation.py` — Agregação por janela de tempo

```python
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common import WatermarkStrategy, Duration, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.window import TumblingEventTimeWindows, Time
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.common.watermark_strategy import WatermarkStrategy
import json
import logging
from dataclasses import dataclass


logger = logging.getLogger(__name__)


@dataclass
class OrderEvent:
    order_id: str
    customer_id: str
    total: float
    status: str
    event_timestamp: int  # milissegundos UTC


@dataclass
class OrderWindowResult:
    window_start: int
    window_end: int
    customer_id: str
    order_count: int
    total_revenue: float
    avg_order_value: float


class OrderAggregator(AggregateFunction):
    """
    Agrega eventos de pedidos dentro de uma janela de tempo.

    AggregateFunction é incremental: atualiza o acumulador a cada evento
    sem guardar todos os eventos na memória da janela.
    Para janelas de 5 minutos com 10k eventos/s, isso é crítico.
    """

    def create_accumulator(self):
        # (count, total_revenue)
        return (0, 0.0)

    def add(self, event: OrderEvent, accumulator):
        count, revenue = accumulator
        # Conta apenas pedidos entregues para métricas de receita
        if event.status in ("delivered", "processing"):
            return (count + 1, revenue + event.total)
        return accumulator

    def get_result(self, accumulator):
        count, revenue = accumulator
        return (count, revenue)

    def merge(self, acc1, acc2):
        # Necessário para session windows e fault tolerance
        return (acc1[0] + acc2[0], acc1[1] + acc2[1])


class OrderWindowProcessor(ProcessWindowFunction):
    """
    Enriquece o resultado da agregação com metadados da janela.
    ProcessWindowFunction tem acesso ao contexto da janela (start, end).
    Combinado com AggregateFunction, é o padrão mais eficiente.
    """

    def process(self, key: str, context, aggregated_result):
        count, revenue = aggregated_result
        window = context.window()

        yield OrderWindowResult(
            window_start=window.start,
            window_end=window.end,
            customer_id=key,
            order_count=count,
            total_revenue=round(revenue, 2),
            avg_order_value=round(revenue / count, 2) if count > 0 else 0.0,
        )


def run_order_aggregation_job():
    """
    Job: agrega pedidos em janelas tumbling de 5 minutos por customer_id.

    Tumbling windows: janelas fixas, sem sobreposição.
    Ex: [14:00-14:05], [14:05-14:10], [14:10-14:15]
    Cada evento pertence a exatamente uma janela.
    """
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.enable_checkpointing(60_000)  # Checkpoint a cada 60s

    # ── Source: Kafka com event time ──
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers("localhost:9092")
        .set_topics("orders")
        .set_group_id("flink-order-aggregation")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # ── Watermark Strategy ──
    # Bounded Out-of-Orderness: aceita eventos com até 10s de atraso
    # Um watermark de 10s significa: se o evento mais recente é T,
    # não esperamos mais eventos com timestamp < T-10s
    watermark_strategy = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(10))
        .with_timestamp_assigner(
            # Extrai o event timestamp do payload JSON
            lambda event_str, _: json.loads(event_str).get("event_timestamp", 0)
        )
    )

    stream = env.from_source(
        kafka_source,
        watermark_strategy,
        "Kafka Orders Source"
    )

    # ── Parsing ──
    def parse_order(event_str: str) -> OrderEvent:
        data = json.loads(event_str)
        return OrderEvent(
            order_id=data["order_id"],
            customer_id=data["customer_id"],
            total=float(data.get("total", 0)),
            status=data.get("status", ""),
            event_timestamp=int(data.get("event_timestamp", 0)),
        )

    orders = stream.map(parse_order)

    # ── Aggregation Pipeline ──
    aggregated = (
        orders
        # Particiona o stream por customer_id — estado isolado por cliente
        .key_by(lambda o: o.customer_id)

        # Janela tumbling de 5 minutos em event time
        # Cada janela é processada quando o watermark ultrapassa seu final
        .window(TumblingEventTimeWindows.of(Time.minutes(5)))

        # Late events: até 30s após o watermark, processa em correção
        .allowed_lateness(Time.seconds(30))

        # AggregateFunction (incremental) + ProcessWindowFunction (contexto da janela)
        .aggregate(OrderAggregator(), OrderWindowProcessor())
    )

    # ── Sink: Delta Lake via connector ──
    # Em produção, use o Delta Lake Flink connector oficial
    aggregated.print()  # Substitua por Delta Lake sink em produção

    env.execute("Order Aggregation — Tumbling 5min")


if __name__ == "__main__":
    run_order_aggregation_job()
```

### `src/job_anomaly_detection.py` — Detecção com estado por usuário

```python
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.common import Types
import json
import logging


logger = logging.getLogger(__name__)


class OrderAnomalyDetector(KeyedProcessFunction):
    """
    Detecta anomalias em pedidos por cliente usando estado keyed.

    Estado keyed: cada customer_id tem seu próprio estado isolado.
    O Flink gerencia persistência, particionamento e recovery automaticamente.

    Anomalias detectadas:
    1. Mais de 5 pedidos em 60 segundos (possível fraude ou bot)
    2. Pedido com valor > 3x a média histórica do cliente
    """

    def open(self, runtime_context):
        # Estado: contador de pedidos nos últimos 60s
        self.order_count_state = runtime_context.get_state(
            ValueStateDescriptor("order_count", Types.INT())
        )

        # Estado: média móvel de valor por cliente
        self.avg_order_value_state = runtime_context.get_state(
            ValueStateDescriptor("avg_order_value", Types.FLOAT())
        )

        # Estado: timestamp do primeiro pedido na janela atual
        self.window_start_state = runtime_context.get_state(
            ValueStateDescriptor("window_start", Types.LONG())
        )

    def process_element(self, event_str: str, ctx: KeyedProcessFunction.Context):
        event = json.loads(event_str)
        current_ts = ctx.timestamp()
        total = float(event.get("total", 0))
        customer_id = ctx.get_current_key()

        # ── Anomalia 1: Velocidade de pedidos ──
        order_count = self.order_count_state.value() or 0
        window_start = self.window_start_state.value() or current_ts

        # Reseta janela se passou mais de 60s
        if current_ts - window_start > 60_000:
            order_count = 0
            window_start = current_ts
            self.window_start_state.update(window_start)

        order_count += 1
        self.order_count_state.update(order_count)

        if order_count > 5:
            yield json.dumps({
                "anomaly_type": "HIGH_ORDER_VELOCITY",
                "customer_id": customer_id,
                "order_count_60s": order_count,
                "order_id": event.get("order_id"),
                "detected_at": current_ts,
            })
            logger.warning(f"High velocity anomaly: customer={customer_id}, count={order_count}")

        # ── Anomalia 2: Valor atípico ──
        avg = self.avg_order_value_state.value() or total

        if total > avg * 3 and avg > 0:
            yield json.dumps({
                "anomaly_type": "UNUSUAL_ORDER_VALUE",
                "customer_id": customer_id,
                "order_value": total,
                "customer_avg": round(avg, 2),
                "ratio": round(total / avg, 1),
                "order_id": event.get("order_id"),
                "detected_at": current_ts,
            })
            logger.warning(f"Value anomaly: customer={customer_id}, value={total}, avg={avg:.2f}")

        # Atualiza média móvel exponencial (mais peso para pedidos recentes)
        new_avg = avg * 0.8 + total * 0.2
        self.avg_order_value_state.update(new_avg)
```

---

## ✅ Checklist de Produção

- [ ] Checkpoints habilitados com intervalo adequado ao SLA de recovery
- [ ] RocksDB como state backend para estado grande (> 1 GB)
- [ ] Watermark configurado com análise do atraso real dos dados da fonte
- [ ] Side output configurado para late events — nunca descarte silenciosamente
- [ ] Paralelismo configurado por operador (source, transform, sink separadamente)
- [ ] Savepoints agendados antes de deploys (permite atualizar jobs sem perder estado)
- [ ] Métricas de consumer lag e checkpoint duration no Grafana/CloudWatch
- [ ] Exactly-once no sink validado (Delta Lake, Kafka transacional)
- [ ] Backpressure monitorado na Flink UI — indica gargalos entre operadores

---

## 🔗 Próximos Módulos

→ [Storage Patterns — Medallion Architecture](../../storage-patterns/data-lake-zones/) — Implementação prática Bronze/Silver/Gold com Delta Lake
