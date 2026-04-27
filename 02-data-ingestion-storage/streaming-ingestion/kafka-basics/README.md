# 📨 Kafka Basics

Fundamentos do Apache Kafka: arquitetura de brokers, producers, consumers, topics e partitions. Com exemplos de código Python usando confluent-kafka para produção e consumo de mensagens com schema Avro.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph PRODUCERS["📤 Producers"]
        P1["App de Pedidos"]
        P2["App de Eventos"]
        P3["CDC — Debezium"]
    end

    subgraph KAFKA["🗄️ Kafka Cluster"]
        direction TB
        subgraph BROKERS["Brokers"]
            BR1["Broker 1\nLeader: P0, P2"]
            BR2["Broker 2\nLeader: P1\nReplica: P0"]
            BR3["Broker 3\nReplica: P1, P2"]
        end

        subgraph TOPIC["Topic: orders (3 partições, RF=2)"]
            TP0["Partition 0\noffset: 0..N"]
            TP1["Partition 1\noffset: 0..N"]
            TP2["Partition 2\noffset: 0..N"]
        end

        subgraph REGISTRY["Schema Registry"]
            SR["Avro Schemas\n(versionados)"]
        end

        BROKERS --> TOPIC
    end

    subgraph CONSUMERS["📥 Consumer Groups"]
        CG1["Group: analytics\nC1→P0, C2→P1, C3→P2"]
        CG2["Group: notifications\nC1→P0+P1+P2"]
    end

    PRODUCERS --> BROKERS
    PRODUCERS <-.-> SR
    TOPIC --> CG1 & CG2

    style TP0 fill:#1a3a5c,color:#fff
    style TP1 fill:#1a3a5c,color:#fff
    style TP2 fill:#1a3a5c,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### O que o Kafka resolve que um banco de dados não resolve

Kafka não é um banco de dados — é um **log distribuído e imutável**. A diferença fundamental: em um banco de dados, quando você lê um registro, ele continua lá para o próximo leitor, mas múltiplos sistemas lendo o mesmo dado criam acoplamento. Em Kafka, cada Consumer Group mantém seu próprio offset e lê o log de forma independente. O mesmo evento de "pedido criado" pode ser consumido simultaneamente pelo serviço de notificações, pelo pipeline de analytics e pelo sistema de estoque — sem que um saiba da existência do outro.

### Topics, Partições e Offsets

Um **Topic** é uma categoria lógica de mensagens (ex: `orders`, `page-views`). Cada topic é dividido em **Partições** — a unidade de paralelismo do Kafka. Mensagens dentro de uma partição são ordenadas e imutáveis; cada mensagem recebe um **offset** sequencial.

A escolha do número de partições é uma decisão arquitetural importante e difícil de reverter: você pode aumentar partições depois, mas a mudança afeta o roteamento de mensagens com mesma key. Uma regra prática: **número de partições = throughput esperado em MB/s ÷ throughput por partição (~10 MB/s)**. Para a maioria dos casos, 3 a 12 partições é um bom começo.

### Partition Key — garantia de ordenação

Sem uma key, o Kafka distribui mensagens entre partições em round-robin. Com uma key, todas as mensagens com a mesma key vão para a mesma partição — garantindo ordenação por entidade. Exemplo: todas as mensagens de `order_id=123` na mesma partição garantem que o consumer processa `pedido_criado → pedido_aprovado → pedido_enviado` em ordem.

A escolha errada de key causa **data skew**: se você usar `customer_id` como key e 20% dos pedidos forem de um único cliente corporativo, uma partição recebe 20% de toda a carga.

### Replication Factor e Garantias de Durabilidade

`replication.factor=3` significa que cada partição tem um Leader em um broker e duas Replicas em brokers diferentes. Se o Leader falha, uma Replica assume automaticamente. O parâmetro `acks` no producer controla a garantia de entrega:

- `acks=0` → fire-and-forget, máximo throughput, zero durabilidade
- `acks=1` → Leader confirma escrita, Replicas podem atrasar
- `acks=all` → Leader + todas as ISR (In-Sync Replicas) confirmam — **use em produção**

### Consumer Groups e Rebalancing

Um **Consumer Group** é um conjunto de consumers que dividem as partições de um topic entre si. Se um consumer do grupo cai, o Kafka redistribui suas partições para os consumers restantes (rebalancing). A regra: **um consumer por partição no máximo**. Três consumers em um topic de 3 partições → paralelismo total. Quatro consumers → um fica ocioso.

---

## 📁 Estrutura de Arquivos

```
kafka-basics/
├── README.md
├── docker-compose.yml           # Kafka + Zookeeper + Schema Registry local
├── schemas/
│   └── order_event.avsc         # Schema Avro dos eventos
├── producer/
│   └── order_producer.py        # Producer com schema Avro + retries
└── consumer/
    └── order_consumer.py        # Consumer com commit manual de offset
```

---

## 🐳 docker-compose.yml — Ambiente local completo

```yaml
version: '3.8'

services:
  # Zookeeper: coordenação do cluster (será substituído pelo KRaft no Kafka 4.x)
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  # Broker Kafka
  broker:
    image: confluentinc/cp-kafka:7.5.0
    depends_on: [zookeeper]
    ports:
      - "9092:9092"    # Acesso externo (host)
      - "9093:9093"    # Acesso interno (entre containers)
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      # LISTENERS: define os endpoints de escuta
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:9093,EXTERNAL://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://broker:9093,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      # Replication factor mínimo para tópicos internos
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      # Retenção de mensagens: 7 dias ou 10 GB por partição
      KAFKA_LOG_RETENTION_HOURS: 168
      KAFKA_LOG_RETENTION_BYTES: 10737418240

  # Schema Registry: catálogo centralizado de schemas Avro/Protobuf/JSON
  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    depends_on: [broker]
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: broker:9093

  # Kafka UI: interface visual para monitoramento local
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    depends_on: [broker, schema-registry]
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: broker:9093
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081
```

---

## 📋 Schema Avro

### `schemas/order_event.avsc`

```json
{
  "type": "record",
  "name": "OrderEvent",
  "namespace": "com.dataengineering.orders",
  "doc": "Evento de pedido publicado pelo serviço de e-commerce",
  "fields": [
    {
      "name": "event_id",
      "type": "string",
      "doc": "UUID único do evento — não confundir com order_id"
    },
    {
      "name": "event_type",
      "type": {
        "type": "enum",
        "name": "EventType",
        "symbols": ["ORDER_CREATED", "ORDER_APPROVED", "ORDER_SHIPPED", "ORDER_DELIVERED", "ORDER_CANCELLED"]
      }
    },
    {
      "name": "order_id",
      "type": "string"
    },
    {
      "name": "customer_id",
      "type": "string"
    },
    {
      "name": "total_brl",
      "type": "double"
    },
    {
      "name": "status",
      "type": "string"
    },
    {
      "name": "event_timestamp",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      },
      "doc": "Timestamp do evento em milissegundos UTC"
    },
    {
      "name": "metadata",
      "type": {
        "type": "map",
        "values": "string"
      },
      "default": {},
      "doc": "Campos extras sem schema fixo — use com moderação"
    }
  ]
}
```

---

## 🐍 Código — Producer e Consumer

### `producer/order_producer.py`

```python
import uuid
import json
import time
import logging
from datetime import datetime, timezone
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField


logger = logging.getLogger(__name__)


class OrderEventProducer:
    """
    Producer de eventos de pedidos com:
    - Schema Avro versionado via Schema Registry
    - Partition key por customer_id (garante ordenação por cliente)
    - Callback de delivery para detecção de falhas
    - Retry automático configurável
    """

    TOPIC = "orders"

    def __init__(self, bootstrap_servers: str, schema_registry_url: str):
        # ── Schema Registry: valida schema antes de produzir ──
        sr_client = SchemaRegistryClient({"url": schema_registry_url})

        with open("schemas/order_event.avsc") as f:
            schema_str = f.read()

        self.avro_serializer = AvroSerializer(
            sr_client,
            schema_str,
            # Compatibilidade BACKWARD: novos schemas devem ler dados antigos
            # Permite adicionar campos com default; proíbe remover campos
        )

        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,

            # ── Garantias de entrega ──
            "acks": "all",              # Leader + todas as ISR devem confirmar
            "enable.idempotence": True, # Exactly-once no producer (sem duplicatas por retry)
            "retries": 5,
            "retry.backoff.ms": 1000,

            # ── Performance ──
            # Agrupa mensagens em batches antes de enviar — reduz latência de rede
            "linger.ms": 10,
            "batch.size": 65536,         # 64KB por batch
            "compression.type": "snappy",

            # ── Monitoramento ──
            "statistics.interval.ms": 60000,  # Métricas a cada 60s
        })

    def _delivery_callback(self, err, msg):
        """
        Chamado pelo Kafka após confirmação de entrega (ou falha).
        Em produção, erros aqui devem gerar alertas — a mensagem foi perdida.
        """
        if err:
            logger.error(
                "Message delivery failed",
                extra={"error": str(err), "topic": msg.topic(), "partition": msg.partition()}
            )
        else:
            logger.debug(
                "Message delivered",
                extra={
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "latency_ms": msg.latency() * 1000 if msg.latency() else None,
                }
            )

    def produce_order_event(self, order_id: str, customer_id: str, event_type: str, total: float) -> None:
        """
        Produz um evento de pedido.

        A partition key é o customer_id — garante que todos os eventos
        do mesmo cliente vão para a mesma partição, preservando ordenação
        temporal por cliente sem bloquear paralelismo entre clientes diferentes.
        """
        event = {
            "event_id":        str(uuid.uuid4()),
            "event_type":      event_type,
            "order_id":        order_id,
            "customer_id":     customer_id,
            "total_brl":       total,
            "status":          event_type.lower().replace("order_", ""),
            "event_timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "metadata":        {"source": "orders-service", "version": "2.1.0"},
        }

        self.producer.produce(
            topic=self.TOPIC,
            key=customer_id,  # Partition key — critical para ordenação por cliente
            value=self.avro_serializer(
                event,
                SerializationContext(self.TOPIC, MessageField.VALUE)
            ),
            on_delivery=self._delivery_callback,
        )

        # poll() entrega callbacks — chame regularmente em loops de produção
        self.producer.poll(0)

    def flush(self, timeout: float = 30.0) -> None:
        """Aguarda entrega de todas as mensagens pendentes antes de encerrar."""
        pending = self.producer.flush(timeout=timeout)
        if pending > 0:
            logger.warning(f"{pending} messages not delivered after flush timeout")


# ─────────────────────────────────────────────
# Uso
# ─────────────────────────────────────────────
if __name__ == "__main__":
    producer = OrderEventProducer(
        bootstrap_servers="localhost:9092",
        schema_registry_url="http://localhost:8081",
    )

    # Simula eventos de um pedido passando por diferentes estados
    events = [
        ("ORD-001", "CUST-42", "ORDER_CREATED",   299.90),
        ("ORD-001", "CUST-42", "ORDER_APPROVED",  299.90),
        ("ORD-001", "CUST-42", "ORDER_SHIPPED",   299.90),
        ("ORD-001", "CUST-42", "ORDER_DELIVERED", 299.90),
    ]

    for order_id, customer_id, event_type, total in events:
        producer.produce_order_event(order_id, customer_id, event_type, total)
        time.sleep(0.1)

    producer.flush()
    print("✅ Todos os eventos produzidos")
```

### `consumer/order_consumer.py`

```python
import logging
from confluent_kafka import Consumer, KafkaError, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField


logger = logging.getLogger(__name__)


class OrderEventConsumer:
    """
    Consumer de eventos com:
    - Commit manual de offset (at-least-once delivery)
    - Deserialização Avro com Schema Registry
    - Graceful shutdown
    - Batch processing para eficiência
    """

    def __init__(self, bootstrap_servers: str, schema_registry_url: str, group_id: str):
        sr_client = SchemaRegistryClient({"url": schema_registry_url})
        self.avro_deserializer = AvroDeserializer(sr_client)

        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,

            # ── Offset Management ──
            # earliest: lê desde o início do topic (novo grupo ou reset)
            # latest: lê apenas mensagens novas
            "auto.offset.reset": "earliest",

            # CRÍTICO: desabilita commit automático
            # Com auto-commit, se o processo morrer após consumir mas antes de processar,
            # o offset já foi commitado e a mensagem é perdida (at-most-once).
            # Com commit manual, você commita APÓS processar com sucesso (at-least-once).
            "enable.auto.commit": False,

            # ── Session e Heartbeat ──
            # Se o consumer não enviar heartbeat em session.timeout.ms, é considerado morto
            # e suas partições são redistribuídas (rebalancing)
            "session.timeout.ms": 30000,
            "heartbeat.interval.ms": 10000,

            # ── Performance ──
            "fetch.min.bytes": 1024,      # Aguarda acumular 1KB antes de retornar
            "fetch.wait.max.ms": 500,     # Mas não aguarda mais que 500ms
            "max.poll.interval.ms": 300000,  # Máximo entre polls antes de ser considerado morto
        })

    def process_batch(self, messages: list) -> bool:
        """
        Processa um batch de mensagens.
        Retorna True se o batch foi processado com sucesso.

        Em produção, aqui você escreveria em um banco, chamaria uma API,
        ou publicaria em outro sistema. O commit de offset só acontece
        APÓS este método retornar True.
        """
        for msg in messages:
            event = self.avro_deserializer(
                msg.value(),
                SerializationContext(msg.topic(), MessageField.VALUE)
            )

            logger.info(
                "Processing event",
                extra={
                    "event_id":    event["event_id"],
                    "event_type":  event["event_type"],
                    "order_id":    event["order_id"],
                    "customer_id": event["customer_id"],
                    "partition":   msg.partition(),
                    "offset":      msg.offset(),
                }
            )

            # Aqui: escrever no banco, chamar API, publicar em outro topic, etc.

        return True

    def run(self, topic: str, batch_size: int = 100, poll_timeout: float = 1.0) -> None:
        """
        Loop principal de consumo com commit manual em batch.

        Batch processing é mais eficiente que commit por mensagem:
        reduz o número de commits no Kafka e permite processar
        em bloco (ex: INSERT em batch no banco de dados).
        """
        self.consumer.subscribe([topic])
        logger.info(f"Consumer started", extra={"topic": topic, "group_id": self.consumer.memberid()})

        running = True
        while running:
            try:
                messages = self.consumer.consume(num_messages=batch_size, timeout=poll_timeout)

                if not messages:
                    continue

                # Filtra erros de mensagem individual
                valid_messages = []
                for msg in messages:
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            # Chegou ao fim da partição — não é erro, é informativo
                            logger.debug(f"End of partition: {msg.partition()}")
                        else:
                            logger.error(f"Message error: {msg.error()}")
                    else:
                        valid_messages.append(msg)

                if not valid_messages:
                    continue

                # Processa o batch — commit só acontece se bem-sucedido
                if self.process_batch(valid_messages):
                    # Commit síncrono: aguarda confirmação do broker
                    # Commit assíncrono (async=True) tem maior throughput
                    # mas pode committar offset de mensagens que falharam
                    self.consumer.commit(asynchronous=False)
                    logger.info(f"Batch committed", extra={"size": len(valid_messages)})
                else:
                    logger.error("Batch processing failed — not committing offset")
                    # Sem commit: ao restartar, Kafka reentregará o batch
                    running = False

            except KeyboardInterrupt:
                logger.info("Shutdown signal received")
                running = False
            except KafkaException as e:
                logger.error(f"Kafka error: {e}")
                running = False

        self.consumer.close()
        logger.info("Consumer closed gracefully")


# ─────────────────────────────────────────────
# Uso
# ─────────────────────────────────────────────
if __name__ == "__main__":
    consumer = OrderEventConsumer(
        bootstrap_servers="localhost:9092",
        schema_registry_url="http://localhost:8081",
        group_id="analytics-pipeline",
    )

    consumer.run(topic="orders", batch_size=100)
```

---

## ✅ Checklist de Produção

- [ ] `acks=all` + `enable.idempotence=true` no producer
- [ ] Schema Registry configurado com política de compatibilidade BACKWARD
- [ ] `enable.auto.commit=false` no consumer — commit manual após processamento
- [ ] Partition key escolhida com análise de distribuição de valores (evitar skew)
- [ ] Dead Letter Queue (DLQ) para mensagens que falham após N tentativas
- [ ] Consumer lag monitorado (Kafka UI, Burrow, ou CloudWatch MSK)
- [ ] Replication factor ≥ 3 em produção
- [ ] Retention configurada por SLA de reprocessamento do negócio
- [ ] Graceful shutdown implementado (fecha consumer antes de encerrar o processo)

---

## 🔗 Próximo Submódulo

→ [Kafka Connect + PostgreSQL](../kafka-connect-postgres/) — CDC com Debezium: captura de mudanças em tempo real
