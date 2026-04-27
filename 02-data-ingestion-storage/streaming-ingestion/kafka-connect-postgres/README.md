# 🔄 Kafka Connect + PostgreSQL CDC

Change Data Capture com Debezium: captura todas as inserções, atualizações e deleções do PostgreSQL em tempo real e publica como eventos no Kafka — sem alterar a aplicação fonte.

---

## 📐 Arquitetura

```mermaid
flowchart LR
    subgraph APP["🖥️ Aplicação"]
        A1["Orders Service"]
        A2["Customers Service"]
    end

    subgraph PG["🐘 PostgreSQL"]
        direction TB
        B1["WAL\n(Write-Ahead Log)"]
        B2["Table: orders"]
        B3["Table: customers"]
        B2 & B3 --> B1
    end

    subgraph CONNECT["⚙️ Kafka Connect"]
        direction TB
        C1["Debezium PostgreSQL\nConnector"]
        C2["Replication Slot\n(pg_logical)"]
        C1 <--> C2
        B1 --> C2
    end

    subgraph KAFKA["📨 Kafka Topics"]
        D1["postgres.public.orders\n(INSERT/UPDATE/DELETE)"]
        D2["postgres.public.customers"]
    end

    subgraph CONSUMERS["📥 Consumers"]
        E1["Spark Streaming\n(analytics)"]
        E2["Elasticsearch\n(search index)"]
        E3["Data Lake\n(bronze layer)"]
    end

    APP --> PG
    C1 --> D1 & D2
    D1 & D2 --> E1 & E2 & E3

    style D1 fill:#1a3a5c,color:#fff
    style D2 fill:#1a3a5c,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### O que é CDC e por que é superior ao polling

A abordagem tradicional de sincronizar dados entre sistemas é o **polling**: a cada X minutos, consulte "registros modificados desde a última execução". Funciona, mas tem três problemas sérios.

Primeiro, requer uma coluna `updated_at` confiável — e nem todo sistema tem, e nem toda coluna `updated_at` é confiável. Segundo, **deleções são invisíveis**: um registro deletado não aparece em um SELECT. Terceiro, há uma janela de tempo entre polls onde mudanças acumulam sem processamento.

CDC resolve os três: lê o **WAL (Write-Ahead Log)** do PostgreSQL — o log de transações que o banco já mantém para durabilidade. Toda mudança (INSERT, UPDATE, DELETE) aparece no WAL antes de ser aplicada. O Debezium lê esse log em tempo real, sem impacto nas queries normais do banco.

### Replication Slot — o mecanismo que torna CDC possível

Um **Replication Slot** é um cursor persistente no WAL do PostgreSQL. O banco garante que não descartará segmentos do WAL enquanto o slot existir — mesmo que o Debezium fique offline por horas. Quando reconectar, ele retoma exatamente de onde parou, sem perder eventos.

Atenção: slots não consumidos acumulam WAL indefinidamente, podendo lotar o disco. Monitoramento de `pg_replication_slots` é obrigatório em produção.

### Formato do Evento Debezium

Cada evento publicado pelo Debezium segue uma estrutura padrão com três campos essenciais:

```
{
  "before": { ... },   // estado do registro ANTES da mudança (null para INSERT)
  "after":  { ... },   // estado do registro DEPOIS da mudança (null para DELETE)
  "op": "c|u|d|r"      // c=create, u=update, d=delete, r=read (snapshot)
}
```

Essa estrutura permite reconstruir o estado de qualquer tabela em qualquer ponto do tempo — é a base para Event Sourcing e temporal queries.

### Snapshot Inicial

Na primeira execução, o Debezium não tem como ler o histórico do WAL (que geralmente é descartado). Por isso, faz um **snapshot**: lê toda a tabela com um SELECT em uma transação isolada e publica cada linha como um evento `op=r` (read). Após o snapshot, passa a ler eventos do WAL em tempo real.

Para tabelas grandes, o snapshot pode levar horas. O Debezium oferece modos alternativos (`snapshot.mode=schema_only`) para pular o snapshot e começar apenas com eventos novos.

---

## 📁 Estrutura de Arquivos

```
kafka-connect-postgres/
├── README.md
├── docker-compose.yml              # Stack completa: PG + Kafka + Connect + Debezium
├── connectors/
│   └── postgres-source.json        # Configuração do conector Debezium
├── postgres/
│   └── init.sql                    # Setup do banco: WAL, replica identity
└── python/
    └── cdc_consumer.py             # Consumer que processa eventos CDC
```

---

## 🐳 docker-compose.yml — Stack CDC Local

```yaml
version: '3.8'

services:
  postgres:
    image: postgres:15
    ports:
      - "5432:5432"
    environment:
      POSTGRES_DB: appdb
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    command:
      - "postgres"
      # WAL level logical: habilita replicação lógica (CDC)
      # Sem isso, o Debezium não consegue criar o replication slot
      - "-c"
      - "wal_level=logical"
      - "-c"
      - "max_replication_slots=5"
      - "-c"
      - "max_wal_senders=5"
    volumes:
      - ./postgres/init.sql:/docker-entrypoint-initdb.d/init.sql

  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  broker:
    image: confluentinc/cp-kafka:7.5.0
    depends_on: [zookeeper]
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:9093,EXTERNAL://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://broker:9093,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    depends_on: [broker]
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: broker:9093

  # Kafka Connect com plugin Debezium pré-instalado
  kafka-connect:
    image: debezium/connect:2.4
    depends_on: [broker, schema-registry, postgres]
    ports:
      - "8083:8083"    # REST API do Kafka Connect
    environment:
      BOOTSTRAP_SERVERS: broker:9093
      GROUP_ID: debezium-connect-group
      CONFIG_STORAGE_TOPIC: debezium_configs
      OFFSET_STORAGE_TOPIC: debezium_offsets
      STATUS_STORAGE_TOPIC: debezium_statuses
      KEY_CONVERTER: io.confluent.connect.avro.AvroConverter
      VALUE_CONVERTER: io.confluent.connect.avro.AvroConverter
      KEY_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081
      VALUE_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081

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

## 🐘 PostgreSQL — Setup para CDC

### `postgres/init.sql`

```sql
-- ─────────────────────────────────────────────
-- Configuração do PostgreSQL para CDC com Debezium
-- ─────────────────────────────────────────────

-- Cria usuário dedicado para replicação (princípio do menor privilégio)
-- Nunca use o usuário da aplicação para replicação
CREATE USER debezium WITH REPLICATION LOGIN PASSWORD 'debezium_pass';

-- REPLICA IDENTITY FULL: inclui o estado BEFORE em updates e deletes
-- Por padrão, PostgreSQL só inclui colunas da PK no BEFORE.
-- FULL garante que o evento CDC tenha o registro completo antes da mudança.
ALTER TABLE orders SET (replica_identity = FULL);
ALTER TABLE customers SET (replica_identity = FULL);

-- Permissão de leitura para o usuário Debezium
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;

-- ─────────────────────────────────────────────
-- Tabelas de exemplo
-- ─────────────────────────────────────────────
CREATE TABLE orders (
    order_id    VARCHAR(50)    PRIMARY KEY,
    customer_id VARCHAR(50)    NOT NULL,
    total       DECIMAL(12, 2) NOT NULL,
    status      VARCHAR(20)    NOT NULL DEFAULT 'pending',
    created_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE TABLE customers (
    customer_id VARCHAR(50)  PRIMARY KEY,
    name        VARCHAR(200) NOT NULL,
    email       VARCHAR(200) UNIQUE NOT NULL,
    segment     VARCHAR(50),
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ─────────────────────────────────────────────
-- Trigger para atualizar updated_at automaticamente
-- Sem isso, updated_at pode ficar desatualizado se a aplicação esquecer
-- ─────────────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER orders_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

CREATE TRIGGER customers_updated_at
    BEFORE UPDATE ON customers
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();
```

---

## ⚙️ Configuração do Conector Debezium

### `connectors/postgres-source.json`

```json
{
  "name": "postgres-orders-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",

    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "debezium_pass",
    "database.dbname": "appdb",
    "database.server.name": "postgres",

    "table.include.list": "public.orders,public.customers",

    "snapshot.mode": "initial",

    "topic.prefix": "postgres",

    "key.converter": "io.confluent.connect.avro.AvroConverter",
    "key.converter.schema.registry.url": "http://schema-registry:8081",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081",

    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.add.fields": "op,table,source.ts_ms",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.drop.tombstones": "false",

    "heartbeat.interval.ms": "10000",
    "slot.name": "debezium_orders_slot",

    "errors.tolerance": "all",
    "errors.deadletterqueue.topic.name": "dlq.postgres.orders",
    "errors.deadletterqueue.context.headers.enable": "true"
  }
}
```

### Registrar o conector via REST API

```bash
# Sobe a stack
docker-compose up -d

# Aguarda o Kafka Connect inicializar (~30s)
sleep 30

# Registra o conector Debezium
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connectors/postgres-source.json

# Verifica o status do conector
curl http://localhost:8083/connectors/postgres-orders-connector/status | jq .

# Lista todos os connectors ativos
curl http://localhost:8083/connectors | jq .
```

---

## 🐍 Consumer CDC — Processando eventos de mudança

### `python/cdc_consumer.py`

```python
import json
import logging
from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
from dataclasses import dataclass
from typing import Optional


logger = logging.getLogger(__name__)


@dataclass
class CDCEvent:
    """Representa um evento CDC normalizado após o unwrap do Debezium."""
    operation: str          # c=insert, u=update, d=delete, r=snapshot
    table: str
    record: dict            # estado atual do registro (after)
    source_timestamp_ms: int

    @property
    def is_delete(self) -> bool:
        return self.operation == "d"

    @property
    def is_upsert(self) -> bool:
        return self.operation in ("c", "u", "r")


class CDCEventProcessor:
    """
    Processa eventos CDC do Debezium e aplica as mudanças no destino.

    O padrão de processamento CDC é diferente do batch:
    você não processa "todos os pedidos de hoje", mas sim
    "esta mudança específica neste registro neste momento".
    A semântica de operação (insert/update/delete) é parte do dado.
    """

    def __init__(self, bootstrap_servers: str, schema_registry_url: str):
        sr_client = SchemaRegistryClient({"url": schema_registry_url})
        self.deserializer = AvroDeserializer(sr_client)

        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": "cdc-processor-analytics",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })

    def _parse_event(self, raw_value: bytes, topic: str) -> Optional[CDCEvent]:
        """Deserializa e normaliza o evento Debezium."""
        try:
            data = self.deserializer(
                raw_value,
                SerializationContext(topic, MessageField.VALUE)
            )

            # ExtractNewRecordState adiciona __op, __table, __source_ts_ms
            operation = data.pop("__op", "r")
            table = data.pop("__table", topic)
            ts_ms = data.pop("__source_ts_ms", 0)

            # Eventos de delete têm o registro com __deleted=true
            if data.get("__deleted") == "true":
                operation = "d"

            return CDCEvent(
                operation=operation,
                table=table,
                record=data,
                source_timestamp_ms=int(ts_ms),
            )
        except Exception as e:
            logger.error(f"Failed to parse CDC event: {e}")
            return None

    def _handle_orders_event(self, event: CDCEvent) -> None:
        """
        Aplica um evento CDC da tabela orders no destino.

        Em produção, aqui você:
        - Upserta no Data Warehouse (Snowflake MERGE, Redshift UPSERT)
        - Atualiza um índice de search (Elasticsearch)
        - Invalida cache
        - Dispara notificações
        """
        if event.is_upsert:
            logger.info(
                "Upserting order",
                extra={
                    "order_id": event.record.get("order_id"),
                    "status":   event.record.get("status"),
                    "op":       event.operation,
                }
            )
            # Ex: warehouse.upsert("orders", event.record, key="order_id")

        elif event.is_delete:
            logger.info(
                "Soft-deleting order",
                extra={"order_id": event.record.get("order_id")}
            )
            # Em analytics, raramente deletamos — marcamos como deleted
            # Ex: warehouse.soft_delete("orders", event.record.get("order_id"))

    def run(self, topics: list[str]) -> None:
        """Loop principal de consumo CDC."""
        self.consumer.subscribe(topics)

        logger.info("CDC processor started", extra={"topics": topics})

        running = True
        while running:
            try:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    logger.error(f"Consumer error: {msg.error()}")
                    continue

                event = self._parse_event(msg.value(), msg.topic())

                if event is None:
                    continue

                # Roteamento por tabela
                handlers = {
                    "orders":    self._handle_orders_event,
                    # "customers": self._handle_customers_event,
                }

                handler = handlers.get(event.table)
                if handler:
                    handler(event)
                else:
                    logger.warning(f"No handler for table: {event.table}")

                # Commit após processar com sucesso
                self.consumer.commit(asynchronous=False)

            except KeyboardInterrupt:
                running = False

        self.consumer.close()


# ─────────────────────────────────────────────
# Uso
# ─────────────────────────────────────────────
if __name__ == "__main__":
    processor = CDCEventProcessor(
        bootstrap_servers="localhost:9092",
        schema_registry_url="http://localhost:8081",
    )

    processor.run(topics=["postgres.public.orders", "postgres.public.customers"])
```

---

## ✅ Checklist de Produção

- [ ] `wal_level=logical` configurado no PostgreSQL
- [ ] `REPLICA IDENTITY FULL` em todas as tabelas monitoradas (inclui estado BEFORE em updates)
- [ ] Usuário dedicado para replicação com permissões mínimas
- [ ] Replication slot monitorado — lag acumulado pode lotar o disco
- [ ] Dead Letter Queue configurada para eventos que falham na deserialização
- [ ] `heartbeat.interval.ms` configurado para manter o slot ativo em períodos de baixo tráfego
- [ ] Snapshot mode definido explicitamente (`initial`, `schema_only` ou `never`)
- [ ] Consumer group separado por caso de uso (analytics, search, notifications)
- [ ] Alerta configurado se consumer lag ultrapassar threshold

---

## 🔗 Próximo Submódulo

→ [Flink Streaming](../flink-streaming/) — Processamento stateful, janelas de tempo e exactly-once semantics
