# 🧊 Apache Iceberg Basics

Apache Iceberg: o table format que resolve os problemas que o Parquet não resolve. Hidden partitioning, partition evolution, row-level deletes e query federation entre múltiplas engines.

---

## 📐 Arquitetura Interna

```mermaid
flowchart TD
    subgraph ICEBERG["🗄️ Tabela Iceberg — s3://lake/silver/orders/"]
        direction TB

        subgraph CATALOG["📋 Catalog (Glue / Hive / REST)"]
            CAT["Ponteiro para o\ncurrent metadata pointer"]
        end

        subgraph METADATA["📄 Metadata Layer"]
            M1["metadata/v1.metadata.json\n(schema, partitioning, snapshots)"]
            M2["metadata/v2.metadata.json\n(após write)"]
            M3["metadata/v3.metadata.json\n(após compaction)"]
        end

        subgraph MANIFESTS["📋 Manifest Layer"]
            ML["manifest-list-snap-001.avro\n(lista de manifests do snapshot)"]
            MF1["manifest-001.avro\n(arquivos da partição 2024-01)"]
            MF2["manifest-002.avro\n(arquivos da partição 2024-02)"]
            MF3["delete-manifest-001.avro\n(delete files — MoR)"]
        end

        subgraph DATA["📦 Data Files"]
            D1["data/year=2024/month=01/\npart-001.parquet"]
            D2["data/year=2024/month=02/\npart-002.parquet"]
            D3["deletes/\ndelete-001.parquet\n(posição das linhas deletadas)"]
        end

        CAT --> M2
        M2 --> ML
        ML --> MF1 & MF2 & MF3
        MF1 --> D1
        MF2 --> D2
        MF3 --> D3
    end

    style D3 fill:#4a0000,color:#fff
    style MF3 fill:#4a0000,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Por que Iceberg existe se Delta Lake já resolve?

O Delta Lake resolve bem o problema dentro do ecossistema Databricks/Spark. Mas tem uma limitação arquitetural: o formato do transaction log é proprietário do Delta. Quando você precisa que Athena, Hive, Trino, Spark e Flink acessem a mesma tabela de forma consistente, cada engine precisa entender o log — e nem todas entendem Delta nativamente.

Iceberg foi projetado como um **formato aberto e agnóstico de engine**. A spec é pública, implementada por Spark, Flink, Trino, Athena, DuckDB, Hive e outros. Qualquer engine que implemente a spec pode ler e escrever na mesma tabela Iceberg com garantias ACID.

Netflix criou o Iceberg para resolver exatamente esse problema em 2018, quando precisava que equipes usando Hive, Presto e Spark trabalhassem no mesmo data lake sem pisarem no pé umas das outras.

### Hidden Partitioning — o maior diferencial do Iceberg

No Hive/Parquet tradicional e no Delta, o particionamento é explícito: você cria colunas de partição (`year`, `month`, `day`) e as queries precisam filtrá-las explicitamente para obter partition pruning.

O Iceberg introduz **hidden partitioning**: você define a _função_ de particionamento (ex: `months(created_at)`), e o Iceberg aplica automaticamente durante a escrita e remove o filtro de partição das queries. A query `WHERE created_at > '2024-01-01'` automaticamente faz partition pruning sem que o analista saiba que existe uma partição por mês.

Funções disponíveis: `years(col)`, `months(col)`, `days(col)`, `hours(col)`, `bucket(N, col)`, `truncate(N, col)`.

### Partition Evolution — sem reescrita de dados

Se você criou uma tabela com particionamento mensal e depois descobriu que precisa diário para melhorar performance, em Delta/Hive você teria que reescrever toda a tabela. Em Iceberg, você simplesmente evolui o particionamento:

```sql
ALTER TABLE orders SET IDENTIFIER FIELDS order_id;
ALTER TABLE orders REPLACE PARTITION FIELD months(created_at)
    WITH days(created_at) AS created_day;
```

Novos dados são escritos com a nova partição. Dados antigos permanecem com a partição antiga. O Iceberg gerencia ambos transparentemente — queries funcionam sobre a tabela inteira sem o consumidor saber que existe uma mudança de particionamento no meio do histórico.

### Copy-on-Write vs Merge-on-Read — a escolha por operação

Iceberg suporta ambos os modelos, configuráveis por operação:

**Copy-on-Write (padrão):** UPDATE e DELETE reescrevem o arquivo Parquet inteiro. Leituras são rápidas porque não há overhead de mesclar deletes. Bom para tabelas com baixa frequência de atualização.

**Merge-on-Read:** UPDATE e DELETE escrevem "delete files" separados sem tocar nos dados originais. Escritas são extremamente rápidas (apenas o delete file é escrito). Leituras são mais lentas porque precisam mesclar os delete files. Bom para tabelas com alta frequência de atualização (CDC, streaming).

Em produção, você configura MoR para a camada de ingestão e agenda um `REWRITE DATA FILES` periódico para compactar e converter para CoW — o melhor dos dois mundos.

### Row Lineage e Snapshot Isolation

Cada snapshot Iceberg é imutável. Quando você escreve dados, um novo snapshot é criado apontando para os novos arquivos. Leitores que começaram uma query antes da escrita continuam vendo o snapshot antigo — **snapshot isolation** sem locks.

Isso significa que é seguro executar compactações (`REWRITE DATA FILES`) enquanto queries de produção estão rodando: a compactação cria um novo snapshot, e queries em andamento continuam lendo o snapshot anterior até terminarem.

---

## 📁 Estrutura de Arquivos

```
iceberg-basics/
├── README.md
├── docker-compose.yml           # Spark + Iceberg REST Catalog + MinIO
├── scripts/
│   ├── 01_create_tables.py      # DDL com hidden partitioning
│   ├── 02_partition_evolution.py # Evolução de particionamento
│   ├── 03_row_level_ops.py      # DELETE e UPDATE com MoR
│   ├── 04_time_travel.py        # Snapshots e rollback
│   └── 05_maintenance.py        # Compactação e expiração de snapshots
```

---

## 🐳 docker-compose.yml — Iceberg REST Catalog Local

```yaml
version: '3.8'

services:
  minio:
    image: minio/minio:latest
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    command: server /data --console-address ":9001"

  minio-setup:
    image: minio/mc:latest
    depends_on: [minio]
    entrypoint: >
      /bin/sh -c "
        sleep 5;
        mc alias set local http://minio:9000 minioadmin minioadmin;
        mc mb local/iceberg-warehouse --ignore-existing;
      "

  # Iceberg REST Catalog: catálogo centralizado com API REST
  # Alternativas: Glue Catalog (AWS), Hive Metastore, Nessie
  iceberg-rest:
    image: tabulario/iceberg-rest:latest
    depends_on: [minio]
    ports:
      - "8181:8181"
    environment:
      AWS_ACCESS_KEY_ID: minioadmin
      AWS_SECRET_ACCESS_KEY: minioadmin
      AWS_REGION: us-east-1
      CATALOG_WAREHOUSE: s3://iceberg-warehouse/
      CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
      CATALOG_S3_ENDPOINT: http://minio:9000
      CATALOG_S3_PATH__STYLE__ACCESS: "true"

  spark:
    image: apache/spark:3.5-python3
    depends_on: [iceberg-rest, minio]
    ports:
      - "4040:4040"
    environment:
      AWS_ACCESS_KEY_ID: minioadmin
      AWS_SECRET_ACCESS_KEY: minioadmin
      AWS_REGION: us-east-1
    volumes:
      - ./scripts:/scripts
```

---

## 🐍 Código — Iceberg com PySpark

### `scripts/01_create_tables.py` — Hidden Partitioning

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_spark_with_iceberg() -> SparkSession:
    """SparkSession configurada com Iceberg REST Catalog e MinIO."""
    return (
        SparkSession.builder
        .appName("Iceberg-Basics")
        # ── Iceberg Extensions ──
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "rest")
        .config("spark.sql.catalog.iceberg.uri", "http://localhost:8181")
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.warehouse", "s3://iceberg-warehouse/")
        .config("spark.sql.catalog.iceberg.s3.endpoint", "http://localhost:9000")
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .getOrCreate()
    )


def create_orders_with_hidden_partitioning(spark: SparkSession) -> None:
    """
    Cria tabela com hidden partitioning por mês em created_at.

    O analista que faz query na tabela não precisa saber que existe
    particionamento — o Iceberg aplica automaticamente o partition pruning
    quando há filtros em created_at.

    Sem hidden partitioning (Hive/Delta):
      WHERE year = 2024 AND month = 1   → partition pruning ✅
      WHERE created_at >= '2024-01-01'  → full scan ❌

    Com hidden partitioning (Iceberg):
      WHERE created_at >= '2024-01-01'  → partition pruning ✅ (automático)
    """
    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.silver.orders (
            order_id    STRING      NOT NULL,
            customer_id STRING      NOT NULL,
            total       DECIMAL(12,2) NOT NULL,
            status      STRING      NOT NULL,
            created_at  TIMESTAMP   NOT NULL,
            updated_at  TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (months(created_at))
        TBLPROPERTIES (
            'write.format.default'          = 'parquet',
            'write.parquet.compression-codec' = 'snappy',

            -- MoR para UPDATE e DELETE: escritas rápidas, leituras com overhead
            -- Ideal para camadas de ingestão com CDC
            'write.update.mode'  = 'merge-on-read',
            'write.delete.mode'  = 'merge-on-read',
            'write.merge.mode'   = 'merge-on-read',

            -- Snapshot expiration: mantém 30 dias de história
            'history.expire.min-snapshots-to-keep' = '5',
            'history.expire.max-snapshot-age-ms'   = '2592000000'
        )
    """)

    print("✅ Tabela iceberg.silver.orders criada com hidden partitioning por mês")


def demonstrate_hidden_partitioning_benefit(spark: SparkSession) -> None:
    """
    Demonstra que o Iceberg aplica partition pruning automaticamente
    sem que a query precise referenciar as colunas de partição.
    """
    # Insere dados de teste em meses diferentes
    spark.sql("""
        INSERT INTO iceberg.silver.orders VALUES
        ('ORD-001', 'CUST-1', 150.00, 'delivered', TIMESTAMP '2024-01-15 10:00:00', NULL),
        ('ORD-002', 'CUST-2', 299.90, 'delivered', TIMESTAMP '2024-02-20 14:00:00', NULL),
        ('ORD-003', 'CUST-3',  89.99, 'pending',   TIMESTAMP '2024-03-10 09:00:00', NULL)
    """)

    print("🔍 Query com filtro em created_at (Iceberg aplica partition pruning automático):")
    result = spark.sql("""
        SELECT order_id, total, status, created_at
        FROM iceberg.silver.orders
        WHERE created_at >= TIMESTAMP '2024-02-01'
        -- Iceberg converte este filtro em: months(created_at) >= 2024-02
        -- e pula a partição de janeiro automaticamente
    """)
    result.show()

    # Verifica o plano de execução — deve mostrar partition pruning
    print("\n📋 Plano de execução (procure por 'PartitionedScan' com filtro aplicado):")
    result.explain(extended=True)
```

### `scripts/02_partition_evolution.py` — Evolução sem reescrita

```python
from pyspark.sql import SparkSession


def evolve_partition_monthly_to_daily(spark: SparkSession) -> None:
    """
    Evolui o particionamento de mensal para diário SEM reescrever dados existentes.

    Dados antigos: permanecem particionados por mês
    Dados novos: serão particionados por dia
    Queries: funcionam sobre toda a tabela transparentemente

    Impossível em Delta/Hive sem reescrever a tabela inteira.
    """
    print("📋 Particionamento atual:")
    spark.sql("DESCRIBE EXTENDED iceberg.silver.orders").filter("col_name = 'Partition Provider'").show()

    # Adiciona partição diária para novos dados
    # Dados existentes NÃO são reescritos
    spark.sql("""
        ALTER TABLE iceberg.silver.orders
        ADD PARTITION FIELD days(created_at) AS created_day
    """)

    print("✅ Particionamento evoluído: mensal → mensal + diário")
    print("   Dados novos serão escritos com granularidade diária")
    print("   Dados antigos continuam acessíveis com partição mensal")


def evolve_partition_replace(spark: SparkSession) -> None:
    """
    Substitui completamente o particionamento.
    Novos dados usam apenas partição diária.
    Dados antigos permanecem com partição mensal — sem reescrita.
    """
    spark.sql("""
        ALTER TABLE iceberg.silver.orders
        REPLACE PARTITION FIELD months(created_at)
        WITH days(created_at) AS created_day
    """)

    print("✅ Particionamento substituído: mensal → diário")
```

### `scripts/03_row_level_ops.py` — DELETE e UPDATE com Merge-on-Read

```python
from pyspark.sql import SparkSession


def demonstrate_row_level_delete(spark: SparkSession) -> None:
    """
    DELETE com Merge-on-Read: não reescreve o arquivo Parquet.
    Cria um 'delete file' separado com as posições das linhas deletadas.

    Vantagem: DELETE de 1 registro em arquivo de 1M rows é instantâneo.
    Custo: reads ficam marginalmente mais lentos até a próxima compactação.
    """
    count_before = spark.sql("SELECT COUNT(*) FROM iceberg.silver.orders").collect()[0][0]

    spark.sql("""
        DELETE FROM iceberg.silver.orders
        WHERE status = 'cancelled'
          AND created_at < TIMESTAMP '2024-01-01'
    """)

    count_after = spark.sql("SELECT COUNT(*) FROM iceberg.silver.orders").collect()[0][0]

    print(f"✅ DELETE concluído")
    print(f"   Antes: {count_before:,} registros")
    print(f"   Depois: {count_after:,} registros")
    print(f"   Deletados: {count_before - count_after:,}")
    print(f"   Nota: arquivos Parquet originais NÃO foram modificados")
    print(f"   Delete files criados em: s3://iceberg-warehouse/silver/orders/data/")


def demonstrate_row_level_update(spark: SparkSession) -> None:
    """
    UPDATE com Merge-on-Read: extremamente eficiente para atualizações
    frequentes como status de pedidos.
    """
    spark.sql("""
        UPDATE iceberg.silver.orders
        SET status = 'delivered',
            updated_at = current_timestamp()
        WHERE status = 'processing'
          AND created_at < current_timestamp() - INTERVAL 7 DAYS
    """)

    print("✅ UPDATE concluído — delete files criados para rows atualizadas")


def inspect_delete_files(spark: SparkSession) -> None:
    """Mostra os delete files criados pelo Iceberg."""
    spark.sql("""
        SELECT file_path, file_format, record_count, content
        FROM iceberg.silver.orders.files
        WHERE content != 0  -- 0=data, 1=position deletes, 2=equality deletes
    """).show(truncate=False)
```

### `scripts/04_time_travel.py` — Snapshots e auditoria

```python
from pyspark.sql import SparkSession


def inspect_snapshots(spark: SparkSession) -> None:
    """Lista todos os snapshots da tabela com operação e timestamp."""
    spark.sql("""
        SELECT
            snapshot_id,
            committed_at,
            operation,
            summary['total-records']    AS total_records,
            summary['added-records']    AS added_records,
            summary['deleted-records']  AS deleted_records
        FROM iceberg.silver.orders.snapshots
        ORDER BY committed_at DESC
    """).show(truncate=False)


def query_historical_snapshot(spark: SparkSession) -> None:
    """
    Iceberg suporta time travel por snapshot_id ou timestamp —
    sem depender de versões numéricas como no Delta.
    """
    # Por timestamp
    print("📅 Estado da tabela em 2024-01-15:")
    spark.sql("""
        SELECT COUNT(*), SUM(total)
        FROM iceberg.silver.orders
        TIMESTAMP AS OF '2024-01-15 12:00:00'
    """).show()

    # Por snapshot_id (mais preciso — não depende de timestamp exato)
    snapshots = spark.sql("""
        SELECT snapshot_id, committed_at, operation
        FROM iceberg.silver.orders.snapshots
        ORDER BY committed_at
        LIMIT 1
    """).collect()

    if snapshots:
        first_snapshot = snapshots[0]["snapshot_id"]
        print(f"\n📸 Estado no primeiro snapshot ({first_snapshot}):")
        spark.sql(f"""
            SELECT COUNT(*) AS total_records
            FROM iceberg.silver.orders
            VERSION AS OF {first_snapshot}
        """).show()


def rollback_to_snapshot(spark: SparkSession, snapshot_id: int) -> None:
    """
    Rollback para um snapshot anterior — desfaz operações erradas
    sem reescrever dados. O Iceberg simplesmente move o ponteiro
    de "current snapshot" para o snapshot alvo.
    """
    spark.sql(f"""
        CALL iceberg.system.rollback_to_snapshot(
            'silver.orders',
            {snapshot_id}
        )
    """)

    print(f"✅ Rollback para snapshot {snapshot_id} concluído")
    print("   Dados não foram reescritos — apenas o ponteiro do catálogo foi atualizado")
```

### `scripts/05_maintenance.py` — Compactação e limpeza

```python
from pyspark.sql import SparkSession


def rewrite_data_files(spark: SparkSession, target_file_size_mb: int = 128) -> None:
    """
    Compacta small files e converte delete files para CoW.

    Após muitos MoR writes (UPDATEs, DELETEs), a tabela acumula
    delete files que degradam a performance de leitura.
    REWRITE DATA FILES compacta tudo em arquivos Parquet limpos.

    Agende periodicamente: diário para tabelas com CDC intenso,
    semanal para tabelas com atualizações moderadas.
    """
    spark.sql(f"""
        CALL iceberg.system.rewrite_data_files(
            table => 'silver.orders',
            strategy => 'binpack',
            options => map(
                'target-file-size-bytes', '{target_file_size_mb * 1024 * 1024}',
                'min-input-files', '5'  -- compacta somente partições com ≥ 5 arquivos
            )
        )
    """).show()


def expire_snapshots(spark: SparkSession, retain_last_n: int = 5) -> None:
    """
    Remove snapshots antigos para liberar espaço em disco.
    Apenas snapshots mais antigos que o mais recente - retain_last_n são removidos.
    Time travel para snapshots expirados deixará de funcionar.
    """
    from datetime import datetime, timedelta

    # Mantém snapshots dos últimos 7 dias ou os últimos N, o que for maior
    older_than = datetime.now() - timedelta(days=7)

    spark.sql(f"""
        CALL iceberg.system.expire_snapshots(
            table => 'silver.orders',
            older_than => TIMESTAMP '{older_than.isoformat()}',
            retain_last => {retain_last_n}
        )
    """).show()


def rewrite_manifests(spark: SparkSession) -> None:
    """
    Reescreve manifest files para acelerar o planejamento de queries.
    Manifests fragmentados (muitos arquivos pequenos) aumentam o tempo
    de abertura de queries — especialmente em tabelas com muitas partições.
    """
    spark.sql("""
        CALL iceberg.system.rewrite_manifests('silver.orders')
    """).show()
```

---

## 🆚 Quando usar Iceberg vs Delta Lake

**Use Iceberg quando:**
- Múltiplas engines precisam ler/escrever (Athena + Spark + Trino + Flink)
- Você usa AWS Glue Catalog como catálogo central
- Alta frequência de updates/deletes (MoR nativo é mais eficiente)
- Você precisa de partition evolution sem reescrever dados
- O time de analytics usa Athena e o time de engenharia usa Spark

**Use Delta Lake quando:**
- A stack é predominantemente Databricks ou Spark
- Você quer o menor overhead de operação e melhor tooling integrado
- O time já conhece Delta e não há necessidade de multi-engine
- Você usa Databricks Unity Catalog

---

## ✅ Checklist de Produção

- [ ] Hidden partitioning configurado com a função adequada ao padrão de query
- [ ] `write.update.mode = merge-on-read` para tabelas com CDC intenso
- [ ] `REWRITE DATA FILES` agendado para compactar delete files periodicamente
- [ ] `EXPIRE SNAPSHOTS` configurado com retenção alinhada ao SLA de auditoria
- [ ] `REWRITE MANIFESTS` após cargas grandes para acelerar planejamento de queries
- [ ] Catálogo escolhido e configurado (Glue, REST, Hive, Nessie)
- [ ] Snapshot isolation validado: queries concorrentes não bloqueiam compactação

---

## 🔗 Próximo Módulo

→ [03 — Data Transformation & Processing](../../../03-data-transformation/) — dbt, Spark Transformations e SQL Patterns
