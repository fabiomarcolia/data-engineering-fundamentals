# 📊 BigQuery Basics

Fundamentos do Google BigQuery: arquitetura serverless, particionamento, clustering, controle de custos e boas práticas de modelagem para análises em escala de petabytes.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Sources"]
        A1["Google Cloud Storage\n(CSV, Parquet, Avro)"]
        A2["Cloud Pub/Sub\n(streaming)"]
        A3["Databases\n(via Dataflow / Airbyte)"]
        A4["Google Sheets\n(External Table)"]
    end

    subgraph BQ["☁️ BigQuery"]
        direction TB
        subgraph STORAGE["Columnar Storage (Capacitor)"]
            S1["Dataset: raw"]
            S2["Dataset: staging"]
            S3["Dataset: analytics"]
        end

        subgraph ENGINE["Dremel Query Engine"]
            E1["Slot Pool\n(unidades de compute)"]
            E2["Query Optimizer\n(partitioning + clustering pruning)"]
        end

        subgraph FEATURES["Features"]
            F1["Partitioned Tables\n(ingestão, data, range)"]
            F2["Clustered Tables\n(sort físico por coluna)"]
            F3["Materialized Views\n(pré-computação incremental)"]
            F4["BI Engine\n(cache in-memory para BI)"]
        end

        STORAGE --> ENGINE
        ENGINE --> FEATURES
    end

    subgraph CONSUMERS["📊 Consumers"]
        C1["Looker / Looker Studio"]
        C2["dbt (dbt-bigquery)"]
        C3["Python / Pandas\n(BigQuery Storage API)"]
        C4["Vertex AI / ML"]
    end

    SOURCES -->|"LOAD / Streaming Insert\n/ External Table"| BQ
    BQ --> CONSUMERS

    style S3 fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### BigQuery não é um banco de dados — é uma engine de análise

A distinção importa para tomar boas decisões. BigQuery é otimizado para leituras analíticas sobre grandes volumes de dados, não para transações OLTP. Ele não tem índices tradicionais, não tem conexões persistentes e não foi feito para queries que retornam milhões de linhas para uma aplicação.

O modelo de execução é **serverless e MPP**: quando você executa uma query, o BigQuery aloca automaticamente centenas ou milhares de workers (slots) para processar os dados em paralelo. Você não provisiona nada — só paga pelo que usa (ou por slots reservados em produção).

O armazenamento usa o formato colunar **Capacitor**, derivado do Dremel do Google. Colunas são armazenadas e comprimidas separadamente, o que significa que uma query `SELECT total FROM orders` lê apenas a coluna `total`, independentemente de quantas colunas a tabela tem. Em tabelas com 100 colunas e bilhões de linhas, isso reduz o scan em 99%.

### Particionamento — a decisão de design mais importante

Particionamento no BigQuery funciona de forma diferente do Hive/S3: é uma propriedade da tabela, não do diretório. O BigQuery mantém metadados de partição e aplica pruning automaticamente em queries com filtros na coluna de partição.

Três tipos de particionamento:

**Por Ingestão de Tempo (`_PARTITIONTIME`):** automático, sem configuração. Cada dado inserido é assignado à partição do dia de inserção. Útil quando o dado chega e é consultado pela data de chegada.

**Por coluna de Data/Timestamp:** você define qual coluna particiona a tabela. Mais flexível — permite particionar pela data do evento, não da ingestão.

**Por Range de Inteiros:** para tabelas particionadas por ID numérico ou intervalo de valores.

A regra de ouro: **sempre filtre pela coluna de partição em queries de produção**. Sem o filtro, o BigQuery escaneia todas as partições — o custo pode ser 100x maior.

### Clustering — o "índice" do BigQuery

Clustering organiza fisicamente os blocos de dados dentro de cada partição pela ordem das colunas especificadas. Uma query com `WHERE customer_segment = 'VIP'` em uma tabela clusterizada por `customer_segment` pula blocos inteiros sem lê-los.

Diferente de particionamento, clustering é transparente: você pode adicionar ou mudar colunas de cluster sem reescrever dados — o BigQuery reorganiza automaticamente em background. E clustering não cria custos de "particionar errado" (sem limite de partições como o limite de 4000 do particionamento).

**Regra:** use particionamento pela coluna de filtro mais amplo (geralmente data), e clustering pelas colunas de filtro mais específicas (customer_id, product_category, status).

### Modelo de Custos — como não ter surpresas na fatura

BigQuery tem dois modelos:

**On-demand (padrão):** $6.25 por TB escaneado. Cada query você paga pelo volume de dados lidos. Particionamento e clustering reduzem diretamente o custo.

**Capacity (slots reservados):** você compra N slots por hora/mês. Melhor para cargas previsíveis em produção — custo fixo, sem surpresas.

Práticas que reduzem custo on-demand:
- Sempre filtrar pela coluna de partição
- Selecionar apenas colunas necessárias (evite `SELECT *`)
- Usar materialized views para queries repetidas
- Usar `CREATE TABLE ... AS SELECT` em vez de ler e escrever via aplicação
- Checar o estimado de bytes no canto superior direito do console antes de rodar

---

## 📁 Estrutura de Arquivos

```
bigquery-basics/
├── README.md
├── terraform/
│   ├── datasets.tf              # Datasets e permissões
│   └── tables.tf                # Tabelas com partição e cluster
├── sql/
│   ├── 01_create_tables.sql     # DDL com particionamento e clustering
│   ├── 02_load_data.sql         # LOAD e INSERT patterns
│   ├── 03_query_optimization.sql # Queries otimizadas com partition pruning
│   ├── 04_materialized_views.sql # Materialized views incrementais
│   └── 05_cost_control.sql      # Information schema para controle de custos
└── python/
    └── bigquery_client.py       # Client Python com boas práticas
```

---

## 🏗️ Terraform — Datasets e Tabelas

### `terraform/datasets.tf`

```hcl
# ─────────────────────────────────────────────
# Dataset: camada raw (dados brutos do Airbyte/Fivetran)
# ─────────────────────────────────────────────
resource "google_bigquery_dataset" "raw" {
  dataset_id  = "raw"
  project     = var.project_id
  location    = var.region  # us-central1, southamerica-east1, etc.
  description = "Dados brutos ingeridos por conectores. Não modificar manualmente."

  # Expiração padrão de tabelas neste dataset: 90 dias
  # Evita acúmulo de tabelas temporárias esquecidas
  default_table_expiration_ms = 7776000000  # 90 dias

  # Acesso: apenas pipelines de ingestão escrevem
  access {
    role          = "WRITER"
    user_by_email = google_service_account.ingestion_pipeline.email
  }

  access {
    role          = "READER"
    special_group = "projectReaders"  # todos do projeto leem
  }

  labels = {
    environment = var.environment
    layer       = "raw"
  }
}

resource "google_bigquery_dataset" "analytics" {
  dataset_id  = "analytics"
  project     = var.project_id
  location    = var.region
  description = "Tabelas de analytics modeladas pelo dbt. Consumo por BI tools."

  labels = {
    environment = var.environment
    layer       = "gold"
  }
}
```

### `terraform/tables.tf`

```hcl
# ─────────────────────────────────────────────
# Tabela de fatos: orders
# Particionada por data do pedido, clusterizada pelas colunas mais filtradas
# ─────────────────────────────────────────────
resource "google_bigquery_table" "fact_orders" {
  dataset_id = google_bigquery_dataset.analytics.dataset_id
  table_id   = "fact_orders"
  project    = var.project_id

  description = "Tabela de fatos de pedidos. Uma linha por pedido."

  # Particionamento por coluna de data
  time_partitioning {
    type          = "DAY"
    field         = "created_date"
    # Exige filtro de partição em queries — retorna erro sem ele
    require_partition_filter = true
    # Partições sem acesso por 365 dias migram para long-term storage (50% mais barato)
    expiration_ms = null  # sem expiração automática
  }

  # Clustering: até 4 colunas, em ordem de seletividade decrescente
  clustering = ["customer_segment", "order_status", "product_category"]

  schema = jsonencode([
    { name = "order_id",          type = "STRING",    mode = "REQUIRED", description = "Identificador único do pedido" },
    { name = "customer_id",       type = "STRING",    mode = "REQUIRED" },
    { name = "customer_segment",  type = "STRING",    mode = "NULLABLE", description = "VIP, High Value, Mid Value, Low Value" },
    { name = "product_category",  type = "STRING",    mode = "NULLABLE" },
    { name = "order_total_brl",   type = "NUMERIC",   mode = "REQUIRED" },
    { name = "order_status",      type = "STRING",    mode = "REQUIRED" },
    { name = "created_date",      type = "DATE",      mode = "REQUIRED", description = "Coluna de partição" },
    { name = "created_at",        type = "TIMESTAMP", mode = "REQUIRED" },
  ])

  labels = {
    managed_by = "terraform"
    layer      = "gold"
  }
}
```

---

## 🗃️ SQL — DDL, Queries e Otimizações

### `sql/01_create_tables.sql`

```sql
-- ─────────────────────────────────────────────
-- Tabela particionada por data + clusterizada
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS `project.analytics.fact_orders`
(
  order_id         STRING    NOT NULL OPTIONS(description="Identificador único do pedido"),
  customer_id      STRING    NOT NULL,
  customer_segment STRING,
  product_category STRING,
  order_total_brl  NUMERIC   NOT NULL,
  order_status     STRING    NOT NULL,
  created_date     DATE      NOT NULL OPTIONS(description="Coluna de partição — sempre filtre por ela"),
  created_at       TIMESTAMP NOT NULL
)
PARTITION BY created_date
CLUSTER BY customer_segment, order_status
OPTIONS (
  description        = "Fatos de pedidos particionados por dia e clusterizados por segmento e status",
  require_partition_filter = TRUE,   -- queries sem filtro de partição retornam erro
  partition_expiration_days = NULL   -- sem expiração automática
);

-- ─────────────────────────────────────────────
-- External Table: aponta para arquivos no GCS
-- Athena equivalente — query diretamente nos arquivos, sem LOAD
-- ─────────────────────────────────────────────
CREATE EXTERNAL TABLE `project.raw.orders_external`
OPTIONS (
  format = 'PARQUET',
  uris   = ['gs://my-data-lake/bronze/orders/*.parquet']
);
```

### `sql/03_query_optimization.sql`

```sql
-- ─────────────────────────────────────────────
-- ✅ Query otimizada: filtra partição + usa colunas seletivas
-- Custo: escaneia apenas os blocos de 'customer_segment = VIP'
-- nas partições do intervalo especificado
-- ─────────────────────────────────────────────
SELECT
  customer_id,
  COUNT(order_id)          AS total_orders,
  SUM(order_total_brl)     AS total_spent_brl,
  AVG(order_total_brl)     AS avg_order_value
FROM `project.analytics.fact_orders`
WHERE created_date BETWEEN '2024-01-01' AND '2024-03-31'  -- partition pruning
  AND customer_segment = 'VIP'                             -- cluster pruning
  AND order_status = 'delivered'
GROUP BY customer_id
ORDER BY total_spent_brl DESC
LIMIT 100;

-- ─────────────────────────────────────────────
-- ❌ Query cara: sem filtro de partição
-- Escaneia 100% dos dados históricos
-- ─────────────────────────────────────────────
-- SELECT * FROM `project.analytics.fact_orders`
-- WHERE customer_segment = 'VIP'
-- (sem filtro de created_date — escaneia tudo)

-- ─────────────────────────────────────────────
-- Estimativa de custo antes de rodar (dry run)
-- Use sempre antes de queries em tabelas grandes
-- ─────────────────────────────────────────────
-- No console BQ: a query mostra "This query will process X MB"
-- Via bq CLI: bq query --dry_run --use_legacy_sql=false "SELECT ..."

-- ─────────────────────────────────────────────
-- Window Functions: running total e ranking
-- ─────────────────────────────────────────────
SELECT
  created_date,
  order_status,
  SUM(order_total_brl) AS daily_revenue,
  SUM(SUM(order_total_brl)) OVER (
    ORDER BY created_date
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS cumulative_revenue,
  RANK() OVER (
    PARTITION BY order_status
    ORDER BY SUM(order_total_brl) DESC
  ) AS revenue_rank_by_status
FROM `project.analytics.fact_orders`
WHERE created_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY created_date, order_status;
```

### `sql/04_materialized_views.sql`

```sql
-- ─────────────────────────────────────────────
-- Materialized View: pré-computa a agregação diária
--
-- BigQuery atualiza automaticamente quando a tabela base muda.
-- Queries que se beneficiam da aggregation são roteadas para a MV
-- automaticamente pelo otimizador — sem mudar a query do analista.
-- ─────────────────────────────────────────────
CREATE MATERIALIZED VIEW `project.analytics.mv_daily_revenue`
PARTITION BY revenue_date
OPTIONS (
  enable_refresh = TRUE,
  refresh_interval_minutes = 60   -- atualiza a cada hora
)
AS
SELECT
  created_date              AS revenue_date,
  customer_segment,
  order_status,
  COUNT(order_id)           AS total_orders,
  SUM(order_total_brl)      AS gross_revenue_brl,
  AVG(order_total_brl)      AS avg_order_value_brl,
  COUNT(DISTINCT customer_id) AS unique_customers
FROM `project.analytics.fact_orders`
GROUP BY 1, 2, 3;

-- ─────────────────────────────────────────────
-- Controle de Custos: Information Schema
-- ─────────────────────────────────────────────
-- Top 10 queries mais caras dos últimos 7 dias
SELECT
  user_email,
  query,
  ROUND(total_bytes_processed / POW(10, 9), 2) AS gb_processed,
  ROUND(total_bytes_processed / POW(10, 12) * 6.25, 4) AS cost_usd,
  creation_time,
  total_slot_ms / 1000 AS slot_seconds
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND job_type = 'QUERY'
  AND state = 'DONE'
  AND error_result IS NULL
ORDER BY total_bytes_processed DESC
LIMIT 10;
```

---

## 🐍 Python — BigQuery Client

### `python/bigquery_client.py`

```python
from google.cloud import bigquery
from google.cloud.bigquery import QueryJobConfig, LoadJobConfig
from google.api_core.exceptions import GoogleAPIError
import pandas as pd
import logging
from typing import Optional


logger = logging.getLogger(__name__)


class BigQueryClient:
    """
    Wrapper do BigQuery Python client com boas práticas:
    - Query com estimativa de custo antes de executar
    - Parametrização de queries (prevenção de SQL injection)
    - Escrita otimizada via Storage Write API
    - Controle de custo por query (bytes limit)
    """

    def __init__(self, project_id: str, location: str = "US"):
        self.client = bigquery.Client(project=project_id)
        self.location = location
        self.project_id = project_id

    def estimate_query_cost(self, query: str) -> dict:
        """
        Estima custo antes de executar — dry run não processa dados.
        Use antes de queries em tabelas grandes para evitar surpresas.
        """
        job_config = QueryJobConfig(dry_run=True, use_query_cache=False)

        try:
            dry_run_job = self.client.query(query, job_config=job_config)
            bytes_processed = dry_run_job.total_bytes_processed
            gb_processed = bytes_processed / 1e9
            cost_usd = gb_processed / 1000 * 6.25  # $6.25 por TB

            return {
                "bytes_processed": bytes_processed,
                "gb_processed":    round(gb_processed, 4),
                "estimated_cost_usd": round(cost_usd, 6),
            }
        except GoogleAPIError as e:
            logger.error(f"Dry run failed: {e}")
            raise

    def query(
        self,
        query: str,
        params: Optional[list] = None,
        max_gb_billed: float = 10.0,
    ) -> pd.DataFrame:
        """
        Executa query com limite de custo e parametrização.

        Args:
            params: lista de ScalarQueryParameter para evitar SQL injection
            max_gb_billed: aborta se o custo estimado ultrapassar este limite
        """
        job_config = QueryJobConfig(
            # Limite de bytes — aborta automaticamente queries muito caras
            maximum_bytes_billed=int(max_gb_billed * 1e9),
            # Usa cache quando possível (mesma query, mesmo resultado)
            use_query_cache=True,
        )

        if params:
            job_config.query_parameters = params

        # Estima custo antes de executar
        estimate = self.estimate_query_cost(query)
        logger.info(
            "Executing query",
            extra={
                "gb_processed": estimate["gb_processed"],
                "estimated_cost_usd": estimate["estimated_cost_usd"],
            }
        )

        if estimate["gb_processed"] > max_gb_billed:
            raise ValueError(
                f"Query abortada: estimativa de {estimate['gb_processed']:.1f} GB "
                f"ultrapassa o limite de {max_gb_billed} GB"
            )

        try:
            query_job = self.client.query(query, job_config=job_config, location=self.location)
            df = query_job.to_dataframe(
                # Storage Read API: muito mais rápido que a API padrão para grandes resultados
                create_bqstorage_client=True,
                dtypes={"order_total_brl": "float64"},
            )

            logger.info(f"Query complete: {len(df):,} rows returned in {query_job.ended - query_job.started}")
            return df

        except GoogleAPIError as e:
            logger.error(f"Query failed: {e}")
            raise

    def load_from_gcs(
        self,
        gcs_uri: str,
        destination_table: str,
        schema: Optional[list] = None,
        write_disposition: str = "WRITE_APPEND",
    ) -> bigquery.LoadJob:
        """
        Carrega dados do GCS para BigQuery via LOAD JOB — muito mais eficiente
        que inserção linha a linha via streaming insert para cargas batch.
        """
        job_config = LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=write_disposition,
            schema=schema,
            # Detecta schema automaticamente se não fornecido
            autodetect=(schema is None),
            # Ignora valores desconhecidos (colunas extras nos arquivos)
            ignore_unknown_values=True,
        )

        load_job = self.client.load_table_from_uri(
            gcs_uri,
            destination_table,
            job_config=job_config,
            location=self.location,
        )

        load_job.result()  # Aguarda conclusão

        table = self.client.get_table(destination_table)
        logger.info(
            "Load job complete",
            extra={
                "destination": destination_table,
                "rows_loaded": table.num_rows,
                "source": gcs_uri,
            }
        )
        return load_job

    def query_with_params(self, query_template: str, **kwargs) -> pd.DataFrame:
        """
        Executa query com parâmetros tipados — previne SQL injection.

        Uso:
            client.query_with_params(
                "SELECT * FROM orders WHERE status = @status AND total > @min_total",
                status="delivered",
                min_total=100.0,
            )
        """
        params = []
        for key, value in kwargs.items():
            if isinstance(value, str):
                param_type = "STRING"
            elif isinstance(value, int):
                param_type = "INT64"
            elif isinstance(value, float):
                param_type = "FLOAT64"
            elif isinstance(value, bool):
                param_type = "BOOL"
            else:
                raise ValueError(f"Tipo não suportado para parâmetro '{key}': {type(value)}")

            params.append(
                bigquery.ScalarQueryParameter(key, param_type, value)
            )

        return self.query(query_template, params=params)


# ─────────────────────────────────────────────
# Uso
# ─────────────────────────────────────────────
if __name__ == "__main__":
    client = BigQueryClient(project_id="my-project", location="US")

    # Estima antes de rodar
    estimate = client.estimate_query_cost("""
        SELECT COUNT(*) FROM `my-project.analytics.fact_orders`
        WHERE created_date >= '2024-01-01'
    """)
    print(f"Custo estimado: ${estimate['estimated_cost_usd']:.4f} ({estimate['gb_processed']:.2f} GB)")

    # Query parametrizada
    df = client.query_with_params(
        """
        SELECT customer_id, SUM(order_total_brl) AS total_spent
        FROM `my-project.analytics.fact_orders`
        WHERE created_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND order_status = @status
        GROUP BY customer_id
        ORDER BY total_spent DESC
        LIMIT 100
        """,
        status="delivered",
    )
    print(df.head())
```

---

## ✅ Checklist de Produção

- [ ] `require_partition_filter = TRUE` em tabelas grandes — previne full scans acidentais
- [ ] Clustering definido pelas colunas mais usadas em filtros após a partição
- [ ] Materialized views para queries repetidas e dashboards de BI
- [ ] `maximum_bytes_billed` configurado nos jobs Python
- [ ] `INFORMATION_SCHEMA.JOBS` monitorado semanalmente para identificar queries caras
- [ ] Datasets com `default_table_expiration` configurada para evitar acúmulo de dados temporários
- [ ] Service accounts com permissões mínimas por dataset (raw: write-only para pipelines)
- [ ] Reservas de slots configuradas para cargas previsíveis em produção (não on-demand)
- [ ] Column-level security (Policy Tags) para dados sensíveis (PII, financeiros)

---

## 🔗 Próximo Submódulo

→ [Dataflow Pipelines](../dataflow-pipelines/) — Pipelines batch e streaming com Apache Beam no Google Cloud
