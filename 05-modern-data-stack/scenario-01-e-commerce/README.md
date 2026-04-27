# 🛒 Cenário 1 — E-commerce Analytics

**Problema:** Uma loja online precisa consolidar dados de pedidos, produtos e clientes de múltiplas fontes para análises de receita, LTV e churn em um único dashboard executivo.

---

## 📐 Arquitetura

```mermaid
flowchart LR
    subgraph SOURCES["📥 Fontes"]
        A1["PostgreSQL\n(orders, customers)"]
        A2["MySQL\n(products, inventory)"]
        A3["Stripe API\n(payments)"]
    end

    subgraph INGESTION["⚙️ Ingestão (ELT)"]
        B["Airbyte\n(300+ conectores)"]
    end

    subgraph DW["🏛️ Snowflake"]
        C1["raw schema\n(dado bruto)"]
        C2["staging schema\n(dbt — limpo)"]
        C3["analytics schema\n(dbt — modelado)"]
        C1 --> C2 --> C3
    end

    subgraph QUALITY["✅ Qualidade"]
        D["Elementary\nanomaly detection"]
    end

    subgraph BI["📊 BI"]
        E["Metabase\ndashboard executivo"]
    end

    SOURCES --> B --> C1
    C3 --> D
    C3 --> E

    style C3 fill:#006400,color:#fff
```

---

## 🧠 Decisões de Arquitetura

**Por que ELT (não ETL)?** Snowflake é elástico — transformar dentro do warehouse é mais barato e mais simples do que manter infraestrutura de transformação separada. Airbyte carrega os dados brutos; dbt transforma dentro do Snowflake usando SQL que qualquer analista pode ler e auditar.

**Por que Airbyte?** 300+ conectores open source com suporte a CDC nativo para PostgreSQL. Interface que não requer código para conectores padrão — o time de dados configura em minutos, não dias. Para conectores customizados, a SDK Python é simples.

**Por que Snowflake?** Storage separado de compute, scaling automático, Time Travel nativo, e integração nativa com dbt. Tier gratuito suficiente para desenvolvimento e times pequenos.

**Por que Elementary?** Observabilidade de dados sem escrever SQL de monitoramento manualmente. Detecta anomalias em volume, distribuição e freshness automaticamente.

---

## 📁 Estrutura

```
scenario-01-e-commerce/
├── README.md
├── docker-compose.yml           # Airbyte + Metabase locais
├── airbyte/
│   └── connections_reference.json
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── _sources.yml
│   │   │   ├── stg_orders.sql
│   │   │   ├── stg_customers.sql
│   │   │   └── stg_products.sql
│   │   └── marts/
│   │       ├── fct_orders.sql
│   │       ├── dim_customers.sql
│   │       └── rpt_revenue_monthly.sql
│   └── packages.yml
└── orchestration/
    └── airflow_dag.py           # DAG: Airbyte → dbt → Elementary
```

---

## ⚙️ Stack Completa

```yaml
# docker-compose.yml (Airbyte + Metabase locais)
version: '3.8'
services:
  # Metabase: BI tool open source
  metabase:
    image: metabase/metabase:latest
    ports:
      - "3000:3000"
    environment:
      MB_DB_TYPE: postgres
      MB_DB_HOST: metabase-db
      MB_DB_USER: metabase
      MB_DB_PASS: metabase
      MB_DB_DBNAME: metabase
    depends_on: [metabase-db]

  metabase-db:
    image: postgres:15
    environment:
      POSTGRES_USER: metabase
      POSTGRES_PASSWORD: metabase
      POSTGRES_DB: metabase
```

---

## 🗃️ dbt Models

### `dbt/models/staging/stg_orders.sql`

```sql
WITH source AS (
    SELECT * FROM {{ source('raw', 'orders') }}
),
cleaned AS (
    SELECT
        order_id,
        customer_id,
        product_id,
        CAST(total AS DECIMAL(12,2))        AS order_total_brl,
        CAST(discount AS DECIMAL(12,2))     AS discount_brl,
        LOWER(TRIM(status))                 AS order_status,
        CONVERT_TIMEZONE('UTC', created_at) AS created_at_utc,
        DATE(created_at)                    AS order_date
    FROM source
    WHERE order_id IS NOT NULL
      AND CAST(total AS DECIMAL(12,2)) >= 0
)
SELECT * FROM cleaned
```

### `dbt/models/marts/fct_orders.sql`

```sql
{{
    config(
        materialized='incremental',
        unique_key='order_id',
        on_schema_change='append_new_columns'
    )
}}

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
    {% if is_incremental() %}
        WHERE created_at_utc >= (SELECT DATEADD('day', -3, MAX(created_at_utc)) FROM {{ this }})
    {% endif %}
),

customers AS (SELECT * FROM {{ ref('dim_customers') }} WHERE is_current = TRUE),
products  AS (SELECT * FROM {{ ref('stg_products') }})

SELECT
    o.order_id,
    o.customer_id,
    o.product_id,
    c.customer_segment,
    c.customer_region,
    p.category          AS product_category,
    o.order_total_brl,
    o.discount_brl,
    o.order_total_brl - o.discount_brl  AS net_total_brl,
    o.order_status,
    o.order_date,
    o.created_at_utc,
    DATE_TRUNC('month', o.order_date)   AS order_month,
    CURRENT_TIMESTAMP                   AS _dbt_updated_at
FROM orders o
LEFT JOIN customers c ON c.customer_id = o.customer_id
LEFT JOIN products  p ON p.product_id  = o.product_id
```

### `dbt/models/marts/rpt_revenue_monthly.sql`

```sql
WITH monthly AS (
    SELECT
        order_month,
        customer_segment,
        COUNT(order_id)             AS total_orders,
        SUM(net_total_brl)          AS gross_revenue_brl,
        AVG(net_total_brl)          AS avg_order_value_brl,
        COUNT(DISTINCT customer_id) AS unique_customers,
        SUM(discount_brl)           AS total_discounts_brl
    FROM {{ ref('fct_orders') }}
    WHERE order_status = 'delivered'
    GROUP BY 1, 2
),

with_growth AS (
    SELECT
        *,
        LAG(gross_revenue_brl) OVER (
            PARTITION BY customer_segment ORDER BY order_month
        ) AS prev_month_revenue,
        ROUND(
            (gross_revenue_brl - LAG(gross_revenue_brl) OVER (
                PARTITION BY customer_segment ORDER BY order_month))
            / NULLIF(LAG(gross_revenue_brl) OVER (
                PARTITION BY customer_segment ORDER BY order_month), 0) * 100,
        2) AS mom_growth_pct
    FROM monthly
)

SELECT * FROM with_growth ORDER BY order_month DESC, gross_revenue_brl DESC
```

---

## 🔄 Orquestração

```python
# orchestration/airflow_dag.py
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator
from datetime import datetime, timedelta

with DAG("ecommerce_pipeline", schedule="0 3 * * *", start_date=datetime(2024,1,1), catchup=False) as dag:

    # 1. Sincroniza dados via Airbyte
    sync_orders = AirbyteTriggerSyncOperator(
        task_id="airbyte_sync_orders",
        airbyte_conn_id="airbyte_default",
        connection_id="your-airbyte-connection-id",
        asynchronous=False,
        timeout=3600,
    )

    # 2. Verifica freshness das fontes
    dbt_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command="cd /opt/dbt && dbt source freshness",
    )

    # 3. Build completo com testes
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="cd /opt/dbt && dbt build --vars '{\"run_date\": \"{{ ds }}\"}'",
    )

    # 4. Roda Elementary para detecção de anomalias
    elementary_run = BashOperator(
        task_id="elementary_report",
        bash_command="cd /opt/dbt && edr send-report --slack-webhook $SLACK_WEBHOOK",
    )

    sync_orders >> dbt_freshness >> dbt_build >> elementary_run
```

---

## 📊 Dashboard Metabase — Queries Principais

```sql
-- Receita mensal com crescimento MoM
SELECT order_month, customer_segment, gross_revenue_brl, mom_growth_pct
FROM analytics.rpt_revenue_monthly
WHERE order_month >= DATEADD('month', -12, CURRENT_DATE)
ORDER BY order_month DESC;

-- Top 10 clientes por LTV
SELECT customer_id, lifetime_value_brl, total_orders, ltv_segment
FROM analytics.dim_customers WHERE is_current = TRUE
ORDER BY lifetime_value_brl DESC LIMIT 10;

-- Funil de conversão de pedidos
SELECT order_status, COUNT(*) AS orders, SUM(net_total_brl) AS revenue
FROM analytics.fct_orders
WHERE order_date >= DATEADD('day', -30, CURRENT_DATE)
GROUP BY order_status ORDER BY orders DESC;
```

---

## ✅ Checklist do Cenário

- [ ] Airbyte: sync incremental com deduplicação por `order_id`
- [ ] dbt `source freshness` como primeira task do DAG
- [ ] Elementary instalado: `dbt deps` + configuração no `dbt_project.yml`
- [ ] Metabase conectado ao schema `analytics` com usuário read-only
- [ ] Alertas Slack configurados no Elementary para anomalias

---

## 🔗 Próximo Cenário

→ [Cenário 2 — Streaming de Eventos](../scenario-02-streaming-events/)
