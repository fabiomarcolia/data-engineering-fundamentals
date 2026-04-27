# 🔄 Cenário 4 — ELT Pipeline Completo (Modern Data Stack)

**Problema:** Time pequeno (2-3 pessoas) precisa de uma stack de dados completa, moderna e de baixo custo operacional — sem gerenciar clusters, sem devops especializado.

**Stack:** Airbyte + Snowflake + dbt + Elementary + Metabase

---

## 📐 Arquitetura

```mermaid
flowchart LR
    subgraph SOURCES["📥 Fontes"]
        A1["PostgreSQL\n(app database)"]
        A2["Google Sheets\n(manual data)"]
        A3["Stripe\n(payments API)"]
    end

    subgraph ELT["⚙️ ELT"]
        B["Airbyte Cloud\n(conectores gerenciados)"]
    end

    subgraph DW["🏛️ Snowflake\n(free trial 30 dias)"]
        C1["RAW\n(airbyte destination)"]
        C2["STAGING\n(dbt views)"]
        C3["ANALYTICS\n(dbt tables)"]
        C1 --> C2 --> C3
    end

    subgraph QUALITY["✅ Observabilidade"]
        D1["dbt Tests\n(schema + business rules)"]
        D2["Elementary\n(anomaly detection)"]
    end

    subgraph BI["📊 BI"]
        E["Metabase Cloud\n(free tier)"]
    end

    subgraph DOCS["📚 Docs"]
        F["dbt docs\n(GitHub Pages)"]
    end

    SOURCES --> B --> C1
    C3 --> D1 & D2
    C3 --> E
    C3 --> F

    style C3 fill:#006400,color:#fff
```

---

## 🧠 Por que esta stack para times pequenos?

**Custo operacional zero em infra:** Airbyte Cloud, Snowflake e Metabase têm tiers gratuitos ou de baixo custo suficientes para começar. Sem servidores para gerenciar.

**Time to value em horas:** Um analista pode configurar o Airbyte, rodar os primeiros modelos dbt e ter um dashboard no Metabase em um dia. Sem curva de aprendizado de Kubernetes, Spark ou Kafka.

**Escalabilidade quando necessário:** Quando o volume crescer, cada componente escala independentemente — Snowflake para compute, Airbyte para mais conectores, dbt para mais modelos. Sem refatoração da arquitetura.

**dbt como centro de gravidade:** O dbt é o lugar onde toda a lógica de negócio vive. SQL versionado, testado e documentado. Qualquer pessoa do time pode ler, entender e modificar.

---

## 📁 Estrutura

```
scenario-04-elt-pipeline/
├── README.md
├── dbt/
│   ├── dbt_project.yml
│   ├── packages.yml             # dbt-utils, elementary, dbt-expectations
│   ├── profiles.yml             # Snowflake connection
│   ├── models/
│   │   ├── staging/
│   │   │   ├── _sources.yml     # Com freshness SLA
│   │   │   ├── stg_orders.sql
│   │   │   └── stg_customers.sql
│   │   ├── intermediate/
│   │   │   └── int_orders_enriched.sql
│   │   └── marts/
│   │       ├── fct_orders.sql
│   │       ├── dim_customers.sql
│   │       └── rpt_kpis_daily.sql
│   └── elementary_project.yml
└── .github/
    └── workflows/
        ├── dbt_ci.yml           # PR: testa modelos modificados
        └── dbt_daily.yml        # Cron: build diário + docs deploy
```

---

## ⚙️ Configuração Passo a Passo

### 1. Snowflake — Setup inicial

```sql
-- Executa no Snowflake como ACCOUNTADMIN
CREATE WAREHOUSE transforming  WITH WAREHOUSE_SIZE = 'X-SMALL' AUTO_SUSPEND = 60;
CREATE DATABASE analytics;
CREATE SCHEMA analytics.raw;
CREATE SCHEMA analytics.staging;
CREATE SCHEMA analytics.marts;

-- Role e usuário para dbt
CREATE ROLE transformer;
GRANT USAGE ON WAREHOUSE transforming TO ROLE transformer;
GRANT ALL ON DATABASE analytics TO ROLE transformer;
CREATE USER dbt_user PASSWORD='...' DEFAULT_ROLE=transformer;
GRANT ROLE transformer TO USER dbt_user;
```

### 2. dbt — `profiles.yml`

```yaml
analytics:
  outputs:
    dev:
      type: snowflake
      account: "{{ env_var('SNOWFLAKE_ACCOUNT') }}"
      user: dbt_user
      password: "{{ env_var('SNOWFLAKE_PASSWORD') }}"
      role: transformer
      database: analytics
      warehouse: transforming
      schema: "dbt_{{ env_var('DBT_USER', 'dev') }}"  # Schema por developer em dev
      threads: 4

    prod:
      type: snowflake
      account: "{{ env_var('SNOWFLAKE_ACCOUNT') }}"
      user: dbt_user
      password: "{{ env_var('SNOWFLAKE_PASSWORD') }}"
      role: transformer
      database: analytics
      warehouse: transforming
      schema: marts
      threads: 8

  target: dev
```

### 3. `dbt/packages.yml`

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: [">=1.0.0", "<2.0.0"]
  - package: calogica/dbt_expectations
    version: [">=0.10.0", "<1.0.0"]
  - package: elementary-data/elementary
    version: [">=0.14.0"]
```

### 4. Elementary — Observabilidade automática

```yaml
# elementary_project.yml
version: 2
elementary:
  config:
    days_back: 14
  alerts:
    slack:
      webhook: "{{ env_var('SLACK_WEBHOOK') }}"
      notify_on:
        - anomaly_detection
        - schema_changes
        - dbt_test_failures
        - source_freshness
```

---

## 🗃️ Modelo Final — `rpt_kpis_daily.sql`

```sql
-- O modelo mais consumido pelo Metabase
-- Uma linha por dia com todos os KPIs de negócio

WITH daily_orders AS (
    SELECT
        order_date,
        COUNT(order_id)                                     AS total_orders,
        COUNT(CASE WHEN order_status = 'delivered' THEN 1 END) AS delivered_orders,
        SUM(CASE WHEN order_status = 'delivered' THEN net_total_brl END) AS gross_revenue_brl,
        AVG(CASE WHEN order_status = 'delivered' THEN net_total_brl END) AS avg_order_value_brl,
        COUNT(DISTINCT customer_id)                         AS unique_customers,
        COUNT(DISTINCT CASE WHEN is_first_order THEN customer_id END) AS new_customers,
        SUM(discount_brl)                                   AS total_discounts_brl,
        SUM(CASE WHEN order_status = 'cancelled' THEN 1 END) AS cancelled_orders
    FROM {{ ref('fct_orders') }}
    GROUP BY 1
),

with_metrics AS (
    SELECT
        *,
        ROUND(delivered_orders::FLOAT / NULLIF(total_orders, 0) * 100, 2)   AS delivery_rate_pct,
        ROUND(cancelled_orders::FLOAT / NULLIF(total_orders, 0) * 100, 2)   AS cancellation_rate_pct,
        ROUND(total_discounts_brl / NULLIF(gross_revenue_brl, 0) * 100, 2)  AS discount_rate_pct,
        LAG(gross_revenue_brl) OVER (ORDER BY order_date)                   AS prev_day_revenue,
        SUM(gross_revenue_brl) OVER (ORDER BY order_date ROWS UNBOUNDED PRECEDING) AS cumulative_revenue
    FROM daily_orders
)

SELECT
    *,
    ROUND((gross_revenue_brl - prev_day_revenue) / NULLIF(prev_day_revenue, 0) * 100, 2) AS dod_growth_pct
FROM with_metrics
ORDER BY order_date DESC
```

---

## 🔄 CI/CD com GitHub Actions

```yaml
# .github/workflows/dbt_daily.yml
name: dbt Daily Build

on:
  schedule:
    - cron: "0 3 * * *"  # 3h UTC = meia-noite BRT

jobs:
  dbt-build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: pip install dbt-snowflake elementary-data
      - run: dbt deps
      - run: dbt source freshness
      - run: dbt build --target prod
      - run: edr send-report
      - run: dbt docs generate
      - name: Deploy docs to GitHub Pages
        uses: peaceiris/actions-gh-pages@v3
        with:
          github_token: ${{ secrets.GITHUB_TOKEN }}
          publish_dir: ./target
    env:
      SNOWFLAKE_ACCOUNT: ${{ secrets.SNOWFLAKE_ACCOUNT }}
      SNOWFLAKE_PASSWORD: ${{ secrets.SNOWFLAKE_PASSWORD }}
      SLACK_WEBHOOK: ${{ secrets.SLACK_WEBHOOK }}
```

---

## ✅ Checklist do Cenário

- [ ] Snowflake `AUTO_SUSPEND=60` no warehouse (não paga quando ocioso)
- [ ] `profiles.yml` com schema por developer em dev (evita conflitos)
- [ ] Elementary configurado com alertas Slack
- [ ] dbt docs publicado via GitHub Pages (documentação sempre atualizada)
- [ ] GitHub Actions para build diário sem Airflow (menos infra para times pequenos)
- [ ] Metabase conectado com usuário read-only em `analytics.marts`

---

## 🔗 Próximo Módulo

→ [06 — Data Quality & Observability](../../06-data-quality-observability/)
