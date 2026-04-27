# 🏗️ dbt Project Structure

Estrutura de projeto dbt para produção: camadas staging, intermediate e marts, convenções de nomenclatura, separação de responsabilidades e configuração por ambiente.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Sources (externas ao dbt)"]
        A1["raw.orders\n(Airbyte / Fivetran)"]
        A2["raw.customers"]
        A3["raw.products"]
    end

    subgraph STAGING["🟡 Staging Layer\n(1:1 com a fonte)"]
        B1["stg_orders"]
        B2["stg_customers"]
        B3["stg_products"]
    end

    subgraph INTERMEDIATE["🔵 Intermediate Layer\n(lógica de negócio complexa)"]
        C1["int_orders_enriched\n(orders + customers)"]
        C2["int_customer_segments\n(RFM scoring)"]
    end

    subgraph MARTS["🟢 Marts Layer\n(consumo final)"]
        D1["fct_orders\n(tabela de fatos)"]
        D2["dim_customers\n(dimensão SCD2)"]
        D3["rpt_revenue_daily\n(relatório executivo)"]
    end

    SOURCES -->|source()| STAGING
    STAGING -->|ref()| INTERMEDIATE
    INTERMEDIATE -->|ref()| MARTS

    style STAGING fill:#B8860B,color:#fff
    style INTERMEDIATE fill:#1a3a5c,color:#fff
    style MARTS fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### A separação em camadas não é opcional — é o que torna o projeto manutenível

Um projeto dbt sem separação de camadas parece mais simples no início. Seis meses depois, você tem modelos que fazem join de 5 fontes, limpeza de dados, regra de negócio e agregação ao mesmo tempo — e ninguém consegue modificar sem quebrar outra coisa.

A separação em camadas resolve isso com responsabilidades claras:

**Staging:** uma camada por fonte de dados, não por entidade de negócio. O `stg_orders` faz exatamente o que o nome diz: prepara os dados brutos de pedidos para uso. Sem JOINs, sem agregações, sem lógica de negócio complexa. Apenas renomear colunas, converter tipos e filtrar o óbvio. Sempre materializada como `view` — custo zero, sempre atualizada.

**Intermediate:** onde a lógica de negócio complexa vive. JOINs entre staging models, cálculos derivados, enriquecimento. Modelos que existem para servir outros modelos, não para consumo direto. Use `ephemeral` (compilado inline, sem tabela física) para modelos simples, ou `view` para modelos que várias marts reutilizam.

**Marts:** o produto final. Tabelas e views que analistas, BI tools e stakeholders consomem. Nomenclatura orientada ao negócio: `fct_` para fatos, `dim_` para dimensões, `rpt_` para relatórios. Sempre materializadas como `table` ou `incremental` — performance é crítica aqui.

### Convenções de nomenclatura — consistência que escala

| Prefixo | Camada | Exemplo |
|---|---|---|
| `stg_` | Staging | `stg_orders`, `stg_customers` |
| `int_` | Intermediate | `int_orders_enriched` |
| `fct_` | Marts — Fatos | `fct_orders`, `fct_page_views` |
| `dim_` | Marts — Dimensões | `dim_customers`, `dim_products` |
| `rpt_` | Marts — Relatórios | `rpt_revenue_daily` |
| `mrt_` | Marts — genérico | `mrt_customer_360` |

### O arquivo `_models.yml` — documentação como código

Cada diretório deve ter um arquivo `_models.yml` (ou `_staging.yml`, `_marts.yml`) com descrições de modelos e colunas. Isso não é burocracia — é o que permite gerar documentação automática com `dbt docs generate` e o que torna o projeto auditável por qualquer pessoa sem precisar ler o SQL.

---

## 📁 Estrutura Completa do Projeto

```
dbt_project/
├── dbt_project.yml
├── profiles.yml                    # Conexões por ambiente (não versionar)
├── packages.yml                    # Dependências externas
│
├── models/
│   ├── staging/
│   │   ├── _sources.yml            # Declaração de todas as fontes
│   │   ├── _staging.yml            # Docs + testes dos staging models
│   │   ├── stg_orders.sql
│   │   ├── stg_customers.sql
│   │   └── stg_products.sql
│   │
│   ├── intermediate/
│   │   ├── _intermediate.yml
│   │   ├── int_orders_enriched.sql
│   │   └── int_customer_segments.sql
│   │
│   └── marts/
│       ├── core/
│       │   ├── _core.yml
│       │   ├── fct_orders.sql
│       │   └── dim_customers.sql
│       └── reporting/
│           ├── _reporting.yml
│           └── rpt_revenue_daily.sql
│
├── macros/
│   ├── generate_schema_name.sql
│   ├── cents_to_dollars.sql
│   └── date_spine.sql
│
├── tests/
│   └── assert_positive_revenue.sql  # Testes singulares
│
├── seeds/
│   ├── country_codes.csv
│   └── _seeds.yml
│
├── snapshots/
│   └── customers_snapshot.sql       # SCD Type 2 automático
│
└── analyses/
    └── ad_hoc_revenue_check.sql     # Queries exploratórias versionadas
```

---

## ⚙️ Configuração

### `dbt_project.yml`

```yaml
name: 'analytics'
version: '1.0.0'
config-version: 2
profile: 'analytics'

model-paths:   ["models"]
seed-paths:    ["seeds"]
macro-paths:   ["macros"]
snapshot-paths: ["snapshots"]
test-paths:    ["tests"]

models:
  analytics:
    staging:
      +schema:       staging
      +materialized: view
      +tags:         ["staging", "hourly"]

    intermediate:
      +schema:       intermediate
      +materialized: ephemeral

    marts:
      +schema:       marts
      +materialized: table
      +tags:         ["marts"]

      core:
        +tags: ["core", "daily"]

      reporting:
        +tags: ["reporting", "daily"]
        rpt_revenue_daily:
          +materialized: table

seeds:
  analytics:
    +schema: seeds
    +quote_columns: false

snapshots:
  analytics:
    +schema: snapshots
    +strategy: timestamp
    +updated_at: updated_at
```

### `packages.yml`

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: [">=1.0.0", "<2.0.0"]

  - package: dbt-labs/audit_helper
    version: [">=0.9.0", "<1.0.0"]

  - package: calogica/dbt_expectations
    version: [">=0.10.0", "<1.0.0"]

  - package: elementary-data/elementary
    version: [">=0.14.0", "<1.0.0"]
```

---

## 🗃️ Modelos por Camada

### `models/staging/stg_orders.sql`

```sql
-- Staging: 1:1 com a fonte raw.orders
-- Responsabilidade: renomear, tipar, limpar o óbvio
-- Sem JOINs, sem agregações, sem lógica de negócio

WITH source AS (
    SELECT * FROM {{ source('postgres_app', 'orders') }}
),

renamed AS (
    SELECT
        order_id                              AS order_id,
        customer_id                           AS customer_id,
        CAST(total AS DECIMAL(12,2))          AS order_total_brl,
        CAST(discount AS DECIMAL(12,2))       AS discount_brl,
        LOWER(TRIM(status))                   AS order_status,
        CONVERT_TIMEZONE('UTC', created_at)   AS created_at_utc,
        CONVERT_TIMEZONE('UTC', updated_at)   AS updated_at_utc,
        _airbyte_emitted_at                   AS _loaded_at
    FROM source
),

filtered AS (
    SELECT *
    FROM renamed
    WHERE order_id IS NOT NULL
      AND order_total_brl >= 0
      AND order_id NOT LIKE 'TEST-%'
)

SELECT * FROM filtered
```

### `models/intermediate/int_orders_enriched.sql`

```sql
-- Intermediate: enriquece pedidos com dados do cliente
-- JOIN entre staging models — lógica reutilizável por múltiplas marts

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),

enriched AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.order_total_brl,
        o.discount_brl,
        o.order_total_brl - o.discount_brl   AS net_total_brl,
        o.order_status,
        o.created_at_utc,

        -- Atributos do cliente no momento do pedido
        c.customer_name,
        c.customer_segment,
        c.customer_region,
        c.acquisition_channel,

        -- Métricas derivadas
        DATEDIFF('day', c.first_order_date, o.created_at_utc) AS days_since_first_order,

        CASE
            WHEN o.discount_brl > 0 THEN TRUE
            ELSE FALSE
        END AS has_discount

    FROM orders o
    LEFT JOIN customers c ON c.customer_id = o.customer_id
)

SELECT * FROM enriched
```

### `models/marts/core/fct_orders.sql`

```sql
-- fct_orders: tabela de fatos central
-- Granularidade: uma linha por pedido
-- Fonte de verdade para métricas de receita e volume

{{
    config(
        materialized='incremental',
        unique_key='order_id',
        on_schema_change='append_new_columns',
        indexes=[
            {'columns': ['created_at_utc'], 'type': 'btree'},
            {'columns': ['customer_id'],    'type': 'btree'},
        ]
    )
}}

WITH orders AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}

    {% if is_incremental() %}
        -- Incremental: processa apenas pedidos novos ou atualizados
        -- updated_at garante que mudanças de status sejam capturadas
        WHERE created_at_utc >= (SELECT MAX(created_at_utc) FROM {{ this }})
           OR updated_at_utc  >= (SELECT MAX(updated_at_utc)  FROM {{ this }})
    {% endif %}
),

final AS (
    SELECT
        order_id,
        customer_id,
        customer_segment,
        customer_region,
        acquisition_channel,
        order_total_brl,
        discount_brl,
        net_total_brl,
        order_status,
        has_discount,
        days_since_first_order,
        created_at_utc,

        -- Colunas de data para particionamento e análise temporal
        DATE(created_at_utc)                    AS order_date,
        DATE_TRUNC('week',  created_at_utc)     AS order_week,
        DATE_TRUNC('month', created_at_utc)     AS order_month,
        EXTRACT(DOW FROM created_at_utc)        AS day_of_week,
        EXTRACT(HOUR FROM created_at_utc)       AS hour_of_day,

        -- Metadados dbt
        CURRENT_TIMESTAMP                       AS _dbt_updated_at

    FROM orders
)

SELECT * FROM final
```

### `models/marts/reporting/rpt_revenue_daily.sql`

```sql
-- rpt_revenue_daily: relatório executivo de receita diária
-- Consumido diretamente por Power BI e Looker

WITH daily_orders AS (
    SELECT
        order_date,
        customer_segment,
        COUNT(order_id)                     AS total_orders,
        COUNT(CASE WHEN order_status = 'delivered' THEN 1 END) AS delivered_orders,
        SUM(CASE WHEN order_status = 'delivered' THEN net_total_brl END) AS gross_revenue_brl,
        SUM(CASE WHEN order_status = 'cancelled' THEN net_total_brl END) AS cancelled_revenue_brl,
        AVG(CASE WHEN order_status = 'delivered' THEN net_total_brl END) AS avg_order_value_brl,
        COUNT(DISTINCT customer_id)         AS unique_customers,
        SUM(CASE WHEN has_discount THEN 1 ELSE 0 END) AS orders_with_discount,
        SUM(discount_brl)                   AS total_discount_brl
    FROM {{ ref('fct_orders') }}
    GROUP BY 1, 2
),

with_growth AS (
    SELECT
        *,
        LAG(gross_revenue_brl) OVER (
            PARTITION BY customer_segment
            ORDER BY order_date
        ) AS prev_day_revenue,

        ROUND(
            (gross_revenue_brl - LAG(gross_revenue_brl) OVER (
                PARTITION BY customer_segment ORDER BY order_date
            )) / NULLIF(LAG(gross_revenue_brl) OVER (
                PARTITION BY customer_segment ORDER BY order_date
            ), 0) * 100,
            2
        ) AS revenue_growth_pct
    FROM daily_orders
)

SELECT * FROM with_growth
ORDER BY order_date DESC, gross_revenue_brl DESC
```

---

## 🔧 Macros Utilitárias

### `macros/cents_to_dollars.sql`

```sql
{% macro cents_to_dollars(column_name, precision=2) %}
    ROUND({{ column_name }} / 100.0, {{ precision }})
{% endmacro %}

-- Uso em modelos:
-- SELECT {{ cents_to_dollars('amount_cents') }} AS amount_usd
```

### `macros/date_spine.sql`

```sql
-- Gera uma sequência contínua de datas — útil para relatórios sem gaps
{% macro date_spine_orders(start_date, end_date) %}

WITH date_spine AS (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('" ~ start_date ~ "' as date)",
        end_date="cast('" ~ end_date ~ "' as date)"
    ) }}
)

SELECT
    date_day,
    EXTRACT(DOW   FROM date_day) AS day_of_week,
    EXTRACT(MONTH FROM date_day) AS month_number,
    EXTRACT(YEAR  FROM date_day) AS year_number,
    DATE_TRUNC('week',  date_day) AS week_start,
    DATE_TRUNC('month', date_day) AS month_start
FROM date_spine

{% endmacro %}
```

---

## 📸 Snapshots — SCD Type 2 Automático

### `snapshots/customers_snapshot.sql`

```sql
{% snapshot customers_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

-- O dbt gerencia automaticamente:
-- - valid_from / valid_to
-- - dbt_scd_id (chave surrogate)
-- - dbt_updated_at
-- - dbt_is_deleted (se invalidate_hard_deletes=True)

SELECT * FROM {{ source('postgres_app', 'customers') }}

{% endsnapshot %}
```

---

## 🚀 Comandos do Dia a Dia

```bash
# Instala packages
dbt deps

# Roda apenas staging e seus testes
dbt build --select staging

# Roda a partir de um modelo (e todos os dependentes)
dbt build --select +fct_orders+

# Roda apenas modelos modificados desde o último commit
dbt build --select state:modified+

# Atualiza snapshots (SCD Type 2)
dbt snapshot

# Gera e serve documentação
dbt docs generate && dbt docs serve

# Compila SQL sem executar (debug)
dbt compile --select fct_orders
```

---

## ✅ Checklist de Produção

- [ ] Cada camada tem responsabilidades claras — staging não tem JOINs, marts não têm limpeza
- [ ] `_sources.yml` com freshness por SLA de negócio
- [ ] `_models.yml` em cada diretório com descrições de modelos e colunas
- [ ] Macros `generate_schema_name` configurada para separar dev de prod
- [ ] `packages.yml` com versões fixadas (não `latest`)
- [ ] `dbt build` (run + test juntos) no CI/CD em vez de `dbt run` separado
- [ ] `state:modified+` para rodar apenas o que mudou em PRs grandes

---

## 🔗 Próximo Submódulo

→ [dbt Tests & Docs](../dbt-tests-docs/) — Testes genéricos, singulares, macros de validação e documentação
