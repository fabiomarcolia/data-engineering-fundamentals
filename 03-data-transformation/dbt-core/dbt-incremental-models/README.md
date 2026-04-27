# ⚡ dbt Incremental Models

Estratégias de materialização incremental no dbt: append, merge, delete+insert e insert_overwrite — quando usar cada uma, trade-offs e armadilhas comuns.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph STRATEGIES["⚙️ Estratégias Incrementais"]
        S1["append\n(insere novos, nunca atualiza)"]
        S2["merge\n(upsert — insere ou atualiza)"]
        S3["delete+insert\n(limpa partição e reinsere)"]
        S4["insert_overwrite\n(substitui partição inteira)"]
    end

    subgraph DECISION["🤔 Quando usar?"]
        D1["Dados imutáveis\n(logs, eventos)\n→ append"]
        D2["Dados que mudam\n(status de pedidos)\n→ merge"]
        D3["Reprocessamento\nde partição\n→ delete+insert"]
        D4["BigQuery /\npartição grande\n→ insert_overwrite"]
    end

    subgraph FULL_REFRESH["🔄 Full Refresh"]
        F1["dbt run --full-refresh\nReconstrói a tabela do zero\nUse quando a lógica muda"]
    end

    STRATEGIES <--> DECISION
    FULL_REFRESH --> STRATEGIES

    style S2 fill:#1a3a5c,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### O problema que os modelos incrementais resolvem

Toda tabela dbt começa como `table` ou `view`. Para tabelas de fatos com bilhões de linhas, reconstruir do zero a cada execução é inviável — leva horas e custa caro. Modelos incrementais resolvem isso: na primeira execução criam a tabela completa; nas subsequentes, processam apenas os dados novos ou modificados.

O trade-off é complexidade: você precisa definir corretamente o predicado de filtragem e escolher a estratégia certa para os seus dados. Um predicado errado causa dados faltantes (filtrou demais) ou reprocessamento desnecessário (filtrou de menos).

### A armadilha mais comum: late-arriving data

O predicado incremental mais intuitivo é `WHERE created_at >= (SELECT MAX(created_at) FROM this)`. O problema: eventos que chegam com atraso (CDC com lag, reprocessamentos, fusos horários) têm `created_at` anterior ao máximo já processado — e são silenciosamente ignorados.

A solução é usar uma **janela de lookback**: sempre reprocessa as últimas N horas/dias para capturar late arrivals. O custo é reprocessar dados já existentes (que serão atualizados via merge), mas a garantia de completude compensa.

### `unique_key` — a decisão mais importante do merge

O `unique_key` define qual coluna (ou combinação) identifica um registro para fins de update. Se a tabela tem PK simples (`order_id`), use ela. Se não tem — como tabelas de eventos — use uma combinação de colunas (`event_id + user_id`) ou crie um hash determinístico.

Um `unique_key` errado causa duplicatas silenciosas que só aparecem quando alguém percebe que os números não batem.

---

## 📁 Estrutura

```
dbt-incremental-models/
├── README.md
└── models/
    ├── fct_orders_append.sql        # Append: eventos imutáveis
    ├── fct_orders_merge.sql         # Merge: dados que mudam
    ├── fct_orders_delete_insert.sql # Delete+Insert: reprocessamento de partição
    └── fct_page_views_microbatch.sql # Microbatch: novidade no dbt 1.9+
```

---

## 🗃️ Estratégias em Código

### Estratégia 1 — `append`: dados imutáveis

```sql
-- fct_page_views_append.sql
-- Eventos de pageview são imutáveis: nunca são atualizados após chegarem
-- append é a estratégia mais simples e eficiente para este caso

{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        on_schema_change='append_new_columns'
    )
}}

WITH source AS (
    SELECT * FROM {{ ref('stg_page_views') }}

    {% if is_incremental() %}
        -- Filtra apenas eventos novos
        -- Lookback de 3 horas para capturar late arrivals do streaming
        WHERE event_timestamp >= (
            SELECT DATEADD('hour', -3, MAX(event_timestamp))
            FROM {{ this }}
        )
    {% endif %}
)

SELECT
    event_id,
    user_id,
    session_id,
    page_url,
    event_timestamp,
    device_type,
    current_timestamp() AS _dbt_loaded_at
FROM source
```

### Estratégia 2 — `merge`: dados mutáveis

```sql
-- fct_orders_merge.sql
-- Pedidos mudam de status ao longo do tempo (pending → delivered)
-- merge garante que o status mais recente é sempre refletido

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_id',

        -- Otimização: atualiza apenas colunas que podem mudar
        -- Em vez de reescrever a linha inteira (mais caro em Snowflake/BQ)
        merge_update_columns=['order_status', 'updated_at_utc', '_dbt_updated_at']
    )
}}

WITH orders AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}

    {% if is_incremental() %}
        -- Lookback de 7 dias para capturar:
        -- 1. Pedidos novos (created_at recente)
        -- 2. Pedidos com status atualizado (updated_at recente)
        -- 3. Late arrivals do CDC
        WHERE created_at_utc >= DATEADD('day', -7, CURRENT_TIMESTAMP)
           OR updated_at_utc  >= DATEADD('day', -7, CURRENT_TIMESTAMP)
    {% endif %}
)

SELECT
    order_id,
    customer_id,
    customer_segment,
    order_total_brl,
    net_total_brl,
    order_status,
    created_at_utc,
    updated_at_utc,
    CURRENT_TIMESTAMP AS _dbt_updated_at
FROM orders
```

### Estratégia 3 — `delete+insert`: reprocessamento de partição

```sql
-- fct_orders_delete_insert.sql
-- Útil quando você precisa reprocessar partições inteiras com lógica nova
-- Mais seguro que merge em tabelas com dados complexos de deduplicação

{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',

        -- Define qual partição será substituída
        -- dbt deleta todos os registros da partição antes de inserir
        unique_key=['order_date'],
        partition_by={
            'field': 'order_date',
            'data_type': 'date',
            'granularity': 'day'
        }
    )
}}

WITH orders AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}

    {% if is_incremental() %}
        -- Reprocessa os últimos 3 dias
        -- Garante que mudanças tardias de status são capturadas
        -- e que cada partição tem o estado final correto
        WHERE order_date >= DATEADD('day', -3, CURRENT_DATE)
    {% endif %}
)

SELECT
    order_id,
    customer_id,
    order_total_brl,
    order_status,
    order_date,
    CURRENT_TIMESTAMP AS _dbt_processed_at
FROM orders
```

### Estratégia 4 — `insert_overwrite` para BigQuery

```sql
-- fct_orders_bq.sql
-- insert_overwrite: substitui partições inteiras no BigQuery
-- Mais eficiente que merge no BQ para partições grandes

{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'order_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        cluster_by=['customer_segment', 'order_status']
    )
}}

WITH orders AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}

    {% if is_incremental() %}
        -- No BQ, insert_overwrite substitui as partições presentes no resultado
        -- Reprocessa últimos 3 dias para late arrivals
        WHERE order_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
    {% endif %}
)

SELECT
    order_id,
    customer_id,
    customer_segment,
    order_total_brl,
    order_status,
    DATE(created_at_utc) AS order_date,
    created_at_utc
FROM orders
```

### Estratégia 5 — `microbatch` (dbt 1.9+)

```sql
-- fct_events_microbatch.sql
-- Novidade no dbt 1.9: processa eventos em micro-batches por período
-- Ideal para pipelines near-realtime sem Spark/Flink

{{
    config(
        materialized='incremental',
        incremental_strategy='microbatch',
        event_time='event_timestamp',
        begin='2024-01-01',
        batch_size='hour',       -- processa hora a hora
        lookback=24              -- reprocessa últimas 24 horas automaticamente
    )
}}

-- dbt divide automaticamente em batches por hora
-- e paraleliza a execução quando possível

SELECT
    event_id,
    user_id,
    event_type,
    event_timestamp,
    properties
FROM {{ ref('stg_events') }}
```

---

## 🔧 Padrões Avançados

### Controle de estado customizado com variáveis

```sql
-- Permite sobrescrever o lookback via CLI para backfills manuais
-- dbt run --select fct_orders --vars '{"lookback_days": 30}'

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_id'
    )
}}

{% set lookback_days = var('lookback_days', 7) %}

WITH orders AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}

    {% if is_incremental() %}
        WHERE updated_at_utc >= DATEADD('day', -{{ lookback_days }}, CURRENT_TIMESTAMP)
    {% endif %}
)

SELECT * FROM orders
```

### Deduplicação dentro do incremental

```sql
-- Quando a fonte pode ter duplicatas, deduplicar dentro do modelo
-- evita que duplicatas entrem via merge

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_id'
    )
}}

WITH source AS (
    SELECT * FROM {{ ref('stg_orders') }}
    {% if is_incremental() %}
        WHERE updated_at_utc >= DATEADD('day', -7, CURRENT_TIMESTAMP)
    {% endif %}
),

-- Deduplicação: mantém apenas o registro mais recente por order_id
deduped AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY updated_at_utc DESC
        ) AS rn
    FROM source
)

SELECT * EXCEPT(rn) FROM deduped WHERE rn = 1
```

---

## 🆚 Quando usar cada estratégia

| Estratégia | Dados | Warehouse | Custo | Complexidade |
|---|---|---|---|---|
| `append` | Imutáveis (logs) | Todos | Baixo | Mínima |
| `merge` | Mutáveis (status) | Snowflake, Redshift, BQ | Médio | Média |
| `delete+insert` | Reprocessamento de partição | Snowflake, Redshift | Médio | Média |
| `insert_overwrite` | Partições grandes | BigQuery, Spark | Baixo | Baixa |
| `microbatch` | Near-realtime | Snowflake, BQ | Médio | Baixa |

---

## ✅ Checklist de Produção

- [ ] Lookback window definida com análise do lag real da fonte
- [ ] `unique_key` testado com `dbt test --select fct_orders` após full-refresh
- [ ] `merge_update_columns` definido para não reescrever colunas imutáveis
- [ ] `--full-refresh` testado e documentado — quanto tempo leva? qual o custo?
- [ ] Backfill strategy definida para recuperação de falhas históricas
- [ ] Variável `lookback_days` exposta para operações de backfill ad-hoc
- [ ] Modelo testado com `is_incremental() = false` (full-refresh) e `= true` (incremental)

---

## 🔗 Próximo Submódulo

→ [PySpark Basics](../../spark-transformations/pyspark-basics/) — DataFrames, lazy evaluation e padrões de transformação
