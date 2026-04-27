# 🌱 dbt Seeds & Sources

Carregamento de dados estáticos via dbt seeds e configuração de sources com testes de freshness, documentação e contratos de schema. A fundação de qualquer projeto dbt bem estruturado.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph STATIC["📄 Dados Estáticos"]
        A1["country_codes.csv"]
        A2["product_categories.csv"]
        A3["sales_regions.csv"]
    end

    subgraph EXTERNAL["🗄️ Fontes Externas"]
        B1["PostgreSQL\n(orders, customers)"]
        B2["S3 / Snowflake\n(events, sessions)"]
        B3["SaaS APIs\n(Stripe, Salesforce)"]
    end

    subgraph DBT["🔧 dbt Project"]
        direction TB
        C1["Seeds\n(CSV → tabelas no DW)"]
        C2["Sources\n(declaração + testes)"]
        C3["Staging Models\n(primeira transformação)"]

        C1 --> C3
        C2 --> C3
    end

    subgraph DW["🏛️ Data Warehouse"]
        D1["dbt_seeds.country_codes"]
        D2["raw.orders"]
        D3["staging.stg_orders"]
    end

    STATIC --> C1
    EXTERNAL --> C2
    C3 --> DW
    C1 --> D1
    C2 --> D2
    D2 --> D3

    style D3 fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Seeds — quando usar tabelas de referência estáticas

Seeds são arquivos CSV versionados no repositório dbt que se tornam tabelas no Data Warehouse. São a solução ideal para dados que mudam raramente, precisam de rastreabilidade via Git e não justificam um pipeline de ingestão completo:

- Códigos de países, estados, moedas
- Categorias de produtos definidas pelo negócio
- Regiões de vendas e territórios
- Mapeamentos e tabelas de conversão
- Dados de referência para testes

O que seeds **não são**: substituto para uma ingestão real de dados transacionais. Se a tabela tem mais de algumas dezenas de milhares de linhas ou muda com frequência, ela pertence a um pipeline de ingestão, não a um seed.

### Sources — o contrato com a fonte de dados

Sources são a declaração formal de que o dbt depende de certas tabelas externas. Mais do que documentação, sources habilitam três coisas críticas em produção:

**Freshness tests:** garante que os dados chegaram dentro de um SLA. Se a tabela `raw.orders` não receber novos registros em mais de 24 horas, o dbt alerta antes que os dashboards mostrem dados desatualizados.

**Schema tests:** valida unicidade, not-null e relacionamentos direto na fonte — antes que modelos downstream herdem dados corrompidos.

**Lineage automático:** o dbt gera o grafo de dependências completo incluindo as fontes externas, mostrando exatamente qual modelo depende de qual tabela do banco de origem.

### A convenção `source()` vs `ref()`

Esta é uma das convenções mais importantes do dbt e merece atenção:

- `{{ source('schema', 'table') }}` → referencia uma tabela **externa** ao dbt (criada por Airbyte, Fivetran, Glue, etc.)
- `{{ ref('model_name') }}` → referencia um **modelo dbt** (criado pelo próprio projeto)

Nunca use o nome literal da tabela em um modelo dbt. Usar `source()` e `ref()` permite que o dbt construa o grafo de dependências, habilite seleção parcial (`dbt run --select +stg_orders`) e substitua schemas automaticamente por ambiente.

---

## 📁 Estrutura de Arquivos

```
dbt-seeds/
├── README.md
├── dbt_project.yml              # Configuração do projeto
├── seeds/
│   ├── country_codes.csv        # Exemplo de seed
│   ├── product_categories.csv
│   └── _seeds.yml               # Configuração e documentação dos seeds
├── models/
│   └── staging/
│       ├── _sources.yml         # Declaração das sources
│       ├── stg_orders.sql       # Modelo de staging
│       └── stg_customers.sql
└── macros/
    └── generate_schema_name.sql # Macro de controle de schemas por ambiente
```

---

## ⚙️ Configuração do Projeto

### `dbt_project.yml`

```yaml
name: 'data_engineering_fundamentals'
version: '1.0.0'
config-version: 2

# Perfil de conexão com o Data Warehouse
profile: 'data_engineering_fundamentals'

# Caminhos do projeto
model-paths: ["models"]
seed-paths:  ["seeds"]
macro-paths: ["macros"]
test-paths:  ["tests"]

# ─────────────────────────────────────────────
# Configuração global dos models por camada
# Cada camada tem schema, materialização e tags próprias
# ─────────────────────────────────────────────
models:
  data_engineering_fundamentals:
    staging:
      +schema:         staging
      +materialized:   view          # Staging sempre como view — custo zero
      +tags:           ["staging"]

    intermediate:
      +schema:         intermediate
      +materialized:   ephemeral     # Ephemeral: compilado inline, sem tabela física

    marts:
      +schema:         marts
      +materialized:   table         # Marts como tabela — performance para BI
      +tags:           ["mart"]

# ─────────────────────────────────────────────
# Seeds: schema separado e tipagem explícita
# ─────────────────────────────────────────────
seeds:
  data_engineering_fundamentals:
    +schema: seeds
    +quote_columns: false
    country_codes:
      +column_types:
        country_code: varchar(3)
        country_name: varchar(100)
        region:       varchar(50)
```

---

## 🌱 Seeds

### `seeds/country_codes.csv`

```csv
country_code,country_name,region,currency_code,is_active
BRA,Brazil,South America,BRL,true
USA,United States,North America,USD,true
GBR,United Kingdom,Europe,GBP,true
DEU,Germany,Europe,EUR,true
JPN,Japan,Asia Pacific,JPY,true
CHN,China,Asia Pacific,CNY,true
ARG,Argentina,South America,ARS,true
MEX,Mexico,North America,MXN,true
```

### `seeds/_seeds.yml` — Documentação e testes dos seeds

```yaml
version: 2

seeds:
  - name: country_codes
    description: >
      Tabela de referência de países com código ISO 3166-1 alpha-3,
      região geográfica e moeda local. Atualizada manualmente quando
      novos mercados são adicionados ao produto.
    columns:
      - name: country_code
        description: "Código ISO 3166-1 alpha-3 (ex: BRA, USA)"
        tests:
          - unique
          - not_null

      - name: country_name
        description: "Nome completo do país em inglês"
        tests:
          - not_null

      - name: region
        description: "Região geográfica para agrupamento em relatórios"
        tests:
          - not_null
          - accepted_values:
              values: ['South America', 'North America', 'Europe', 'Asia Pacific', 'Africa', 'Middle East']

      - name: currency_code
        description: "Código ISO 4217 da moeda principal"
        tests:
          - not_null

      - name: is_active
        description: "Indica se o país está ativo na plataforma"
        tests:
          - not_null
          - accepted_values:
              values: [true, false]

  - name: product_categories
    description: >
      Hierarquia de categorias de produtos definida pelo time de produto.
      Alterações nesta tabela devem ser acompanhadas de PR review.
    columns:
      - name: category_id
        tests: [unique, not_null]
      - name: category_name
        tests: [not_null]
      - name: parent_category_id
        description: "Nulo para categorias raiz"
```

---

## 📡 Sources

### `models/staging/_sources.yml` — Declaração formal das fontes

```yaml
version: 2

sources:
  # ─────────────────────────────────────────────
  # PostgreSQL — banco transacional da aplicação
  # Populado pela aplicação em produção
  # ─────────────────────────────────────────────
  - name: postgres_app
    description: "Banco de dados transacional da aplicação principal"
    database: raw
    schema: public

    # Freshness: alerta se os dados atrasarem
    freshness:
      warn_after:  {count: 6,  period: hour}   # aviso após 6h sem novos dados
      error_after: {count: 24, period: hour}   # erro após 24h — SLA violado

    # Coluna usada para medir freshness em todas as tabelas deste source
    loaded_at_field: _airbyte_emitted_at

    tables:
      - name: orders
        description: "Pedidos realizados na plataforma. Atualizado em near-realtime via Airbyte CDC."
        columns:
          - name: order_id
            description: "Identificador único do pedido"
            tests:
              - unique
              - not_null

          - name: customer_id
            description: "FK para a tabela de clientes"
            tests:
              - not_null
              - relationships:
                  to: source('postgres_app', 'customers')
                  field: customer_id

          - name: total
            description: "Valor total do pedido em BRL"
            tests:
              - not_null
              - dbt_utils.expression_is_true:
                  expression: ">= 0"

          - name: status
            tests:
              - not_null
              - accepted_values:
                  values: ['pending', 'processing', 'delivered', 'cancelled', 'refunded']

          - name: created_at
            tests:
              - not_null

      - name: customers
        description: "Cadastro de clientes. Histórico mantido via SCD Type 2 no pipeline de transformação."
        # Freshness customizada por tabela (sobrescreve o padrão do source)
        freshness:
          warn_after:  {count: 12, period: hour}
          error_after: {count: 48, period: hour}
        columns:
          - name: customer_id
            tests: [unique, not_null]
          - name: email
            tests:
              - unique
              - not_null

  # ─────────────────────────────────────────────
  # Snowflake — dados de eventos carregados via Fivetran
  # ─────────────────────────────────────────────
  - name: snowflake_events
    description: "Eventos de comportamento do usuário na plataforma"
    database: analytics
    schema: events_raw
    freshness:
      warn_after:  {count: 1, period: hour}   # eventos devem ser near-realtime
      error_after: {count: 4, period: hour}
    loaded_at_field: event_timestamp

    tables:
      - name: page_views
        columns:
          - name: event_id
            tests: [unique, not_null]
          - name: session_id
            tests: [not_null]
          - name: user_id
            tests: [not_null]
```

---

## 🗃️ Staging Models

### `models/staging/stg_orders.sql` — Primeira transformação sobre a source

```sql
-- ─────────────────────────────────────────────
-- stg_orders: staging de pedidos
--
-- Responsabilidades da camada staging:
--   1. Renomear colunas para o padrão do projeto
--   2. Converter tipos
--   3. Aplicar regras simples de limpeza (trim, lower)
--   4. Filtrar registros claramente inválidos
--
-- O que staging NÃO faz:
--   - JOINs entre tabelas (isso é papel de intermediate)
--   - Regras de negócio complexas (isso é papel de marts)
--   - Agregações
-- ─────────────────────────────────────────────

WITH source AS (
    -- source() referencia a tabela externa declarada em _sources.yml
    -- Nunca use o nome literal da tabela aqui
    SELECT * FROM {{ source('postgres_app', 'orders') }}
),

renamed AS (
    SELECT
        -- Chaves
        order_id                        AS order_id,
        customer_id                     AS customer_id,

        -- Métricas: tipos explícitos, sem ambiguidade
        CAST(total AS DECIMAL(12, 2))   AS order_total_brl,
        CAST(discount AS DECIMAL(12, 2)) AS discount_amount_brl,

        -- Status: padronizado para lowercase com trim
        LOWER(TRIM(status))             AS order_status,

        -- Timestamps: padronizados para UTC
        CONVERT_TIMEZONE('UTC', created_at)  AS created_at_utc,
        CONVERT_TIMEZONE('UTC', updated_at)  AS updated_at_utc,

        -- Metadados de ingestão: preservados para rastreabilidade
        _airbyte_emitted_at             AS _source_loaded_at,
        _airbyte_ab_id                  AS _source_record_id

    FROM source
),

-- Remove registros claramente inválidos na origem
-- Registros com status desconhecido vão para quarentena (não são simplesmente descartados)
filtered AS (
    SELECT *
    FROM renamed
    WHERE order_id IS NOT NULL
      AND customer_id IS NOT NULL
      AND order_total_brl >= 0
      -- Exclui registros de teste criados pelo time de QA em produção
      AND order_id NOT LIKE 'TEST-%'
)

SELECT * FROM filtered
```

### `models/staging/stg_orders.yml` — Documentação e testes do staging model

```yaml
version: 2

models:
  - name: stg_orders
    description: >
      Staging de pedidos com limpeza e padronização de tipos.
      Uma linha por pedido. Fonte: PostgreSQL da aplicação via Airbyte CDC.
    columns:
      - name: order_id
        description: "Chave primária do pedido"
        tests:
          - unique
          - not_null

      - name: customer_id
        description: "FK para stg_customers"
        tests:
          - not_null
          - relationships:
              to: ref('stg_customers')
              field: customer_id

      - name: order_total_brl
        description: "Valor total do pedido em BRL, sempre >= 0"
        tests:
          - not_null
          - dbt_utils.expression_is_true:
              expression: ">= 0"

      - name: order_status
        tests:
          - accepted_values:
              values: ['pending', 'processing', 'delivered', 'cancelled', 'refunded']

      - name: created_at_utc
        tests:
          - not_null
```

---

## 🔧 Macro — Schema por Ambiente

### `macros/generate_schema_name.sql`

```sql
{#
  Macro que controla o nome do schema por ambiente.

  Comportamento padrão do dbt: em dev, prefixa o schema com o username
  (ex: fabio_staging, fabio_marts). Em produção, usa o schema configurado.

  Isso garante que cada desenvolvedor tem seu próprio schema no DW
  sem interferir em produção.

  Resultado:
    dev:  fabio_staging, fabio_marts
    prod: staging, marts
#}

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}

    {%- if target.name == 'prod' -%}
        {# Produção: usa o schema definido no dbt_project.yml sem prefixo #}
        {{ custom_schema_name | trim if custom_schema_name else default_schema }}

    {%- else -%}
        {# Dev/staging: prefixa com o schema default do perfil (username) #}
        {{ default_schema ~ '_' ~ custom_schema_name | trim if custom_schema_name else default_schema }}

    {%- endif -%}
{%- endmacro %}
```

---

## 🚀 Comandos Principais

```bash
# Carrega todos os seeds no Data Warehouse
dbt seed

# Carrega apenas um seed específico
dbt seed --select country_codes

# Verifica freshness das sources (SLA de dados)
dbt source freshness

# Roda apenas os modelos de staging e seus testes
dbt run --select staging
dbt test --select staging

# Documentação: gera e serve localmente
dbt docs generate
dbt docs serve
```

---

## ✅ Checklist de Produção

- [ ] Seeds com documentação e testes em `_seeds.yml`
- [ ] Sources com freshness configurado por SLA de negócio
- [ ] Todos os staging models usam `source()` em vez de nomes literais de tabela
- [ ] Testes de unicidade e not_null em todas as chaves primárias
- [ ] Testes de relacionamento entre staging models (FK integrity)
- [ ] Macro `generate_schema_name` configurada para separar dev de prod
- [ ] `dbt source freshness` rodando no CI/CD ou no início de cada DAG do Airflow

---

## 🔗 Próximo Módulo

→ [02 — Streaming Ingestion](../../streaming-ingestion/kafka-basics/) — Kafka: producers, consumers, topics e partições
