# 🧪 dbt Tests & Docs

Estratégia completa de testes no dbt: genéricos, singulares, macros de validação com dbt-expectations, e documentação automatizada com lineage graph e dbt docs.

---

## 📐 Arquitetura de Testes

```mermaid
flowchart TD
    subgraph GENERIC["🔷 Testes Genéricos\n(yml — reutilizáveis)"]
        G1["unique"]
        G2["not_null"]
        G3["accepted_values"]
        G4["relationships"]
    end

    subgraph PACKAGES["📦 Packages de Teste"]
        P1["dbt_utils\n(expression_is_true,\nrecency, etc.)"]
        P2["dbt_expectations\n(expect_column_values_to_be_between,\nexpect_table_row_count_to_be_between)"]
        P3["elementary\n(anomaly detection,\nschema changes)"]
    end

    subgraph SINGULAR["🔴 Testes Singulares\n(SQL — lógica complexa)"]
        S1["assert_revenue_positive.sql"]
        S2["assert_no_duplicate_orders.sql"]
        S3["assert_orders_have_customers.sql"]
    end

    subgraph PIPELINE["⚙️ CI/CD Pipeline"]
        C1["dbt build\n(run + test juntos)"]
        C2["Falha bloqueia\nmerge do PR"]
        C3["Resultados\nno Slack/Teams"]
        C1 --> C2 --> C3
    end

    GENERIC --> PIPELINE
    PACKAGES --> PIPELINE
    SINGULAR --> PIPELINE
```

---

## 🧠 Conceitos Fundamentais

### Por que testes no dbt são diferentes de unit tests de software

Testes no dbt validam **dados em produção**, não lógica de código em isolamento. Um teste `unique` em `fct_orders.order_id` não verifica se o SQL do modelo está correto — verifica se o resultado final do modelo tem duplicatas no banco. Isso cobre uma classe de bugs que testes de código não detectam: dados corrompidos na fonte, mudanças de schema upstream, condições de corrida em escritas concorrentes.

A filosofia é: **assuma que os dados vão quebrar**. O objetivo dos testes não é provar que o pipeline está correto — é detectar quando ele deixa de estar, o mais cedo possível.

### A hierarquia de testes por severidade

Nem todo teste merece bloquear o pipeline. O dbt permite configurar `severity` por teste:

- `error` (padrão): falha bloqueia tudo — use para invariantes absolutos (PK única, FK válida)
- `warn`: registra aviso mas não bloqueia — use para anomalias que merecem investigação mas não são catastróficas

### Testes de freshness — o SLA de dados em código

`dbt source freshness` verifica se os dados chegaram dentro do SLA configurado. Se a tabela `raw.orders` não recebeu novos registros em 24h, o pipeline falha antes de processar dados desatualizados e entregar números errados para o negócio. Isso é mais valioso do que qualquer teste de schema.

---

## 📁 Estrutura

```
dbt-tests-docs/
├── README.md
├── models/
│   └── marts/
│       └── _marts.yml           # Testes nos modelos de marts
├── tests/
│   ├── assert_revenue_positive.sql
│   ├── assert_no_order_without_customer.sql
│   └── assert_delivery_before_today.sql
└── .github/
    └── workflows/
        └── dbt_ci.yml           # CI/CD com dbt build
```

---

## 🗃️ Testes por Tipo

### Testes Genéricos — `models/marts/_marts.yml`

```yaml
version: 2

models:
  - name: fct_orders
    description: "Tabela de fatos de pedidos. Granularidade: uma linha por pedido."

    # ── Testes de modelo (nível tabela) ──
    tests:
      # Garante que o modelo tem dados recentes (não está travado)
      - dbt_utils.recency:
          datepart: day
          field: created_at_utc
          interval: 1
          severity: warn

      # Volume mínimo esperado — detecta truncamentos acidentais
      - dbt_expectations.expect_table_row_count_to_be_between:
          min_value: 1000
          severity: error

    columns:
      - name: order_id
        description: "Chave primária. UUID do pedido."
        tests:
          - unique
          - not_null

      - name: customer_id
        description: "FK para dim_customers."
        tests:
          - not_null
          - relationships:
              to: ref('dim_customers')
              field: customer_id
              # warn em vez de error: clientes podem ser deletados por LGPD
              severity: warn

      - name: order_total_brl
        description: "Valor bruto do pedido em BRL. Sempre >= 0."
        tests:
          - not_null
          - dbt_utils.expression_is_true:
              expression: ">= 0"
          # Detecta outliers: pedidos acima de R$50.000 merecem verificação
          - dbt_expectations.expect_column_values_to_be_between:
              min_value: 0
              max_value: 50000
              severity: warn

      - name: order_status
        tests:
          - not_null
          - accepted_values:
              values: ['pending', 'processing', 'delivered', 'cancelled', 'refunded']

      - name: created_at_utc
        tests:
          - not_null
          # Nenhum pedido pode ter data futura
          - dbt_utils.expression_is_true:
              expression: "<= CURRENT_TIMESTAMP"

      - name: order_date
        tests:
          - not_null
          - dbt_expectations.expect_column_values_to_be_between:
              min_value: "'2020-01-01'"
              max_value: "CURRENT_DATE"

  - name: dim_customers
    columns:
      - name: customer_id
        tests: [unique, not_null]

      - name: customer_segment
        tests:
          - not_null
          - accepted_values:
              values: ['VIP', 'High Value', 'Mid Value', 'Low Value']

  - name: rpt_revenue_daily
    tests:
      # Sem dias duplicados por segmento
      - dbt_utils.unique_combination_of_columns:
          combination_of_columns:
            - order_date
            - customer_segment

    columns:
      - name: gross_revenue_brl
        tests:
          - dbt_utils.expression_is_true:
              expression: ">= 0"
              severity: error
```

### Testes Singulares — SQL puro para lógica complexa

### `tests/assert_revenue_positive.sql`

```sql
-- Testes singulares: retornam linhas quando o teste FALHA
-- Zero linhas = teste passou
-- Qualquer linha = teste falhou (a linha é a evidência do problema)

-- Este teste garante que a receita total por dia nunca é negativa
-- Pode acontecer se há mais cancelamentos do que vendas em um dia
-- (situação anômala que merece investigação)

SELECT
    order_date,
    customer_segment,
    SUM(gross_revenue_brl) AS total_revenue
FROM {{ ref('rpt_revenue_daily') }}
GROUP BY 1, 2
HAVING SUM(gross_revenue_brl) < 0
-- Se retornar linhas, o teste falha e reporta quais datas/segmentos têm receita negativa
```

### `tests/assert_no_order_without_customer.sql`

```sql
-- Garante integridade referencial entre fct_orders e dim_customers
-- Mais granular que o teste de relationships — reporta os order_ids problemáticos

SELECT
    o.order_id,
    o.customer_id,
    o.created_at_utc
FROM {{ ref('fct_orders') }} o
LEFT JOIN {{ ref('dim_customers') }} c ON c.customer_id = o.customer_id
WHERE c.customer_id IS NULL
  AND o.order_status != 'cancelled'  -- pedidos cancelados podem ter clientes deletados (LGPD)
```

### `tests/assert_delivery_before_today.sql`

```sql
-- Nenhum pedido pode ter data de entrega no futuro
-- Detecta bugs de fuso horário ou dados corrompidos na fonte

SELECT
    order_id,
    order_status,
    created_at_utc,
    CURRENT_TIMESTAMP AS checked_at
FROM {{ ref('fct_orders') }}
WHERE order_status = 'delivered'
  AND created_at_utc > CURRENT_TIMESTAMP
```

---

## 📚 Documentação Automatizada

### Boas práticas de documentação em `_models.yml`

```yaml
version: 2

models:
  - name: fct_orders
    description: |
      Tabela de fatos central de pedidos. Uma linha por pedido.

      **Fontes:** PostgreSQL da aplicação via Airbyte CDC.
      **Atualização:** incremental, a cada hora.
      **Owners:** @time-dados

      ## Métricas disponíveis
      - `gross_revenue_brl`: receita bruta antes de descontos
      - `net_total_brl`: receita líquida após descontos
      - `order_status`: estado atual do pedido

      ## Cuidados
      - Pedidos com status `cancelled` têm `net_total_brl = 0`
      - Timezone: todos os timestamps estão em UTC

    # Metadados para filtros na doc UI
    meta:
      owner: "@fabio"
      tier: "gold"
      contains_pii: false
      sla: "99.9%"

    columns:
      - name: order_id
        description: "UUID único do pedido. Chave primária natural da tabela de fatos."
        meta:
          is_pii: false

      - name: customer_id
        description: >
          Identificador do cliente. FK para `dim_customers`.
          Pode ser nulo para pedidos de clientes deletados via LGPD.
        meta:
          is_pii: true  # Associado a dados pessoais

      - name: order_total_brl
        description: >
          Valor total do pedido em Reais (BRL) antes de descontos.
          Inclui frete. Sempre >= 0.
```

### Exposures — documenta quem consome os modelos

```yaml
# models/marts/_exposures.yml
version: 2

exposures:
  - name: revenue_dashboard
    type: dashboard
    maturity: high
    url: "https://app.powerbi.com/groups/xxx/reports/yyy"
    description: >
      Dashboard executivo de receita. Atualizado diariamente às 6h.
      Consumido pelo C-level e time de produto.

    depends_on:
      - ref('rpt_revenue_daily')
      - ref('fct_orders')

    owner:
      name: "Fabio"
      email: "fabio@empresa.com"

  - name: customer_ltv_model
    type: ml
    maturity: medium
    description: "Feature store para modelo de LTV do cliente."
    depends_on:
      - ref('dim_customers')
      - ref('fct_orders')
    owner:
      name: "Time de ML"
```

---

## 🔄 CI/CD com GitHub Actions

### `.github/workflows/dbt_ci.yml`

```yaml
name: dbt CI

on:
  pull_request:
    branches: [main]
    paths:
      - 'models/**'
      - 'tests/**'
      - 'macros/**'
      - 'dbt_project.yml'

jobs:
  dbt-build:
    runs-on: ubuntu-latest

    steps:
      - uses: actions/checkout@v4

      - name: Setup Python
        uses: actions/setup-python@v4
        with:
          python-version: '3.11'

      - name: Install dbt
        run: pip install dbt-snowflake==1.7.0

      - name: Install packages
        run: dbt deps

      - name: dbt build — apenas modelos modificados
        run: |
          dbt build \
            --select state:modified+ \
            --defer \
            --state ./prod-manifest \
            --target ci
        env:
          DBT_SNOWFLAKE_ACCOUNT: ${{ secrets.SNOWFLAKE_ACCOUNT }}
          DBT_SNOWFLAKE_USER:    ${{ secrets.SNOWFLAKE_USER }}
          DBT_SNOWFLAKE_PASSWORD: ${{ secrets.SNOWFLAKE_PASSWORD }}

      - name: Generate docs
        run: dbt docs generate

      - name: Upload manifest
        uses: actions/upload-artifact@v3
        with:
          name: dbt-manifest
          path: target/manifest.json
```

---

## ✅ Checklist de Produção

- [ ] `unique` + `not_null` em todas as PKs
- [ ] `relationships` em todas as FKs (com `severity: warn` para entidades deletáveis)
- [ ] `accepted_values` em todas as colunas de domínio fixo (status, segment, type)
- [ ] Testes de volume mínimo em tabelas de fatos (detecta truncamentos)
- [ ] `dbt source freshness` no início de cada DAG do Airflow
- [ ] Testes singulares para regras de negócio que não cabem em genéricos
- [ ] Exposures documentados para cada dashboard e modelo de ML
- [ ] `dbt build` (não `dbt run`) em CI/CD — testa junto com o build
- [ ] `state:modified+` no CI para não rodar toda a dag em PRs pequenos

---

## 🔗 Próximo Submódulo

→ [dbt Incremental Models](../dbt-incremental-models/) — Estratégias de incrementalidade e quando usar cada uma
