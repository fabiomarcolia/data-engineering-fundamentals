# 🧪 dbt Tests Avançados

Testes customizados no dbt além dos genéricos: macros de validação reutilizáveis, testes de freshness, testes com dbt-expectations, testes de consistência entre modelos e estratégia de severidade.

---

## 📐 Ecossistema de Testes

```mermaid
flowchart TD
    subgraph GENERIC["🔷 Genéricos (built-in)"]
        G1["unique"]
        G2["not_null"]
        G3["accepted_values"]
        G4["relationships"]
    end

    subgraph PACKAGES["📦 Packages"]
        P1["dbt_utils\n(expression_is_true,\nrecency, unique_combo)"]
        P2["dbt_expectations\n(column_between,\ntable_row_count,\nregex_match)"]
        P3["elementary\n(anomaly detection\nautomático)"]
    end

    subgraph CUSTOM["🔴 Customizados"]
        C1["Macros de teste\n(reutilizáveis entre modelos)"]
        C2["Testes singulares SQL\n(lógica complexa)"]
        C3["Schema tests\n(contrato de interface)"]
    end

    subgraph SEVERITY["⚖️ Severidade"]
        S1["error: bloqueia pipeline"]
        S2["warn: alerta sem bloquear"]
    end

    GENERIC & PACKAGES & CUSTOM --> SEVERITY

    style S1 fill:#8B0000,color:#fff
    style S2 fill:#B8860B,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### A hierarquia de testes por propósito

Testes no dbt respondem a perguntas diferentes dependendo do tipo:

**Testes de schema** (`unique`, `not_null`, `relationships`): garantem integridade estrutural — as chaves são únicas? as FKs apontam para registros válidos? São invariantes absolutos que nunca deveriam falhar.

**Testes de domínio** (`accepted_values`, `expression_is_true`): garantem que os valores estão dentro do espaço esperado. Um `status` fora do domínio indica bug de upstream.

**Testes de volume e freshness**: garantem que o pipeline está saudável. Volume zero ou dados velhos indicam falha de ingestão, não de lógica.

**Testes de consistência**: garantem que dois modelos concordam. A receita total em `fct_orders` deve bater com `rpt_revenue_daily`. Discrepâncias indicam bug em uma das transformações.

**Testes de anomalia** (Elementary): detectam mudanças estatísticas sem threshold fixo. Ideal para métricas que variam naturalmente mas não deveriam ter saltos bruscos.

### Macros de teste — reutilização sem duplicação

Uma macro de teste é uma função Jinja que gera SQL de teste. Em vez de copiar o mesmo teste singular para 5 modelos diferentes, você escreve uma macro e a aplica via YAML em cada modelo. A macro aceita parâmetros, permitindo configurar o limiar por contexto.

### Quando usar `warn` vs `error`

`error` deve ser reservado para violações que tornam os dados inutilizáveis: PKs duplicadas, FKs quebradas, valores impossíveis (total negativo para pedido entregue). Se um dashboard foi gerado com esses dados, está errado.

`warn` é para condições que merecem investigação mas não invalidam os dados imediatamente: freshness no limite do SLA, taxa de nulos acima do esperado mas dentro de tolerância, volume um pouco abaixo do normal.

---

## 📁 Estrutura

```
dbt-tests-advanced/
├── README.md
├── macros/
│   ├── test_expression_between.sql        # Macro: valor entre dois extremos
│   ├── test_not_null_proportion.sql       # Macro: % de nulos abaixo de threshold
│   ├── test_consistency_between_models.sql # Macro: mesma métrica em dois modelos
│   └── test_no_future_dates.sql           # Macro: sem datas futuras
├── tests/
│   ├── assert_revenue_matches_orders.sql  # Consistência entre fct e rpt
│   └── assert_no_orphan_sessions.sql      # Registros sem referência
└── models/
    └── marts/
        └── _advanced_tests.yml            # Exemplo de uso dos testes customizados
```

---

## 🔧 Macros de Teste

### `macros/test_expression_between.sql`

```sql
{#
  Testa se o resultado de uma expressão SQL está entre dois valores.
  Mais flexível que dbt_expectations.expect_column_values_to_be_between
  porque aceita qualquer expressão SQL, não só nomes de coluna.

  Uso no YAML:
    - dbt_custom.expression_between:
        expression: "SUM(order_total_brl) / NULLIF(COUNT(order_id), 0)"
        min_value: 50
        max_value: 2000
#}

{% test expression_between(model, expression, min_value, max_value) %}

WITH validation AS (
    SELECT {{ expression }} AS actual_value
    FROM {{ model }}
),

check AS (
    SELECT
        actual_value,
        {{ min_value }} AS expected_min,
        {{ max_value }} AS expected_max,
        CASE
            WHEN actual_value < {{ min_value }} THEN 'below_min'
            WHEN actual_value > {{ max_value }} THEN 'above_max'
            ELSE 'pass'
        END AS check_result
    FROM validation
)

-- Retorna linhas apenas se o teste FALHAR (padrão dbt)
SELECT *
FROM check
WHERE check_result != 'pass'

{% endtest %}
```

### `macros/test_not_null_proportion.sql`

```sql
{#
  Testa se a proporção de valores nulos em uma coluna está abaixo de um threshold.
  Mais útil que not_null absoluto para colunas opcionalmente preenchidas.

  Uso no YAML:
    - dbt_custom.not_null_proportion:
        column_name: discount_brl
        at_least: 0.95   # pelo menos 95% dos registros devem ter valor
#}

{% test not_null_proportion(model, column_name, at_least=0.95) %}

WITH counts AS (
    SELECT
        COUNT(*)                                         AS total_rows,
        COUNT({{ column_name }})                         AS non_null_rows,
        COUNT({{ column_name }}) * 1.0 / NULLIF(COUNT(*), 0) AS non_null_proportion
    FROM {{ model }}
),

check AS (
    SELECT
        total_rows,
        non_null_rows,
        ROUND(non_null_proportion * 100, 2)   AS non_null_pct,
        ROUND({{ at_least }} * 100, 2)         AS threshold_pct,
        non_null_proportion < {{ at_least }}   AS is_failing
    FROM counts
)

SELECT *
FROM check
WHERE is_failing = TRUE

{% endtest %}
```

### `macros/test_consistency_between_models.sql`

```sql
{#
  Garante que uma métrica agregada é igual em dois modelos diferentes.
  Detecta divergências entre fatos e relatórios.

  Uso no YAML:
    - dbt_custom.consistency_between_models:
        compare_model: ref('rpt_revenue_daily')
        model_expression: "SUM(order_total_brl)"
        compare_expression: "SUM(gross_revenue_brl)"
        filter: "order_status = 'delivered'"
        tolerance_pct: 0.01   # até 1% de diferença é aceitável
#}

{% test consistency_between_models(
    model,
    compare_model,
    model_expression,
    compare_expression,
    filter=none,
    tolerance_pct=0.0
) %}

WITH model_total AS (
    SELECT {{ model_expression }} AS total_value
    FROM {{ model }}
    {% if filter %}WHERE {{ filter }}{% endif %}
),

compare_total AS (
    SELECT {{ compare_expression }} AS total_value
    FROM {{ compare_model }}
),

comparison AS (
    SELECT
        m.total_value   AS model_value,
        c.total_value   AS compare_value,
        ABS(m.total_value - c.total_value)
            / NULLIF(m.total_value, 0)  AS diff_pct,
        {{ tolerance_pct }}              AS tolerance
    FROM model_total m
    CROSS JOIN compare_total c
)

-- Falha se a diferença percentual ultrapassar a tolerância
SELECT *
FROM comparison
WHERE diff_pct > tolerance

{% endtest %}
```

### `macros/test_no_future_dates.sql`

```sql
{#
  Garante que uma coluna de data não tem valores no futuro.
  Detecta bugs de fuso horário e dados corrompidos na fonte.

  Uso no YAML:
    - dbt_custom.no_future_dates:
        column_name: created_at_utc
        tolerance_hours: 1   # tolerância de 1h para diferenças de timezone
#}

{% test no_future_dates(model, column_name, tolerance_hours=0) %}

SELECT
    {{ column_name }}       AS future_date,
    CURRENT_TIMESTAMP       AS checked_at,
    DATEDIFF('hour',
        CURRENT_TIMESTAMP,
        {{ column_name }}
    )                       AS hours_in_future
FROM {{ model }}
WHERE {{ column_name }} > DATEADD('hour', {{ tolerance_hours }}, CURRENT_TIMESTAMP)

{% endtest %}
```

---

## 🗃️ Testes Singulares Avançados

### `tests/assert_revenue_matches_orders.sql`

```sql
-- Consistência entre fct_orders e rpt_revenue_daily
-- A receita agregada por mês deve ser a mesma nas duas tabelas
-- Qualquer divergência indica bug em uma das transformações

WITH fct_monthly AS (
    SELECT
        DATE_TRUNC('month', order_date) AS order_month,
        ROUND(SUM(CASE WHEN order_status = 'delivered' THEN net_total_brl ELSE 0 END), 2) AS revenue
    FROM {{ ref('fct_orders') }}
    GROUP BY 1
),

rpt_monthly AS (
    SELECT
        DATE_TRUNC('month', order_date) AS order_month,
        ROUND(SUM(gross_revenue_brl), 2) AS revenue
    FROM {{ ref('rpt_revenue_daily') }}
    GROUP BY 1
),

comparison AS (
    SELECT
        f.order_month,
        f.revenue                                AS fct_revenue,
        r.revenue                                AS rpt_revenue,
        ABS(f.revenue - COALESCE(r.revenue, 0))  AS absolute_diff,
        ROUND(
            ABS(f.revenue - COALESCE(r.revenue, 0))
            / NULLIF(f.revenue, 0) * 100,
        4) AS diff_pct
    FROM fct_monthly f
    LEFT JOIN rpt_monthly r USING (order_month)
)

-- Retorna meses onde a diferença é maior que 0.01% (ruído de arredondamento)
SELECT *
FROM comparison
WHERE diff_pct > 0.01
  AND order_month < DATE_TRUNC('month', CURRENT_DATE)  -- exclui mês em curso
ORDER BY order_month DESC
```

---

## 📋 Aplicando os Testes no YAML

### `models/marts/_advanced_tests.yml`

```yaml
version: 2

models:
  - name: fct_orders
    tests:
      # Ticket médio entre R$50 e R$2.000 (anomalia fora desse range merece investigação)
      - dbt_custom.expression_between:
          expression: "AVG(order_total_brl)"
          min_value: 50
          max_value: 2000
          config:
            severity: warn

      # Consistência com o relatório de receita
      - dbt_custom.consistency_between_models:
          compare_model: ref('rpt_revenue_daily')
          model_expression: "SUM(CASE WHEN order_status = 'delivered' THEN net_total_brl END)"
          compare_expression: "SUM(gross_revenue_brl)"
          tolerance_pct: 0.0001
          config:
            severity: error

    columns:
      - name: created_at_utc
        tests:
          # Sem datas futuras (com tolerância de 1h para edge cases de timezone)
          - dbt_custom.no_future_dates:
              tolerance_hours: 1

      - name: discount_brl
        tests:
          # Pelo menos 30% dos pedidos devem ter o campo discount preenchido
          # (detecta se a coluna parou de ser populada na fonte)
          - dbt_custom.not_null_proportion:
              at_least: 0.30
              config:
                severity: warn

  - name: rpt_revenue_daily
    tests:
      # Verifica que há dados recentes (últimas 25h, com margem de execução)
      - dbt_utils.recency:
          datepart: hour
          field: order_date
          interval: 25
          config:
            severity: error

      # Volume mínimo de dias com dados
      - dbt_expectations.expect_table_row_count_to_be_between:
          min_value: 30
          max_value: 3650
          config:
            severity: warn
```

---

## 📊 Estratégia de Testes por Camada

| Camada | Testes prioritários | Severidade |
|---|---|---|
| **Staging** | `unique`, `not_null` em PKs, `accepted_values`, `freshness` | error |
| **Intermediate** | `relationships`, `expression_is_true` em derivações | error/warn |
| **Marts — Fatos** | volume, consistência com relatórios, `no_future_dates` | error |
| **Marts — Reports** | `recency`, range de métricas, anomaly (Elementary) | warn/error |

---

## ✅ Checklist de Produção

- [ ] Macros de teste versionadas em `macros/` com testes próprios (sim, testar o teste)
- [ ] `consistency_between_models` entre fatos e relatórios principais
- [ ] `not_null_proportion` para colunas opcionais que devem ser majoritariamente preenchidas
- [ ] `no_future_dates` em todos os timestamps — bugs de timezone são silenciosos
- [ ] `severity: warn` para testes exploratórios novos — promova para `error` após validar threshold
- [ ] Elementary instalado para anomaly detection automático em modelos Gold

---

## 🏁 Fim do Módulo 06

Você completou todos os módulos do repositório **Data Engineering Fundamentals**.

```
✅ 01 — Cloud Fundamentals       (AWS, GCP, Azure)
✅ 02 — Data Ingestion & Storage  (Batch, Streaming, Storage Patterns)
✅ 03 — Data Transformation       (dbt, Spark, SQL Patterns)
✅ 04 — Orchestration             (Airflow, Prefect)
✅ 05 — Modern Data Stack         (4 Cenários End-to-End)
✅ 06 — Data Quality              (GX, Soda, dbt Tests)
```

→ Voltar ao [README principal](../../../README.md)
