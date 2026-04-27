# 🪟 SQL Window Functions

Window Functions são a ferramenta mais poderosa do SQL analítico: permitem computar agregações, rankings e comparações temporais sem perder a granularidade das linhas originais.

---

## 📐 Anatomia de uma Window Function

```mermaid
flowchart LR
    subgraph SYNTAX["📋 Sintaxe"]
        S["FUNÇÃO() OVER (\n  PARTITION BY col\n  ORDER BY col\n  ROWS/RANGE BETWEEN ...\n)"]
    end

    subgraph PARTITION["🔷 PARTITION BY\n(opcional)"]
        P["Define grupos independentes\nCada partição tem sua própria\njanela de cálculo"]
    end

    subgraph ORDER["🔢 ORDER BY\n(obrigatório para ranking/lag)"]
        O["Define a ordem das linhas\ndentro de cada partição"]
    end

    subgraph FRAME["📏 Frame (ROWS/RANGE)"]
        F1["UNBOUNDED PRECEDING → linha atual\n= acumulado desde o início"]
        F2["linha atual → UNBOUNDED FOLLOWING\n= acumulado até o fim"]
        F3["N PRECEDING → N FOLLOWING\n= janela deslizante"]
    end

    SYNTAX --> PARTITION & ORDER & FRAME
```

---

## 🧠 Conceitos Fundamentais

### Window Functions vs GROUP BY — a diferença crítica

`GROUP BY` reduz N linhas para M linhas (M ≤ N). Você perde a granularidade original.

Window Functions calculam sobre um conjunto de linhas relacionadas **sem reduzir o número de linhas**. Cada linha mantém seus valores originais e recebe colunas calculadas sobre a janela.

Isso é o que torna Window Functions insubstituíveis para análises como: "qual é o total de receita do cliente até este pedido?", "qual foi o pedido anterior deste cliente?", "qual é o rank deste produto dentro da sua categoria?".

### As três famílias de Window Functions

**Ranking:** `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `NTILE(N)` — posição de cada linha dentro da partição.

**Offset:** `LAG(col, N)`, `LEAD(col, N)`, `FIRST_VALUE()`, `LAST_VALUE()`, `NTH_VALUE()` — acessa valores de outras linhas na janela.

**Agregação:** `SUM()`, `AVG()`, `COUNT()`, `MAX()`, `MIN()` com `OVER()` — agrega sobre a janela sem colapsar linhas.

---

## 🗃️ Código — Casos de Uso Reais

```sql
-- ─────────────────────────────────────────────
-- 1. RANKING: Top N por grupo
-- ─────────────────────────────────────────────

-- Top 3 produtos mais vendidos por categoria
WITH ranked_products AS (
    SELECT
        product_id,
        category,
        SUM(revenue) AS total_revenue,
        RANK() OVER (
            PARTITION BY category
            ORDER BY SUM(revenue) DESC
        ) AS revenue_rank
    FROM fct_orders
    GROUP BY product_id, category
)
SELECT * FROM ranked_products WHERE revenue_rank <= 3;

-- Diferença entre RANK, DENSE_RANK e ROW_NUMBER:
-- Dados: receitas [100, 100, 80, 60]
-- RANK:        1, 1, 3, 4   (pula o 2)
-- DENSE_RANK:  1, 1, 2, 3   (não pula)
-- ROW_NUMBER:  1, 2, 3, 4   (sempre único)

-- Deduplicação: mantém apenas o registro mais recente por customer_id
WITH latest AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY updated_at DESC
        ) AS rn
    FROM raw_customers
)
SELECT * FROM latest WHERE rn = 1;


-- ─────────────────────────────────────────────
-- 2. LAG / LEAD: comparação com período anterior
-- ─────────────────────────────────────────────

-- Crescimento de receita dia a dia
SELECT
    order_date,
    gross_revenue_brl,

    -- Receita do dia anterior
    LAG(gross_revenue_brl, 1) OVER (ORDER BY order_date) AS prev_day_revenue,

    -- Crescimento em % vs dia anterior
    ROUND(
        (gross_revenue_brl - LAG(gross_revenue_brl, 1) OVER (ORDER BY order_date))
        / NULLIF(LAG(gross_revenue_brl, 1) OVER (ORDER BY order_date), 0) * 100,
        2
    ) AS day_over_day_growth_pct,

    -- Receita do mesmo dia da semana anterior (7 dias atrás)
    LAG(gross_revenue_brl, 7) OVER (ORDER BY order_date) AS same_day_last_week,

    -- Próximo dia (útil para calcular churn window)
    LEAD(order_date, 1) OVER (ORDER BY order_date) AS next_active_date

FROM rpt_revenue_daily
ORDER BY order_date;


-- ─────────────────────────────────────────────
-- 3. RUNNING TOTAL: acumulado progressivo
-- ─────────────────────────────────────────────

-- Receita acumulada no ano por dia
SELECT
    order_date,
    gross_revenue_brl AS daily_revenue,

    -- Acumulado desde o início do dataset
    SUM(gross_revenue_brl) OVER (
        ORDER BY order_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_revenue,

    -- Acumulado por mês (reinicia a cada mês)
    SUM(gross_revenue_brl) OVER (
        PARTITION BY DATE_TRUNC('month', order_date)
        ORDER BY order_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS monthly_cumulative_revenue,

    -- % do total do mês que já foi atingido
    ROUND(
        SUM(gross_revenue_brl) OVER (
            PARTITION BY DATE_TRUNC('month', order_date)
            ORDER BY order_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) / SUM(gross_revenue_brl) OVER (
            PARTITION BY DATE_TRUNC('month', order_date)
        ) * 100,
        2
    ) AS pct_of_monthly_target

FROM rpt_revenue_daily
ORDER BY order_date;


-- ─────────────────────────────────────────────
-- 4. MOVING AVERAGE: média móvel
-- ─────────────────────────────────────────────

-- Média móvel de 7 dias (suaviza variações diárias)
SELECT
    order_date,
    gross_revenue_brl,

    -- Média dos últimos 7 dias (incluindo o dia atual)
    ROUND(AVG(gross_revenue_brl) OVER (
        ORDER BY order_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 2) AS ma_7d,

    -- Média dos últimos 30 dias
    ROUND(AVG(gross_revenue_brl) OVER (
        ORDER BY order_date
        ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
    ), 2) AS ma_30d,

    -- Máximo dos últimos 7 dias (identifica picos)
    MAX(gross_revenue_brl) OVER (
        ORDER BY order_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS max_7d

FROM rpt_revenue_daily
ORDER BY order_date;


-- ─────────────────────────────────────────────
-- 5. NTILE: segmentação em quartis / decis
-- ─────────────────────────────────────────────

-- Segmenta clientes em quartis de LTV
SELECT
    customer_id,
    lifetime_value_brl,

    -- Quartil (4 grupos iguais)
    NTILE(4) OVER (ORDER BY lifetime_value_brl DESC) AS ltv_quartile,

    -- Decil (10 grupos iguais)
    NTILE(10) OVER (ORDER BY lifetime_value_brl DESC) AS ltv_decile,

    -- Label do quartil
    CASE NTILE(4) OVER (ORDER BY lifetime_value_brl DESC)
        WHEN 1 THEN 'Top 25%'
        WHEN 2 THEN '25-50%'
        WHEN 3 THEN '50-75%'
        WHEN 4 THEN 'Bottom 25%'
    END AS ltv_segment

FROM dim_customers
WHERE is_current = TRUE;


-- ─────────────────────────────────────────────
-- 6. FIRST_VALUE / LAST_VALUE: âncora temporal
-- ─────────────────────────────────────────────

-- Para cada pedido, mostra o primeiro e último pedido do cliente
SELECT
    order_id,
    customer_id,
    order_total_brl,
    created_at_utc,

    -- Primeiro pedido do cliente
    FIRST_VALUE(created_at_utc) OVER (
        PARTITION BY customer_id
        ORDER BY created_at_utc
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS first_order_date,

    -- Valor do primeiro pedido
    FIRST_VALUE(order_total_brl) OVER (
        PARTITION BY customer_id
        ORDER BY created_at_utc
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS first_order_value,

    -- Último pedido do cliente
    LAST_VALUE(created_at_utc) OVER (
        PARTITION BY customer_id
        ORDER BY created_at_utc
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS last_order_date,

    -- Dias desde o primeiro pedido até este
    DATEDIFF('day',
        FIRST_VALUE(created_at_utc) OVER (
            PARTITION BY customer_id ORDER BY created_at_utc
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ),
        created_at_utc
    ) AS days_since_first_order

FROM fct_orders;
```

---

## ✅ Checklist

- [ ] `NULLIF` ao dividir por window functions para evitar divisão por zero
- [ ] `ROWS BETWEEN` explícito para `LAST_VALUE` — o frame padrão causa resultado inesperado
- [ ] Partições de tabela alinhadas com `PARTITION BY` para evitar full table scan
- [ ] Window functions em dbt: use `{{ dbt_utils.generate_surrogate_key() }}` com ROW_NUMBER para deduplicação

---

## 🔗 Próximo Submódulo

→ [Slowly Changing Dimensions](../slowly-changing-dimensions/)
