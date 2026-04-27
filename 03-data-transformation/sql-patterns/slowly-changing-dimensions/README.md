# 📅 Slowly Changing Dimensions (SCD)

Implementação dos tipos SCD mais usados em produção: Type 1 (sobrescreve), Type 2 (histórico completo) e Type 4 (tabela de histórico separada) — com SQL puro e com dbt snapshots.

---

## 📐 Comparação dos Tipos

```mermaid
flowchart TD
    subgraph SCD1["SCD Type 1 — Sobrescreve"]
        A1["UPDATE simples\nNão preserva histórico\nUso: dados que nunca precisam de histórico\n(endereço, telefone)"]
    end

    subgraph SCD2["SCD Type 2 — Histórico Completo"]
        B1["INSERT nova linha\n+ UPDATE valid_to da anterior\nPreserva histórico completo\nUso: segmento, categoria, preço"]
        B2["Colunas adicionadas:\nvalid_from, valid_to,\nis_current, surrogate_key"]
    end

    subgraph SCD4["SCD Type 4 — Tabela de Histórico"]
        C1["Tabela principal: estado atual\nTabela histórico: todas as versões\nUso: alto volume de mudanças"]
    end

    SCD1 --> |"Simples mas sem auditoria"| SCD2
    SCD2 --> |"Complexo mas completo"| SCD4
```

---

## 🧠 Conceitos Fundamentais

### Por que SCD importa em Data Warehousing

Imagine analisar a receita por segmento de cliente. Se um cliente mudou de "Mid Value" para "VIP" em março, como responder: "qual foi a receita deste cliente quando ele era Mid Value?"

Sem SCD Type 2, você não consegue — o segmento atual substituiu o histórico. Com SCD Type 2, você tem o registro com `segment = 'Mid Value'`, `valid_from = '2023-01-01'`, `valid_to = '2024-03-01'` e o novo registro com `segment = 'VIP'`, `valid_from = '2024-03-01'`, `valid_to = NULL`. O JOIN entre fatos e dimensão na data do pedido retorna o segmento correto naquele momento.

### A chave surrogate — por que não usar a natural

Em SCD Type 2, o mesmo `customer_id` tem múltiplas linhas. Se você usar `customer_id` como FK na tabela de fatos, qual linha representa o cliente em março de 2023?

A solução é a **chave surrogate**: um ID gerado artificialmente e único para cada versão do registro. A tabela de fatos armazena a chave surrogate (não a natural), garantindo que o JOIN sempre traga a versão correta do cliente no momento do evento.

---

## 🗃️ Código — Implementações

### SCD Type 1 — Simples sobrescrita

```sql
-- Atualiza o estado atual sem guardar histórico
-- Implementação mais simples possível

MERGE INTO dim_customers AS target
USING (
    SELECT
        customer_id,
        name,
        email,
        phone,
        CURRENT_TIMESTAMP AS updated_at
    FROM stg_customers
) AS source
ON target.customer_id = source.customer_id
WHEN MATCHED AND (
    target.name  != source.name  OR
    target.email != source.email OR
    target.phone != source.phone
) THEN
    UPDATE SET
        target.name       = source.name,
        target.email      = source.email,
        target.phone      = source.phone,
        target.updated_at = source.updated_at
WHEN NOT MATCHED THEN
    INSERT (customer_id, name, email, phone, created_at, updated_at)
    VALUES (source.customer_id, source.name, source.email, source.phone,
            CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);
```

### SCD Type 2 — Histórico completo

```sql
-- ─────────────────────────────────────────────
-- DDL: tabela de dimensão com SCD Type 2
-- ─────────────────────────────────────────────
CREATE TABLE dim_customers_scd2 (
    -- Chave surrogate: única por versão do registro
    customer_sk     BIGINT IDENTITY(1,1) PRIMARY KEY,

    -- Chave natural: identifica o cliente (não única nesta tabela)
    customer_id     VARCHAR(50)  NOT NULL,

    -- Atributos que mudam (tracked)
    customer_name   VARCHAR(200) NOT NULL,
    customer_segment VARCHAR(50),
    customer_region  VARCHAR(50),

    -- Atributos que não mudam (não tracked)
    email           VARCHAR(200),
    created_at      TIMESTAMP    NOT NULL,  -- data de cadastro original

    -- Colunas SCD2
    valid_from      TIMESTAMP    NOT NULL,
    valid_to        TIMESTAMP,              -- NULL = versão atual
    is_current      BOOLEAN      NOT NULL DEFAULT TRUE,
    version_number  INT          NOT NULL DEFAULT 1
);

-- ─────────────────────────────────────────────
-- Lógica SCD Type 2 — via MERGE em 2 passos
-- ─────────────────────────────────────────────

-- Passo 1: Fecha versões atuais que mudaram
UPDATE dim_customers_scd2 AS target
SET
    valid_to       = CURRENT_TIMESTAMP,
    is_current     = FALSE
FROM stg_customers AS source
WHERE target.customer_id = source.customer_id
  AND target.is_current = TRUE
  AND (
    target.customer_segment != source.customer_segment OR
    target.customer_region  != source.customer_region  OR
    target.customer_name    != source.customer_name
  );

-- Passo 2a: Insere novas versões para clientes que mudaram
INSERT INTO dim_customers_scd2
    (customer_id, customer_name, customer_segment, customer_region,
     email, created_at, valid_from, valid_to, is_current, version_number)
SELECT
    s.customer_id,
    s.customer_name,
    s.customer_segment,
    s.customer_region,
    s.email,
    prev.created_at,        -- preserva a data de criação original
    CURRENT_TIMESTAMP,      -- valid_from = agora
    NULL,                   -- valid_to = NULL (versão atual)
    TRUE,
    COALESCE(prev.version_number, 0) + 1
FROM stg_customers s
INNER JOIN dim_customers_scd2 prev
    ON prev.customer_id = s.customer_id
    AND prev.is_current = FALSE
    AND prev.valid_to = CURRENT_TIMESTAMP  -- fechados no passo 1
;

-- Passo 2b: Insere clientes completamente novos
INSERT INTO dim_customers_scd2
    (customer_id, customer_name, customer_segment, customer_region,
     email, created_at, valid_from, valid_to, is_current, version_number)
SELECT
    s.customer_id,
    s.customer_name,
    s.customer_segment,
    s.customer_region,
    s.email,
    CURRENT_TIMESTAMP,
    CURRENT_TIMESTAMP,
    NULL,
    TRUE,
    1
FROM stg_customers s
LEFT JOIN dim_customers_scd2 d ON d.customer_id = s.customer_id
WHERE d.customer_id IS NULL;

-- ─────────────────────────────────────────────
-- Query: JOIN correto para análise histórica
-- ─────────────────────────────────────────────

-- Receita por segmento NO MOMENTO DO PEDIDO (não o segmento atual)
SELECT
    c.customer_segment,    -- segmento na época do pedido
    DATE_TRUNC('month', o.created_at_utc) AS order_month,
    SUM(o.order_total_brl) AS revenue,
    COUNT(o.order_id)      AS orders
FROM fct_orders o
JOIN dim_customers_scd2 c
    ON c.customer_id = o.customer_id
    -- JOIN pela janela de validade, não por is_current
    AND o.created_at_utc >= c.valid_from
    AND (o.created_at_utc < c.valid_to OR c.valid_to IS NULL)
GROUP BY 1, 2
ORDER BY 2, 1;
```

### SCD Type 2 com dbt Snapshots — automático

```sql
-- snapshots/customers_snapshot.sql
-- dbt gerencia toda a lógica SCD2 automaticamente

{% snapshot customers_snapshot %}

{{
    config(
        target_schema = 'snapshots',
        unique_key    = 'customer_id',
        strategy      = 'timestamp',
        updated_at    = 'updated_at',
        -- dbt adiciona automaticamente:
        -- dbt_scd_id (surrogate key)
        -- dbt_updated_at
        -- dbt_valid_from
        -- dbt_valid_to
        -- dbt_is_deleted
    )
}}

SELECT
    customer_id,
    customer_name,
    customer_segment,
    customer_region,
    email,
    created_at,
    updated_at
FROM {{ source('postgres_app', 'customers') }}

{% endsnapshot %}
```

```sql
-- models/marts/dim_customers.sql
-- Usa o snapshot como fonte da dimensão

SELECT
    {{ dbt_utils.generate_surrogate_key(['customer_id', 'dbt_valid_from']) }} AS customer_sk,
    customer_id,
    customer_name,
    customer_segment,
    customer_region,
    email,
    created_at,
    dbt_valid_from  AS valid_from,
    dbt_valid_to    AS valid_to,
    (dbt_valid_to IS NULL) AS is_current,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY dbt_valid_from) AS version_number
FROM {{ ref('customers_snapshot') }}
```

---

## ✅ Checklist de Produção

- [ ] Chave surrogate gerada para cada versão (não usar customer_id como FK nos fatos)
- [ ] `valid_to = NULL` para registro atual — mais eficiente que usar data futura sentinel
- [ ] Índice em `(customer_id, is_current)` para lookups rápidos do estado atual
- [ ] Índice em `(customer_id, valid_from, valid_to)` para JOINs históricos
- [ ] dbt snapshot rodando antes dos modelos que dependem da dimensão

---

## 🔗 Próximo Módulo

→ [04 — Orchestration](../../../04-orchestration/)
