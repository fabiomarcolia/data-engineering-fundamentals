# 🥤 Soda Core

Qualidade de dados com Soda Core: checks declarativos em YAML, integração com dbt e alertas automáticos — uma alternativa mais simples ao Great Expectations para times que preferem configuração sobre código.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph CHECKS["📋 Soda Checks (YAML)"]
        C1["checks for orders:\n- row_count > 0\n- missing_count(order_id) = 0\n- duplicate_count(order_id) = 0\n- freshness(created_at) < 24h"]
    end

    subgraph SODA["☁️ Soda Core"]
        S1["Scanner\n(executa checks)"]
        S2["SodaCL\n(linguagem declarativa)"]
        S3["Soda Cloud\n(dashboard + alertas)"]
        S1 <--> S2
        S1 --> S3
    end

    subgraph DW["🏛️ Data Warehouse"]
        D1["Snowflake / BigQuery\n/ Redshift / DuckDB"]
    end

    subgraph ACTIONS["📢 Ações"]
        A1["✅ Passou: pipeline continua"]
        A2["❌ Falhou: alerta Slack\n+ pipeline para"]
    end

    CHECKS --> S1
    S1 --> DW
    S1 --> ACTIONS

    style A1 fill:#006400,color:#fff
    style A2 fill:#8B0000,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Soda vs Great Expectations — quando usar cada um

**Great Expectations:** mais poderoso e flexível, ideal para validações complexas com lógica Python customizada, geração de Data Docs HTML detalhados e integração profunda com Airflow. Curva de aprendizado maior.

**Soda Core:** checks declarativos em YAML — qualquer analista de dados escreve sem saber Python. Sintaxe limpa, fácil de revisar em PR, integração nativa com dbt via `soda-dbt`. Ideal para times que querem qualidade de dados sem overhead de engenharia.

A regra prática: se o time de analytics escreve os checks (não só engenharia), use Soda. Se os checks exigem lógica Python complexa, use GX.

### SodaCL — a linguagem de checks

SodaCL (Soda Checks Language) é YAML com semântica específica para qualidade de dados. Cada bloco `checks for <table>` define validações para uma tabela. Os checks são declarativos — você diz o que deve ser verdade, não como verificar.

### Scan — a execução dos checks

Um `Scan` conecta ao warehouse, executa os checks e retorna resultados com três estados: `pass`, `warn` e `fail`. O estado `warn` permite alertar sem bloquear o pipeline; `fail` bloqueia e aciona alertas críticos.

---

## 📁 Estrutura

```
soda-core/
├── README.md
├── checks/
│   ├── orders_checks.yml        # Checks da tabela de pedidos
│   ├── customers_checks.yml     # Checks da tabela de clientes
│   └── freshness_checks.yml     # SLAs de freshness por tabela
├── configuration/
│   └── soda_config.yml          # Conexão com o warehouse
└── scan_runner.py               # Script Python que executa os scans
```

---

## ⚙️ Configuração

### `configuration/soda_config.yml`

```yaml
data_sources:
  snowflake_analytics:
    type: snowflake
    username: ${SNOWFLAKE_USER}
    password: ${SNOWFLAKE_PASSWORD}
    account: ${SNOWFLAKE_ACCOUNT}
    database: analytics
    warehouse: transforming
    role: transformer
    schema: marts

soda_cloud:
  host: cloud.soda.io
  api_key_id: ${SODA_API_KEY_ID}
  api_key_secret: ${SODA_API_KEY_SECRET}
```

---

## 🗃️ Checks em YAML

### `checks/orders_checks.yml`

```yaml
# Checks declarativos para a tabela fct_orders
# Qualquer pessoa do time consegue ler, entender e modificar

checks for fct_orders:

  # ── Completude ──
  - row_count > 0:
      name: "Tabela não está vazia"
      fail: when row_count = 0

  - missing_count(order_id) = 0:
      name: "order_id sem valores nulos"

  - missing_count(customer_id) = 0:
      name: "customer_id sem valores nulos"

  - missing_count(order_total_brl) = 0:
      name: "total sem valores nulos"

  # ── Unicidade ──
  - duplicate_count(order_id) = 0:
      name: "order_id sem duplicatas"
      fail: when duplicate_count > 0

  # ── Validade ──
  - invalid_count(order_status) = 0:
      name: "Status dentro do domínio esperado"
      valid values:
        - pending
        - processing
        - delivered
        - cancelled
        - refunded

  - min(order_total_brl) >= 0:
      name: "Total de pedidos nunca negativo"

  - max(order_total_brl) < 100000:
      name: "Nenhum pedido acima de R$100.000"
      fail: when max > 100000
      warn: when max > 50000

  # ── Volume ──
  # Detecta truncamentos acidentais ou falhas de ingestão
  - row_count between 1000 and 10000000:
      name: "Volume dentro do range esperado"
      warn: when not between 5000 and 5000000
      fail: when not between 1000 and 10000000

  # ── Freshness ──
  # SLA: dados de pedidos nunca devem ter mais de 24h de atraso
  - freshness(created_at_utc) < 24h:
      name: "Dados não têm mais de 24h de atraso"
      warn: when > 12h
      fail: when > 24h

  # ── Consistência com outra tabela ──
  - values in (customer_id) must exist in dim_customers (customer_id):
      name: "Todos os customer_id existem na dimensão de clientes"
      warn: when not between 0% and 1%  # tolerância de 1% para clientes deletados (LGPD)
      fail: when > 5%

  # ── Check customizado com SQL ──
  - failed rows:
      name: "Pedidos entregues não têm total negativo"
      fail query: |
        SELECT order_id, order_total_brl, order_status
        FROM fct_orders
        WHERE order_status = 'delivered'
          AND order_total_brl < 0
```

### `checks/freshness_checks.yml`

```yaml
# SLAs de freshness por tabela — monitoramento de pipeline

checks for stg_orders:
  - freshness(created_at_utc) < 6h:
      name: "Staging de pedidos atualizado nas últimas 6h"
      warn: when > 3h
      fail: when > 6h

checks for stg_customers:
  - freshness(updated_at_utc) < 24h:
      name: "Staging de clientes atualizado nas últimas 24h"
      fail: when > 24h

checks for fct_orders:
  - freshness(created_at_utc) < 24h:
      name: "Fatos de pedidos atualizados nas últimas 24h"
      warn: when > 12h
      fail: when > 24h

checks for rpt_revenue_daily:
  - freshness(_dbt_updated_at) < 26h:
      name: "Relatório de receita atualizado (considera janela de 2h de execução do dbt)"
      fail: when > 26h
```

### `checks/customers_checks.yml`

```yaml
checks for dim_customers:

  - row_count > 0

  - duplicate_count(customer_id) = 0:
      name: "Sem customer_id duplicado na dimensão atual"
      filter: is_current = TRUE

  - missing_count(customer_segment) = 0:
      name: "Todo cliente tem segmento definido"
      filter: is_current = TRUE

  - invalid_count(customer_segment) = 0:
      name: "Segmento dentro dos valores aceitos"
      valid values: [VIP, High Value, Mid Value, Low Value]

  # Monitora deriva de distribuição — detecta bug de segmentação
  - anomaly detection for row_count:
      name: "Volume de clientes ativos sem variação anômala"
      filter: is_current = TRUE
```

---

## 🐍 Scan Runner

### `scan_runner.py`

```python
from soda.scan import Scan
import os
import logging
from datetime import datetime


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def run_soda_scan(
    data_source: str,
    checks_file: str,
    fail_on_error: bool = True,
) -> dict:
    """
    Executa um Soda scan e retorna o resultado.

    Args:
        data_source: nome da fonte configurada no soda_config.yml
        checks_file: caminho para o arquivo de checks YAML
        fail_on_error: se True, lança exceção em caso de falha

    Returns:
        Dicionário com resultados do scan
    """
    scan = Scan()
    scan.set_verbose(False)
    scan.set_data_source_name(data_source)

    # Carrega configuração de conexão
    scan.add_configuration_yaml_file("configuration/soda_config.yml")

    # Carrega checks
    scan.add_sodacl_yaml_file(checks_file)

    # Metadados para rastreabilidade no Soda Cloud
    scan.set_scan_definition_name(f"scan_{checks_file.split('/')[-1].replace('.yml', '')}")

    logger.info(f"Iniciando scan: {checks_file} em {data_source}")
    start_time = datetime.now()

    scan.execute()

    elapsed = (datetime.now() - start_time).seconds

    # Extrai resultados
    has_errors   = scan.has_error_logs()
    has_failures = scan.has_check_fails()
    has_warnings = scan.has_check_warns()

    results = {
        "checks_file":    checks_file,
        "data_source":    data_source,
        "elapsed_seconds": elapsed,
        "has_errors":     has_errors,
        "has_failures":   has_failures,
        "has_warnings":   has_warnings,
        "status":         "failed" if (has_errors or has_failures) else "passed",
    }

    if has_warnings:
        logger.warning(f"⚠️  Scan com warnings: {checks_file}")

    if has_failures or has_errors:
        logger.error(f"❌ Scan falhou: {checks_file}")
        if fail_on_error:
            raise ValueError(f"Soda scan failed for {checks_file}. Check Soda Cloud for details.")
    else:
        logger.info(f"✅ Scan passou ({elapsed}s): {checks_file}")

    return results


def run_all_checks(data_source: str = "snowflake_analytics") -> list[dict]:
    """Roda todos os checks em sequência."""
    checks_files = [
        "checks/freshness_checks.yml",   # Freshness primeiro — falha rápido se dados velhos
        "checks/orders_checks.yml",
        "checks/customers_checks.yml",
    ]

    results = []
    for checks_file in checks_files:
        try:
            result = run_soda_scan(data_source, checks_file, fail_on_error=False)
            results.append(result)
        except Exception as e:
            logger.error(f"Erro ao executar {checks_file}: {e}")
            results.append({"checks_file": checks_file, "status": "error", "error": str(e)})

    # Falha se qualquer scan falhou
    failed = [r for r in results if r["status"] in ("failed", "error")]
    if failed:
        raise ValueError(f"{len(failed)} scan(s) falharam: {[r['checks_file'] for r in failed]}")

    return results


# ─────────────────────────────────────────────
# Uso
# ─────────────────────────────────────────────
if __name__ == "__main__":
    results = run_all_checks()
    print(f"\n✅ Todos os {len(results)} scans passaram")
```

---

## 🔄 Integração com Airflow

```python
# Em um DAG Airflow — soda como task de qualidade pós-dbt
from airflow.operators.python import PythonOperator

def run_soda_quality_checks(**context):
    from scan_runner import run_all_checks
    run_all_checks(data_source="snowflake_analytics")

quality_checks = PythonOperator(
    task_id="soda_quality_checks",
    python_callable=run_soda_quality_checks,
)

# Ordem: dbt build → qualidade → notificação
dbt_build >> quality_checks >> notify_success
```

---

## ✅ Checklist de Produção

- [ ] `freshness` checks como primeiros a rodar — falha rápida para dados desatualizados
- [ ] `warn` configurado abaixo do `fail` para alertas preventivos
- [ ] Checks versionados no Git — alterações passam por PR review
- [ ] Soda Cloud conectado para histórico de resultados e alertas Slack
- [ ] Scan como task Airflow DEPOIS do dbt build, não antes
- [ ] `failed rows` query para checks que precisam retornar evidências

---

## 🔗 Próximo Submódulo

→ [dbt Tests Advanced](../dbt-tests-advanced/)
