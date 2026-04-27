# 🔴 Amazon Redshift Setup

Configuração do Amazon Redshift como serving layer do Data Lake. Cobre criação do cluster, otimizações de distribuição e sort keys, integração com S3 via Spectrum e boas práticas de segurança.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph LAKE["S3 Data Lake"]
        A1["🟢 gold/orders/\n*.parquet"]
        A2["🟡 silver/\n*.parquet"]
    end

    subgraph REDSHIFT["Amazon Redshift Cluster"]
        direction TB
        B1["Leader Node\n(query planning)"]
        subgraph COMPUTE["Compute Nodes"]
            B2["Node 1"]
            B3["Node 2"]
            B4["Node N"]
        end
        B1 --> COMPUTE
    end

    subgraph SPECTRUM["Redshift Spectrum"]
        C1["External Tables\n(query direto no S3)"]
        C2["Glue Data Catalog"]
        C1 <--> C2
    end

    subgraph CLIENTS["Consumers"]
        D1["BI Tools\n(Metabase, QuickSight)"]
        D2["Data Scientists\n(Jupyter, SageMaker)"]
        D3["Aplicações\n(APIs internas)"]
    end

    A1 --> REDSHIFT
    A2 --> C1
    SPECTRUM --> B1
    REDSHIFT --> CLIENTS

    style A1 fill:#006400,color:#fff
    style A2 fill:#B8860B,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Arquitetura MPP do Redshift

O Redshift é um banco de dados colunar com arquitetura MPP (Massively Parallel Processing). Diferente de um banco relacional tradicional, uma query é decomposta pelo **Leader Node** em planos de execução que rodam em paralelo em todos os **Compute Nodes**. Cada Compute Node processa um subconjunto dos dados e retorna os resultados parciais para o Leader Node agregar.

Isso significa que **a performance de uma query depende diretamente de como os dados estão distribuídos entre os nós**. Distribuição mal feita gera data skew, onde um nó faz 90% do trabalho enquanto os outros ficam ociosos.

### Distribution Styles — a decisão mais importante

A `DISTKEY` determina qual coluna define em qual nó cada linha vai ficar. O objetivo é garantir que dados que serão JOINados frequentemente fiquem no mesmo nó, evitando movimentação de dados pela rede (o gargalo mais caro em MPP).

| Style | Quando usar |
|---|---|
| `DISTKEY(col)` | Tabelas grandes com JOIN frequente em uma coluna específica |
| `ALL` | Tabelas de dimensão pequenas (< 1M rows) — replica em todos os nós |
| `EVEN` | Tabelas sem padrão claro de JOIN — distribuição round-robin |
| `AUTO` | Deixa o Redshift decidir — bom ponto de partida |

### Sort Keys — como o Redshift encontra dados

Sort Keys definem a ordem física dos dados em disco dentro de cada nó. O Redshift mantém metadados de min/max por bloco de 1MB. Uma query com `WHERE created_at BETWEEN '2024-01-01' AND '2024-01-31'` em uma tabela com `SORTKEY(created_at)` pula blocos inteiros sem lê-los — o equivalente a um índice em banco relacional.

**Compound Sort Key:** `SORTKEY(year, month, day)` — filtra eficientemente da esquerda para a direita. Query com só `day` sem `year` e `month` não se beneficia.

**Interleaved Sort Key:** Pesos iguais para todas as colunas do sort key — útil quando queries filtram por colunas diferentes. Custo de VACUUM maior.

### Redshift Spectrum

O Spectrum permite que o Redshift faça query **diretamente no S3**, sem necessidade de COPY. É ideal para:

- Dados históricos que não precisam de latência baixa
- Silver layer — accessible sem ocupar espaço no cluster
- Federated queries combinando dados quentes (cluster) e frios (S3)

O custo é por TB escaneado, assim como Athena. Por isso, **particionamento e Parquet são essenciais** para minimizar o scan.

---

## 📁 Estrutura de Arquivos

```
redshift-setup/
├── README.md
├── terraform/
│   ├── redshift_cluster.tf      # Cluster e configurações
│   ├── security_groups.tf       # Acesso de rede
│   └── spectrum.tf              # External schema e tables
├── sql/
│   ├── 01_create_schemas.sql    # Schemas e permissões
│   ├── 02_create_tables.sql     # Tabelas com DISTKEY e SORTKEY
│   ├── 03_spectrum_tables.sql   # External tables via Spectrum
│   ├── 04_copy_from_s3.sql      # COPY command
│   └── 05_wlm_config.sql        # Workload Management
└── python/
    └── redshift_loader.py       # Loader com COPY via boto3
```

---

## 🏗️ Terraform — Cluster Redshift

### `terraform/redshift_cluster.tf`

```hcl
# ─────────────────────────────────────────────
# Subnet Group — Redshift deve estar em VPC privada
# ─────────────────────────────────────────────
resource "aws_redshift_subnet_group" "main" {
  name       = "${var.project}-redshift-subnet-group"
  subnet_ids = var.private_subnet_ids

  tags = {
    Environment = var.environment
  }
}

# ─────────────────────────────────────────────
# Parameter Group — configurações do cluster
# ─────────────────────────────────────────────
resource "aws_redshift_parameter_group" "main" {
  name   = "${var.project}-redshift-params"
  family = "redshift-1.0"

  parameter {
    # Habilita compressão automática no COPY
    name  = "enable_user_activity_logging"
    value = "true"
  }

  parameter {
    # Necessário para queries com muitos grupos no GROUP BY
    name  = "max_concurrency_scaling_clusters"
    value = "1"
  }
}

# ─────────────────────────────────────────────
# Cluster Redshift
# ─────────────────────────────────────────────
resource "aws_redshift_cluster" "main" {
  cluster_identifier = "${var.project}-redshift"
  database_name      = "datawarehouse"
  master_username    = var.redshift_username
  master_password    = var.redshift_password  # Use AWS Secrets Manager em prod

  # ra3.xlplus: 4 vCPU, 32 GB RAM, 32 TB storage gerenciado
  # ra3 separa compute de storage — escala independentemente
  node_type       = "ra3.xlplus"
  cluster_type    = "multi-node"
  number_of_nodes = var.environment == "prod" ? 3 : 2

  # Nunca exponha o Redshift publicamente
  publicly_accessible = false

  cluster_subnet_group_name  = aws_redshift_subnet_group.main.name
  vpc_security_group_ids     = [aws_security_group.redshift.id]
  cluster_parameter_group_name = aws_redshift_parameter_group.main.name

  # Snapshots automáticos — retenção de 7 dias
  automated_snapshot_retention_period = 7
  skip_final_snapshot                 = false
  final_snapshot_identifier           = "${var.project}-final-snapshot"

  # Criptografia em repouso obrigatória
  encrypted = true

  tags = {
    Environment = var.environment
    ManagedBy   = "Terraform"
  }
}
```

---

## 🗃️ SQL — Tabelas com DISTKEY e SORTKEY

### `sql/02_create_tables.sql`

```sql
-- ─────────────────────────────────────────────
-- Tabela de Fatos: Orders
-- ─────────────────────────────────────────────
-- Decisão de design:
--   DISTKEY(customer_id): a maioria dos JOINs é com a dim_customers
--   SORTKEY(created_at): queries sempre filtram por período
-- ─────────────────────────────────────────────
CREATE TABLE gold.fact_orders (
    order_id        VARCHAR(50)     NOT NULL,
    customer_id     VARCHAR(50)     NOT NULL,
    product_id      VARCHAR(50)     NOT NULL,
    total           DECIMAL(12, 2)  NOT NULL,
    status          VARCHAR(20)     NOT NULL,
    created_at      TIMESTAMP       NOT NULL,
    _ingested_at    TIMESTAMP       DEFAULT CURRENT_TIMESTAMP
)
DISTKEY(customer_id)
COMPOUND SORTKEY(created_at, status)
ENCODE AUTO;   -- Redshift escolhe a melhor codificação por coluna

-- ─────────────────────────────────────────────
-- Dimensão: Customers
-- ─────────────────────────────────────────────
-- ALL porque é uma dimensão pequena e é JOINada por todos os nós
-- ─────────────────────────────────────────────
CREATE TABLE gold.dim_customers (
    customer_id     VARCHAR(50)     NOT NULL,
    name            VARCHAR(200)    NOT NULL,
    email           VARCHAR(200),
    segment         VARCHAR(50),
    created_at      TIMESTAMP,
    -- SCD Type 2: controla histórico de mudanças
    valid_from      TIMESTAMP       NOT NULL,
    valid_to        TIMESTAMP,
    is_current      BOOLEAN         DEFAULT TRUE
)
DISTSTYLE ALL
SORTKEY(customer_id);

-- ─────────────────────────────────────────────
-- COPY: forma mais eficiente de carregar dados do S3
-- ─────────────────────────────────────────────
-- O COPY usa todos os Compute Nodes em paralelo
-- Nunca use INSERT INTO para cargas em volume
-- ─────────────────────────────────────────────
COPY gold.fact_orders
FROM 's3://my-data-lake-prod/gold/orders/'
IAM_ROLE 'arn:aws:iam::123456789:role/redshift-s3-role'
FORMAT AS PARQUET
SERIALIZETOJSON;  -- Preserva tipos do Parquet

-- Atualiza estatísticas para o query planner
ANALYZE gold.fact_orders;

-- Remove espaço de linhas deletadas (necessário após DELETEs e UPDATEs)
VACUUM gold.fact_orders;
```

### `sql/03_spectrum_tables.sql`

```sql
-- ─────────────────────────────────────────────
-- External Schema: aponta para o Glue Data Catalog
-- ─────────────────────────────────────────────
CREATE EXTERNAL SCHEMA spectrum
FROM DATA CATALOG
DATABASE 'data_lake'
IAM_ROLE 'arn:aws:iam::123456789:role/redshift-spectrum-role'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

-- ─────────────────────────────────────────────
-- Federated Query: combina Silver (S3) com Gold (cluster)
-- Spectrum faz o scan no S3; resultado se junta no cluster
-- ─────────────────────────────────────────────
SELECT
    o.order_id,
    o.total,
    c.segment,
    -- Dados históricos da Silver via Spectrum
    s.raw_payload
FROM gold.fact_orders o                          -- dado quente no cluster
JOIN gold.dim_customers c ON c.customer_id = o.customer_id
LEFT JOIN spectrum.silver_orders s ON s.order_id = o.order_id  -- dado frio no S3
WHERE o.created_at >= DATEADD(day, -30, CURRENT_DATE)
  AND c.is_current = TRUE;
```

---

## 🐍 Python — Loader com COPY

### `python/redshift_loader.py`

```python
import boto3
import psycopg2
from dataclasses import dataclass


@dataclass
class RedshiftConfig:
    host: str
    port: int
    database: str
    username: str
    password: str
    iam_role: str


class RedshiftLoader:
    """
    Carrega dados do S3 para o Redshift via COPY command.

    O COPY é a única forma recomendada de carga em volume —
    usa todos os Compute Nodes em paralelo e é 10-100x mais rápido
    que INSERT row-by-row.
    """

    def __init__(self, config: RedshiftConfig):
        self.config = config
        self._conn = None

    def _get_connection(self):
        if not self._conn or self._conn.closed:
            self._conn = psycopg2.connect(
                host=self.config.host,
                port=self.config.port,
                database=self.config.database,
                user=self.config.username,
                password=self.config.password,
                # SSL obrigatório — Redshift rejeita conexões sem SSL por default
                sslmode="require",
            )
        return self._conn

    def copy_from_s3(
        self,
        target_table: str,
        s3_path: str,
        file_format: str = "PARQUET",
        truncate_first: bool = False,
    ) -> int:
        """
        Executa COPY do S3 para a tabela alvo.

        Args:
            target_table: schema.table_name
            s3_path: s3://bucket/prefix/
            file_format: PARQUET, CSV, JSON, AVRO
            truncate_first: limpa a tabela antes de carregar (full refresh)

        Returns:
            Número de linhas carregadas
        """
        conn = self._get_connection()

        with conn.cursor() as cur:
            if truncate_first:
                print(f"🗑️  Truncando {target_table}...")
                cur.execute(f"TRUNCATE TABLE {target_table}")

            copy_sql = f"""
                COPY {target_table}
                FROM '{s3_path}'
                IAM_ROLE '{self.config.iam_role}'
                FORMAT AS {file_format}
                STATUPDATE ON
                COMPUPDATE ON
            """

            print(f"📥 Iniciando COPY: {s3_path} → {target_table}")
            cur.execute(copy_sql)

            # Conta linhas afetadas via stl_load_commits
            cur.execute(f"""
                SELECT SUM(loaded_rows)
                FROM stl_load_commits
                WHERE table_id = (
                    SELECT id FROM stv_tbl_perm
                    WHERE name = '{target_table.split(".")[-1]}'
                )
                AND query = pg_last_query_id()
            """)

            rows_loaded = cur.fetchone()[0] or 0
            conn.commit()

            print(f"✅ COPY concluído: {rows_loaded:,} linhas carregadas")
            return rows_loaded

    def run_maintenance(self, table: str):
        """VACUUM + ANALYZE após cargas grandes — melhora performance de queries."""
        conn = self._get_connection()
        with conn.cursor() as cur:
            print(f"🔧 Rodando VACUUM em {table}...")
            cur.execute(f"VACUUM {table}")

            print(f"📊 Rodando ANALYZE em {table}...")
            cur.execute(f"ANALYZE {table}")

            conn.commit()
            print("✅ Manutenção concluída")


# ─────────────────────────────────────────────
# Uso
# ─────────────────────────────────────────────
if __name__ == "__main__":
    config = RedshiftConfig(
        host="my-cluster.abc123.us-east-1.redshift.amazonaws.com",
        port=5439,
        database="datawarehouse",
        username="admin",
        password="...",  # Use AWS Secrets Manager
        iam_role="arn:aws:iam::123456789:role/redshift-s3-role",
    )

    loader = RedshiftLoader(config)

    loader.copy_from_s3(
        target_table="gold.fact_orders",
        s3_path="s3://my-data-lake-prod/gold/orders/",
        file_format="PARQUET",
    )

    loader.run_maintenance("gold.fact_orders")
```

---

## ✅ Checklist de Produção

- [ ] Cluster em VPC privada — sem acesso público
- [ ] SSL habilitado para todas as conexões
- [ ] Credentials no AWS Secrets Manager (não em variáveis de ambiente)
- [ ] DISTKEY validada com `SVV_TABLE_INFO` e `STL_QUERY`
- [ ] VACUUM agendado semanalmente (Redshift não tem auto-vacuum como Postgres)
- [ ] Workload Management (WLM) configurado para separar cargas pesadas de queries interativas
- [ ] Snapshots automáticos habilitados
- [ ] Monitoramento de `STL_WLM_QUERY` para identificar queries lentas
- [ ] Concurrency Scaling habilitado para picos de acesso

---

## 🔗 Próximo Módulo

→ [02 — Data Ingestion & Storage](../../02-data-ingestion-storage/) — Padrões de ingestão batch e streaming com Python, Spark e Kafka
