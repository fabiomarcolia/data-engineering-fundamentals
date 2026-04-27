# 🔷 Azure Data Lake Storage Gen2 + Synapse Analytics

Data Lake e Data Warehouse no Azure: ADLS Gen2 com hierarchical namespace, controle de acesso com RBAC e ACLs, e Synapse Analytics como engine de análise e orquestração.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Sources"]
        A1["Azure Event Hubs\n(streaming)"]
        A2["Azure SQL Database\n(transacional)"]
        A3["Blob Storage\n(arquivos)"]
        A4["APIs / SaaS\n(via ADF)"]
    end

    subgraph ADLS["🗄️ ADLS Gen2"]
        direction TB
        subgraph CONTAINERS["Containers (Filesystem)"]
            B1["bronze/\nDados brutos"]
            B2["silver/\nDados limpos"]
            B3["gold/\nModelos de negócio"]
        end
        subgraph ACCESS["Controle de Acesso"]
            C1["RBAC\n(nível de container)"]
            C2["POSIX ACLs\n(nível de arquivo/pasta)"]
        end
        CONTAINERS <--> ACCESS
    end

    subgraph SYNAPSE["🔷 Azure Synapse Analytics"]
        direction TB
        D1["Synapse Pipelines\n(orquestração ETL)"]
        D2["Spark Pools\n(transformação distribuída)"]
        D3["SQL Pools\n(DW dedicado)"]
        D4["Serverless SQL Pool\n(query direta no ADLS)"]
        D5["Synapse Link\n(analytics em dados operacionais)"]
    end

    subgraph CONSUMERS["📊 Consumers"]
        E1["Power BI"]
        E2["Azure ML"]
        E3["External Apps"]
    end

    SOURCES -->|"ADF / Event Hubs\nCapture"| ADLS
    ADLS <--> SYNAPSE
    D3 & D4 --> CONSUMERS

    style B1 fill:#8B0000,color:#fff
    style B2 fill:#B8860B,color:#fff
    style B3 fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### ADLS Gen2 — o que o torna diferente do Blob Storage padrão

ADLS Gen2 é construído sobre o Azure Blob Storage, mas habilita o **Hierarchical Namespace (HNS)** — a diferença que importa. Sem HNS, o Blob Storage é um namespace flat: `container/a/b/c.parquet` é apenas um nome de objeto com `/` no nome, não uma hierarquia real. Renomear uma "pasta" exige copiar cada objeto individualmente.

Com HNS habilitado, o ADLS Gen2 tem operações atômicas de diretório: renomear 1 TB de dados é uma operação de metadados instantânea. Isso é essencial para pipelines que usam padrões de staging (escreve em `_temp/`, renomeia para `final/` atomicamente após conclusão).

Além disso, HNS habilita controle de acesso POSIX-style (ACLs por arquivo e diretório), compatibilidade com Hadoop/Spark via ABFS driver, e performance drasticamente superior para workloads analíticos.

### RBAC vs ACLs — duas camadas de controle

O Azure tem duas formas de controlar acesso ao ADLS:

**RBAC (Role-Based Access Control):** permissões em nível de recurso (subscription, resource group, conta de storage, container). Roles comuns: `Storage Blob Data Reader`, `Storage Blob Data Contributor`, `Storage Blob Data Owner`. RBAC é avaliado **antes** das ACLs — se o RBAC nega, as ACLs não são verificadas.

**POSIX ACLs:** permissões em nível de arquivo e diretório, como em sistemas Unix. Permite granularidade que o RBAC não oferece: um pipeline pode ter permissão de escrita em `silver/orders/` mas não em `silver/customers/`. ACLs são herdadas de diretórios pai quando configuradas com `default ACLs`.

A combinação recomendada: RBAC para permissões amplas (service principals têm `Storage Blob Data Contributor` no container), ACLs para restrições finas por diretório.

### Synapse Analytics — mais que um Data Warehouse

Synapse unifica quatro capacidades que historicamente eram produtos separados:

**Synapse Pipelines:** orquestração de ETL/ELT compatível com Azure Data Factory. Interface visual + suporte a código.

**Apache Spark Pools:** clusters Spark gerenciados dentro do Synapse. Lê ADLS via ABFS driver nativo. Suporte a Delta Lake e Apache Iceberg.

**Dedicated SQL Pool:** o Azure Synapse DW clássico (MPP, similar ao Redshift). Pago por DWU (Data Warehouse Unit) mesmo quando ocioso — custo fixo. Use para queries de BI com SLA de latência.

**Serverless SQL Pool:** query direta em arquivos no ADLS com SQL, sem provisionar nada. Pago por TB escaneado (como Athena e BQ). Ideal para exploração ad-hoc e camadas Silver sem custo fixo.

### ABFS — o driver de acesso Hadoop-compatível

`abfs://container@account.dfs.core.windows.net/path` é o URI do ADLS Gen2 para Spark e Hadoop. O driver ABFS (`Azure Blob File System`) é otimizado para workloads analíticos — leitura sequencial de grandes arquivos, listing eficiente e suporte a operações atômicas do HNS.

Diferente do `wasbs://` (driver antigo do Blob Storage padrão), o ABFS faz uso total do HNS e tem performance comparável ao HDFS em benchmarks de workloads Spark.

---

## 📁 Estrutura de Arquivos

```
adls-setup/
├── README.md
├── terraform/
│   ├── adls.tf                 # Storage account + containers + ACLs
│   ├── synapse.tf              # Workspace Synapse + pools
│   └── rbac.tf                 # Atribuições de role por service principal
├── python/
│   ├── adls_client.py          # Operações ADLS com azure-storage-file-datalake
│   └── synapse_connector.py   # Leitura/escrita via Synapse Spark
└── sql/
    ├── serverless_pool.sql     # Queries no Serverless SQL Pool
    └── dedicated_pool.sql      # DDL e otimizações no Dedicated Pool
```

---

## 🏗️ Terraform

### `terraform/adls.tf`

```hcl
# ─────────────────────────────────────────────
# Storage Account com ADLS Gen2 (HNS habilitado)
# ─────────────────────────────────────────────
resource "azurerm_storage_account" "data_lake" {
  name                     = "${var.project_name}lake${var.environment}"
  resource_group_name      = var.resource_group_name
  location                 = var.location
  account_tier             = "Standard"
  account_replication_type = "LRS"   # ZRS em produção para maior resiliência
  account_kind             = "StorageV2"

  # HNS: habilita o ADLS Gen2 com hierarquia real de diretórios
  is_hns_enabled = true

  # Segurança
  enable_https_traffic_only        = true
  min_tls_version                  = "TLS1_2"
  allow_nested_items_to_be_public  = false  # Sem acesso público a nenhum objeto

  blob_properties {
    # Soft delete: recuperação de objetos deletados em até 30 dias
    delete_retention_policy {
      days = 30
    }

    # Versionamento de blobs
    versioning_enabled = true
  }

  tags = {
    environment = var.environment
    managed_by  = "terraform"
  }
}

# ─────────────────────────────────────────────
# Containers (File Systems no ADLS Gen2)
# ─────────────────────────────────────────────
resource "azurerm_storage_data_lake_gen2_filesystem" "bronze" {
  name               = "bronze"
  storage_account_id = azurerm_storage_account.data_lake.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "silver" {
  name               = "silver"
  storage_account_id = azurerm_storage_account.data_lake.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "gold" {
  name               = "gold"
  storage_account_id = azurerm_storage_account.data_lake.id
}

# ─────────────────────────────────────────────
# Lifecycle Management — migração automática por camada
# ─────────────────────────────────────────────
resource "azurerm_storage_management_policy" "data_lake_lifecycle" {
  storage_account_id = azurerm_storage_account.data_lake.id

  rule {
    name    = "bronze-to-cool"
    enabled = true
    filters {
      blob_types   = ["blockBlob"]
      prefix_match = ["bronze/"]
    }
    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than = 30   # Standard → Cool
        tier_to_archive_after_days_since_modification_greater_than = 90 # Cool → Archive
      }
      snapshot {
        delete_after_days_since_creation_greater_than = 30
      }
    }
  }

  rule {
    name    = "silver-to-cool"
    enabled = true
    filters {
      blob_types   = ["blockBlob"]
      prefix_match = ["silver/"]
    }
    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than = 60
      }
    }
  }
}
```

### `terraform/synapse.tf`

```hcl
# ─────────────────────────────────────────────
# Synapse Workspace
# ─────────────────────────────────────────────
resource "azurerm_synapse_workspace" "main" {
  name                                 = "${var.project_name}-synapse-${var.environment}"
  resource_group_name                  = var.resource_group_name
  location                             = var.location
  storage_data_lake_gen2_filesystem_id = azurerm_storage_data_lake_gen2_filesystem.gold.id
  sql_administrator_login              = var.synapse_admin_user
  sql_administrator_login_password     = var.synapse_admin_password

  identity {
    type = "SystemAssigned"
  }

  tags = {
    environment = var.environment
    managed_by  = "terraform"
  }
}

# ─────────────────────────────────────────────
# Apache Spark Pool — transformações distribuídas
# ─────────────────────────────────────────────
resource "azurerm_synapse_spark_pool" "main" {
  name                 = "sparkpool01"
  synapse_workspace_id = azurerm_synapse_workspace.main.id
  node_size_family     = "MemoryOptimized"
  node_size            = "Small"   # 8 vCores, 64 GB RAM por node

  auto_scale {
    max_node_count = 10
    min_node_count = 3
  }

  # Auto-pause: desliga o pool após 15min de inatividade
  # Economiza custo significativo em ambientes de dev
  auto_pause {
    delay_in_minutes = 15
  }

  spark_version = "3.4"

  # Bibliotecas Python pré-instaladas
  library_requirement {
    content  = file("requirements.txt")
    filename = "requirements.txt"
  }
}

# ─────────────────────────────────────────────
# Dedicated SQL Pool — Data Warehouse para BI
# ─────────────────────────────────────────────
resource "azurerm_synapse_sql_pool" "main" {
  name                 = "sqlpool01"
  synapse_workspace_id = azurerm_synapse_workspace.main.id

  # DW100c: menor unidade, ~$1.21/hora
  # Escale para DW500c, DW1000c conforme necessário
  sku_name = var.environment == "prod" ? "DW500c" : "DW100c"

  # PAUSE automático quando não há queries (economiza custo)
  # Em prod, configure janelas de pause via Azure Automation
  create_mode = "Default"
}
```

---

## 🗃️ SQL — Serverless e Dedicated Pool

### `sql/serverless_pool.sql` — Query direto no ADLS

```sql
-- ─────────────────────────────────────────────
-- Serverless SQL Pool: query direta em arquivos Parquet no ADLS
-- Sem provisionar DW, pago por TB escaneado
-- ─────────────────────────────────────────────

-- Lê Parquet da camada Silver com partition pruning automático
SELECT
    order_id,
    customer_id,
    total,
    status,
    created_at
FROM OPENROWSET(
    BULK 'https://projectlakedatalake.dfs.core.windows.net/silver/orders/**',
    FORMAT = 'PARQUET'
) AS orders_silver
WHERE filepath(1) = '2024'    -- partition pruning: year=2024
  AND filepath(2) = '01'      -- partition pruning: month=01
  AND status = 'delivered';

-- ─────────────────────────────────────────────
-- Cria External Table permanente sobre o ADLS
-- Analistas fazem SELECT como se fosse tabela normal
-- ─────────────────────────────────────────────

-- Cria credencial para acessar o ADLS
CREATE DATABASE SCOPED CREDENTIAL adls_credential
WITH IDENTITY = 'SHARED ACCESS SIGNATURE',
     SECRET = '<sas_token>';

CREATE EXTERNAL DATA SOURCE adls_silver
WITH (
    LOCATION = 'https://projectlakedatalake.dfs.core.windows.net/silver',
    CREDENTIAL = adls_credential
);

CREATE EXTERNAL FILE FORMAT parquet_format
WITH (FORMAT_TYPE = PARQUET, DATA_COMPRESSION = 'org.apache.hadoop.io.compress.SnappyCodec');

-- Tabela externa: query sem mover dados para o DW
CREATE EXTERNAL TABLE silver_orders (
    order_id    NVARCHAR(50),
    customer_id NVARCHAR(50),
    total       FLOAT,
    status      NVARCHAR(20),
    created_at  DATETIME2
)
WITH (
    DATA_SOURCE = adls_silver,
    LOCATION = 'orders/**',
    FILE_FORMAT = parquet_format
);

-- Agora analistas podem fazer:
SELECT TOP 100 * FROM silver_orders WHERE status = 'delivered';
```

### `sql/dedicated_pool.sql` — Dedicated SQL Pool

```sql
-- ─────────────────────────────────────────────
-- Dedicated SQL Pool: DW com distribuição MPP
-- Similar ao Redshift — DISTKEY/SORTKEY aqui são DISTRIBUTION e CLUSTERED INDEX
-- ─────────────────────────────────────────────

-- Tabela de fatos com distribuição por customer_id
-- e índice clusterizado por data (CCI: Clustered Columnstore Index)
CREATE TABLE gold.fact_orders
(
    order_id         NVARCHAR(50)    NOT NULL,
    customer_id      NVARCHAR(50)    NOT NULL,
    customer_segment NVARCHAR(50),
    total            DECIMAL(12, 2)  NOT NULL,
    order_status     NVARCHAR(20)    NOT NULL,
    created_date     DATE            NOT NULL,
    created_at       DATETIME2       NOT NULL
)
WITH (
    -- HASH: distribui linhas pelo hash da coluna entre os 60 nós de compute
    -- Escolha a coluna de JOIN mais frequente (JOINs na mesma coluna = sem shuffle)
    DISTRIBUTION = HASH(customer_id),

    -- CCI: Clustered Columnstore Index
    -- 5-10x mais eficiente que Row Store para queries analíticas
    -- Compressão automática de 3-5x
    CLUSTERED COLUMNSTORE INDEX
);

-- ─────────────────────────────────────────────
-- CTAS: Create Table As Select
-- Forma mais eficiente de carregar dados de outra tabela/external table
-- Usa todo o poder MPP do Dedicated Pool
-- ─────────────────────────────────────────────
CREATE TABLE gold.fact_orders_loaded
WITH (
    DISTRIBUTION = HASH(customer_id),
    CLUSTERED COLUMNSTORE INDEX
)
AS
SELECT
    order_id,
    customer_id,
    CASE
        WHEN total >= 5000 THEN 'VIP'
        WHEN total >= 1000 THEN 'High Value'
        WHEN total >= 200  THEN 'Mid Value'
        ELSE 'Low Value'
    END AS customer_segment,
    total,
    LOWER(TRIM(status)) AS order_status,
    CAST(created_at AS DATE) AS created_date,
    created_at
FROM silver_orders  -- External Table no Serverless Pool
WHERE status != 'test'
  AND total > 0;

-- ─────────────────────────────────────────────
-- Estatísticas: essencial para o Query Optimizer do Synapse
-- Sem estatísticas, o plano de execução é subótimo
-- ─────────────────────────────────────────────
CREATE STATISTICS stats_customer_id ON gold.fact_orders(customer_id);
CREATE STATISTICS stats_created_date ON gold.fact_orders(created_date);
CREATE STATISTICS stats_status ON gold.fact_orders(order_status);

-- Atualiza estatísticas após cargas grandes
UPDATE STATISTICS gold.fact_orders;
```

---

## 🐍 Python — ADLS Client

### `python/adls_client.py`

```python
from azure.storage.filedatalake import DataLakeServiceClient, FileSystemClient
from azure.identity import DefaultAzureCredential
import pandas as pd
import logging
from io import BytesIO
from datetime import datetime


logger = logging.getLogger(__name__)


class ADLSDataLakeClient:
    """
    Client para o ADLS Gen2 com:
    - Autenticação via DefaultAzureCredential (suporta managed identity em prod)
    - Upload com particionamento Hive
    - Criação automática de diretórios (HNS)
    - Leitura de Parquet para DataFrame
    """

    def __init__(self, account_name: str):
        # DefaultAzureCredential: tenta managed identity → env vars → az login
        # Em produção no Azure, usa managed identity automaticamente
        credential = DefaultAzureCredential()
        self.service_client = DataLakeServiceClient(
            account_url=f"https://{account_name}.dfs.core.windows.net",
            credential=credential,
        )

    def upload_json_to_bronze(
        self,
        filesystem: str,
        source_name: str,
        content: bytes,
        content_hash: str,
    ) -> str:
        """Upload de dado bruto para o Bronze com particionamento Hive."""
        now = datetime.utcnow()

        directory_path = (
            f"{source_name}/"
            f"year={now.year}/month={now.month:02d}/day={now.day:02d}"
        )
        file_name = f"{content_hash}.json"

        fs_client = self.service_client.get_file_system_client(filesystem)

        # Cria o diretório se não existir (operação atômica no HNS)
        dir_client = fs_client.get_directory_client(directory_path)
        dir_client.create_directory(exist_ok=True)

        file_client = dir_client.get_file_client(file_name)
        file_client.upload_data(
            content,
            overwrite=True,
            metadata={
                "source": source_name,
                "uploaded_at": now.isoformat(),
                "content_hash": content_hash,
            }
        )

        full_path = f"abfs://{filesystem}@{self.service_client.account_name}.dfs.core.windows.net/{directory_path}/{file_name}"
        logger.info(f"Uploaded: {full_path}")
        return full_path

    def upload_parquet(
        self,
        filesystem: str,
        path: str,
        df: pd.DataFrame,
    ) -> str:
        """Serializa DataFrame como Parquet e faz upload via streaming."""
        buffer = BytesIO()
        df.to_parquet(buffer, engine="pyarrow", compression="snappy", index=False)
        buffer.seek(0)

        fs_client = self.service_client.get_file_system_client(filesystem)
        file_client = fs_client.get_file_client(path)
        file_client.upload_data(buffer.read(), overwrite=True)

        full_path = f"abfs://{filesystem}@{self.service_client.account_name}.dfs.core.windows.net/{path}"
        logger.info(f"Parquet uploaded: {full_path}")
        return full_path

    def read_parquet(self, filesystem: str, path: str) -> pd.DataFrame:
        """Lê arquivo Parquet do ADLS para um DataFrame."""
        fs_client = self.service_client.get_file_system_client(filesystem)
        file_client = fs_client.get_file_client(path)

        download = file_client.download_file()
        buffer = BytesIO(download.readall())
        return pd.read_parquet(buffer)

    def set_directory_acl(
        self,
        filesystem: str,
        directory: str,
        service_principal_id: str,
        permissions: str,  # ex: "rwx" ou "r-x"
    ) -> None:
        """
        Define ACL POSIX em um diretório.
        Mais granular que RBAC — permite permissões por diretório específico.

        Args:
            permissions: string no formato Unix "rwx" (read/write/execute)
                        No ADLS: r=read, w=write, x=traverse (entrar no diretório)
        """
        fs_client = self.service_client.get_file_system_client(filesystem)
        dir_client = fs_client.get_directory_client(directory)

        acl_spec = f"user:{service_principal_id}:{permissions}"

        # set_access_control sobrescreve ACL — use update_access_control para adicionar
        dir_client.set_access_control(acl=acl_spec)
        logger.info(f"ACL set: {service_principal_id} → {permissions} on {filesystem}/{directory}")
```

---

## ✅ Checklist de Produção

- [ ] `is_hns_enabled = true` — obrigatório para ADLS Gen2 real (não apenas Blob Storage)
- [ ] `allow_nested_items_to_be_public = false` — sem objetos públicos em Data Lake
- [ ] Lifecycle Management configurado por container/camada
- [ ] Managed Identity para autenticação nos pipelines (sem secrets em código)
- [ ] Soft delete habilitado com retenção mínima de 7 dias
- [ ] ACLs POSIX configuradas por diretório para restrições finas por pipeline
- [ ] Synapse Spark Pool com auto-pause (15-30 min) em dev para economizar custo
- [ ] Dedicated SQL Pool pausado fora do horário de trabalho (Azure Automation)
- [ ] Estatísticas atualizadas após cargas grandes no Dedicated Pool
- [ ] Private Endpoints configurados — ADLS não deve ter acesso via internet pública em prod

---

## 🔗 Próximo Módulo

→ [Azure Synapse Basics](../synapse-basics/) — Deep dive em Synapse Pipelines, Spark e integração com Power BI
