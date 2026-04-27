# 🪣 GCS Data Lake

Google Cloud Storage como Data Lake: estrutura de camadas, lifecycle policies, controle de acesso com IAM e integração com BigQuery, Dataflow e Dataproc.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Sources"]
        A1["Aplicações GCP"]
        A2["Dataflow Jobs"]
        A3["Pub/Sub Export"]
        A4["Transfer Service\n(S3, on-premise)"]
    end

    subgraph GCS["🪣 GCS Data Lake"]
        direction TB
        subgraph BRONZE["🔴 Bronze Bucket\ngs://project-lake-bronze/"]
            B1["orders/year=2024/month=01/\n*.json (format original)"]
            B2["Storage Class: Standard"]
            B3["Lifecycle: → Nearline após 30d"]
        end

        subgraph SILVER["🟡 Silver Bucket\ngs://project-lake-silver/"]
            C1["orders/year=2024/month=01/\n*.parquet (limpo + tipado)"]
            C2["Storage Class: Standard"]
            C3["Lifecycle: → Nearline após 60d"]
        end

        subgraph GOLD["🟢 Gold Bucket\ngs://project-lake-gold/"]
            D1["revenue_daily/\nkpis/\ncustomer_ltv/"]
            D2["Storage Class: Standard"]
            D3["Lifecycle: → Nearline após 90d"]
        end

        BRONZE --> SILVER --> GOLD
    end

    subgraph CONSUMERS["📊 Consumers"]
        E1["BigQuery\n(External Tables)"]
        E2["Dataflow\n(pipelines ETL)"]
        E3["Dataproc\n(Spark jobs)"]
        E4["Vertex AI\n(training data)"]
    end

    SOURCES --> BRONZE
    GOLD --> CONSUMERS

    style BRONZE fill:#8B0000,color:#fff
    style SILVER fill:#B8860B,color:#fff
    style GOLD fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### GCS vs S3 — semelhanças e diferenças importantes

GCS e S3 compartilham o mesmo modelo conceitual (object storage com buckets e objetos), mas têm diferenças operacionais relevantes:

**Consistência forte:** GCS oferece consistência forte (strong consistency) para todas as operações desde 2020 — uma leitura após escrita sempre retorna o dado mais recente. S3 também é fortemente consistente desde 2020. Ambos são seguros para pipelines que leem logo após escrever.

**Storage Classes:** GCS tem quatro classes com custo decrescente e custo de acesso crescente: Standard, Nearline (acesso < 1x/mês), Coldline (acesso < 1x/trimestre) e Archive (acesso < 1x/ano). Migração entre classes é automática via lifecycle rules — sem mover dados.

**IAM vs ACL:** GCS usa o IAM do Google Cloud nativamente. Permissões em nível de bucket (recomendado) ou objeto. Uniform Bucket-Level Access desabilita ACLs por objeto e força tudo pelo IAM — mais simples e mais seguro.

**Integração GCP:** BigQuery acessa GCS via External Tables e LOAD jobs sem custo de egress dentro da mesma região. Dataflow e Dataproc leem diretamente do GCS como se fosse HDFS.

### Lifecycle Policies — custo sob controle

GCS Lifecycle rules são condições + ações definidas por bucket. A transição automática entre Storage Classes é a mais usada, mas há outras ações úteis:

- `SetStorageClass` → migra para classe mais barata
- `Delete` → remove objetos expirados
- `AbortIncompleteMultipartUpload` → remove uploads interrompidos (economiza espaço)

Condições combinam age, storage class, number of newer versions e prefixo. Exemplo: "objetos do prefixo `bronze/` com mais de 30 dias que ainda estão em Standard → migrar para Nearline".

### Object Versioning — o equivalente ao versionamento S3

Com versioning habilitado, cada sobrescrita de objeto cria uma nova versão, e a versão anterior fica acessível. Essencial para:

- Recuperação de objetos sobrescritos acidentalmente
- Auditoria de versões de arquivos de configuração
- Pipelines que substituem arquivos e precisam de rollback

Combine com lifecycle rule `Delete non-current versions after N days` para não acumular versões indefinidamente.

---

## 📁 Estrutura de Arquivos

```
gcs-data-lake/
├── README.md
├── terraform/
│   ├── buckets.tf               # Buckets por camada com lifecycle
│   ├── iam.tf                   # Permissões por service account
│   └── notifications.tf        # Pub/Sub notifications para eventos de GCS
└── python/
    ├── gcs_client.py            # Operações com GCS via google-cloud-storage
    └── bq_external_tables.py   # External tables BigQuery → GCS
```

---

## 🏗️ Terraform

### `terraform/buckets.tf`

```hcl
locals {
  buckets = {
    bronze = { prefix = "bronze", standard_days = 30,  nearline_days = 90  }
    silver = { prefix = "silver", standard_days = 60,  nearline_days = 180 }
    gold   = { prefix = "gold",   standard_days = 90,  nearline_days = 365 }
  }
}

resource "google_storage_bucket" "lake" {
  for_each = local.buckets

  name          = "${var.project_id}-lake-${each.key}"
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  # Força todo acesso pelo IAM — sem ACLs por objeto (mais seguro)
  uniform_bucket_level_access = true

  # Versionamento: recuperação de sobrescritas acidentais
  versioning {
    enabled = true
  }

  # Criptografia: chave gerenciada pelo Google (padrão)
  # Para compliance, use CMEK (Customer Managed Encryption Key)
  encryption {
    default_kms_key_name = var.kms_key_name  # null = chave Google
  }

  # Lifecycle rules por camada
  lifecycle_rule {
    condition {
      age = each.value.standard_days
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition {
      age = each.value.nearline_days
    }
    action {
      type          = "SetStorageClass"
      storage_class = "COLDLINE"
    }
  }

  # Remove versões antigas após 30 dias (controla custo de versionamento)
  lifecycle_rule {
    condition {
      age                = 30
      with_state         = "ARCHIVED"  # versões não-correntes
    }
    action {
      type = "Delete"
    }
  }

  # Limpa uploads multi-part incompletos (previne cobrança por uploads interrompidos)
  lifecycle_rule {
    condition {
      age = 1
    }
    action {
      type = "AbortIncompleteMultipartUpload"
    }
  }

  labels = {
    layer       = each.key
    environment = var.environment
    managed_by  = "terraform"
  }
}

# ─────────────────────────────────────────────
# Pub/Sub notification: evento a cada novo objeto no Bronze
# Permite acionar pipelines automaticamente sem polling
# ─────────────────────────────────────────────
resource "google_storage_notification" "bronze_new_object" {
  bucket         = google_storage_bucket.lake["bronze"].name
  payload_format = "JSON_API_V1"
  topic          = google_pubsub_topic.bronze_events.id
  event_types    = ["OBJECT_FINALIZE"]  # Dispara quando upload é concluído

  # Filtra por prefixo — só notifica sobre arquivos de pedidos
  object_name_prefix = "orders/"

  depends_on = [google_pubsub_topic_iam_binding.storage_publisher]
}
```

### `terraform/iam.tf`

```hcl
# ─────────────────────────────────────────────
# Service Account: pipeline de ingestão
# Permissão de escrita apenas no Bronze
# ─────────────────────────────────────────────
resource "google_service_account" "ingestion_pipeline" {
  account_id   = "${var.project_id}-ingestion"
  display_name = "Ingestion Pipeline SA"
}

resource "google_storage_bucket_iam_member" "ingestion_bronze_write" {
  bucket = google_storage_bucket.lake["bronze"].name
  role   = "roles/storage.objectCreator"  # Só cria, não lê nem deleta
  member = "serviceAccount:${google_service_account.ingestion_pipeline.email}"
}

# ─────────────────────────────────────────────
# Service Account: jobs de transformação (Dataflow, Dataproc)
# Lê Bronze e Silver, escreve Silver e Gold
# ─────────────────────────────────────────────
resource "google_service_account" "transform_pipeline" {
  account_id   = "${var.project_id}-transform"
  display_name = "Transformation Pipeline SA"
}

# Leitura em todas as camadas
resource "google_storage_bucket_iam_member" "transform_read" {
  for_each = { for k, v in google_storage_bucket.lake : k => v }

  bucket = each.value.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.transform_pipeline.email}"
}

# Escrita apenas em Silver e Gold
resource "google_storage_bucket_iam_member" "transform_write_silver" {
  bucket = google_storage_bucket.lake["silver"].name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.transform_pipeline.email}"
}

resource "google_storage_bucket_iam_member" "transform_write_gold" {
  bucket = google_storage_bucket.lake["gold"].name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.transform_pipeline.email}"
}

# ─────────────────────────────────────────────
# Service Account: BigQuery (External Tables e LOAD)
# Leitura em Silver e Gold
# ─────────────────────────────────────────────
resource "google_service_account" "bigquery_sa" {
  account_id   = "${var.project_id}-bigquery"
  display_name = "BigQuery Data Lake SA"
}

resource "google_storage_bucket_iam_member" "bq_read_silver" {
  bucket = google_storage_bucket.lake["silver"].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.bigquery_sa.email}"
}
```

---

## 🐍 Python — GCS Client e External Tables

### `python/gcs_client.py`

```python
from google.cloud import storage
from google.cloud.exceptions import NotFound
import logging
import hashlib
from datetime import datetime
from pathlib import Path
from io import BytesIO
import pandas as pd


logger = logging.getLogger(__name__)


class GCSDataLakeClient:
    """
    Client para operações no GCS Data Lake com:
    - Upload idempotente por hash de conteúdo
    - Particionamento automático por data
    - Streaming upload para arquivos grandes (sem carregar em memória)
    - Listagem eficiente por prefixo com paginação
    """

    def __init__(self, project_id: str):
        self.client = storage.Client(project=project_id)
        self.project_id = project_id

    def upload_to_bronze(
        self,
        bucket_name: str,
        data: bytes,
        source_name: str,
        content_type: str = "application/json",
    ) -> str:
        """
        Upload idempotente para o Bronze.
        Nome do arquivo gerado a partir do hash do conteúdo — re-uploads do mesmo
        dado sobrescrevem o mesmo arquivo sem criar duplicatas.
        """
        now = datetime.utcnow()
        content_hash = hashlib.md5(data).hexdigest()[:12]

        blob_name = (
            f"{source_name}/"
            f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
            f"{content_hash}.json"
        )

        bucket = self.client.bucket(bucket_name)
        blob = bucket.blob(blob_name)

        # Se já existe com o mesmo hash, pula o upload (idempotência)
        if blob.exists():
            logger.debug(f"Skipping existing blob: {blob_name}")
            return f"gs://{bucket_name}/{blob_name}"

        blob.upload_from_string(
            data,
            content_type=content_type,
            # Metadados para rastreabilidade
            metadata={
                "source": source_name,
                "uploaded_at": now.isoformat(),
                "content_hash": content_hash,
            }
        )

        logger.info(f"Uploaded: gs://{bucket_name}/{blob_name}")
        return f"gs://{bucket_name}/{blob_name}"

    def upload_dataframe_as_parquet(
        self,
        bucket_name: str,
        df: pd.DataFrame,
        prefix: str,
    ) -> str:
        """
        Serializa DataFrame como Parquet e faz upload via streaming.
        Mais eficiente que salvar em disco local antes de fazer upload.
        """
        buffer = BytesIO()
        df.to_parquet(buffer, engine="pyarrow", compression="snappy", index=False)
        buffer.seek(0)

        blob_name = f"{prefix}/data.parquet"
        bucket = self.client.bucket(bucket_name)
        blob = bucket.blob(blob_name)

        blob.upload_from_file(
            buffer,
            content_type="application/octet-stream",
            rewind=True,
        )

        size_mb = buffer.tell() / 1e6
        logger.info(f"Parquet uploaded: gs://{bucket_name}/{blob_name} ({size_mb:.1f} MB)")
        return f"gs://{bucket_name}/{blob_name}"

    def list_partition(self, bucket_name: str, prefix: str) -> list[str]:
        """Lista objetos em um prefixo/partição específica."""
        bucket = self.client.bucket(bucket_name)
        blobs = bucket.list_blobs(prefix=prefix)
        return [f"gs://{bucket_name}/{blob.name}" for blob in blobs]

    def get_partition_stats(self, bucket_name: str, prefix: str) -> dict:
        """Estatísticas de uma partição: tamanho, contagem de arquivos."""
        bucket = self.client.bucket(bucket_name)
        blobs = list(bucket.list_blobs(prefix=prefix))

        total_size = sum(b.size for b in blobs)
        return {
            "file_count": len(blobs),
            "total_size_mb": round(total_size / 1e6, 2),
            "avg_file_size_mb": round(total_size / len(blobs) / 1e6, 2) if blobs else 0,
        }


### `python/bq_external_tables.py` — External Tables BigQuery → GCS

```python
from google.cloud import bigquery


def create_external_table(
    project_id: str,
    dataset_id: str,
    table_id: str,
    gcs_uri: str,
    schema: list[bigquery.SchemaField],
    source_format: str = "PARQUET",
) -> bigquery.Table:
    """
    Cria External Table no BigQuery apontando para arquivos no GCS.

    Dados nunca são movidos — BigQuery lê diretamente do GCS.
    Ideal para:
    - Camada Silver: acessível sem ocupar espaço no BQ
    - Dados históricos de baixo acesso
    - Exploração antes de decidir se vale a pena materializar

    Custo: $6.25/TB escaneado (igual a query normal) + custo do GCS.
    """
    client = bigquery.Client(project=project_id)

    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    external_config = bigquery.ExternalConfig(source_format)
    external_config.source_uris = [gcs_uri]
    external_config.schema = schema

    if source_format == "PARQUET":
        external_config.parquet_options = bigquery.ParquetOptions()
        external_config.parquet_options.enable_list_inference = True

    # Hive partitioning: BigQuery detecta automaticamente colunas de partição
    # do path gs://bucket/prefix/year=2024/month=01/
    hive_partitioning = bigquery.HivePartitioningOptions()
    hive_partitioning.mode = "AUTO"
    hive_partitioning.source_uri_prefix = gcs_uri.split("*")[0]  # prefixo sem glob
    external_config.hive_partitioning = hive_partitioning

    table = bigquery.Table(table_ref, schema=schema)
    table.external_data_configuration = external_config
    table.description = f"External table apontando para {gcs_uri}"

    table = client.create_table(table, exists_ok=True)
    print(f"✅ External Table criada: {table_ref}")
    return table
```

---

## ✅ Checklist de Produção

- [ ] `uniform_bucket_level_access = true` — sem ACLs por objeto
- [ ] Lifecycle rules configuradas em todos os buckets por camada
- [ ] Versioning habilitado no Bronze (recuperação de sobrescritas)
- [ ] Service accounts separadas por responsabilidade (ingestion, transform, bigquery)
- [ ] Pub/Sub notification para acionar pipelines automaticamente no novo objeto
- [ ] Audit logs habilitados para `DATA_READ` e `DATA_WRITE` em dados sensíveis
- [ ] Criptografia CMEK configurada para dados regulados (LGPD, GDPR)
- [ ] CORS configurado se objetos forem acessados via browser

---

## 🔗 Próximo Submódulo

→ [Azure — ADLS + Synapse](../../azure/adls-setup/) — Data Lake no Azure com ADLS Gen2 e Synapse Analytics
