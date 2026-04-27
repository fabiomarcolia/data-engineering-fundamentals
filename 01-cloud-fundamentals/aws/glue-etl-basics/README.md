# ⚙️ AWS Glue ETL Basics

Transformação de dados entre camadas do Data Lake usando AWS Glue com PySpark. Cobre a promoção Bronze → Silver com limpeza, validação e escrita em Parquet particionado.

---

## 📐 Arquitetura

```mermaid
flowchart LR
    subgraph LAKE_IN["S3 — Bronze"]
        A["🔴 bronze/orders/\nyear=2024/month=01/\n*.json"]
    end

    subgraph GLUE["AWS Glue"]
        direction TB
        B1["Glue Crawler\n(detecta schema)"]
        B2["Glue Data Catalog\n(metadados)"]
        B3["Glue Job — PySpark\n(transformação)"]
        B1 --> B2 --> B3
    end

    subgraph LAKE_OUT["S3 — Silver"]
        C["🟡 silver/orders/\nyear=2024/month=01/\n*.parquet"]
    end

    subgraph MONITOR["Observabilidade"]
        D1["CloudWatch Logs"]
        D2["Glue Job Metrics"]
    end

    A --> B1
    B3 --> C
    B3 --> D1 & D2

    style A fill:#8B0000,color:#fff
    style C fill:#B8860B,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### O que é o AWS Glue?

Glue é um serviço gerenciado de ETL que elimina a necessidade de provisionar e manter clusters Spark. Você escreve o job em PySpark ou Python Shell e o Glue cuida da infraestrutura — Workers, scaling e execução agendada.

O Glue tem três componentes principais que trabalham juntos:

**Glue Crawler:** Escaneia uma fonte de dados (S3, RDS, Redshift) e infere automaticamente o schema, gravando as informações no Data Catalog. É a primeira peça — sem o schema catalogado, o job não sabe o que está lendo.

**Glue Data Catalog:** Repositório central de metadados compatível com o Hive Metastore. Qualquer engine que entende Hive (Athena, EMR, Redshift Spectrum) pode usar o mesmo catálogo, evitando silos de metadados.

**Glue Job:** O job de transformação em si, rodando PySpark sob o capô. A grande vantagem é o `DynamicFrame` — uma abstração Glue que lida melhor com schemas inconsistentes que o DataFrame do Spark puro.

### Glue Workers

| Tipo | vCPU | Memória | Uso |
|---|---|---|---|
| G.1X | 4 | 16 GB | Jobs leves, desenvolvimento |
| G.2X | 8 | 32 GB | Jobs de produção padrão |
| G.4X | 16 | 64 GB | Joins pesados, datasets grandes |
| G.8X | 32 | 128 GB | Processamento intensivo |

A regra prática: **comece com G.1X e 2 workers** para desenvolvimento. Em produção, meça o tempo de execução e ajuste — o custo é por DPU-hora.

### DynamicFrame vs DataFrame

O `DynamicFrame` do Glue resolve um problema real com dados brutos: schemas inconsistentes. Um JSON que ora tem o campo `phone` como String, ora como Int, ora ausente — isso quebra um DataFrame Spark. O DynamicFrame lida com isso nativamente com o conceito de `choice`.

Para transformações complexas, converta para DataFrame, processe, e converta de volta:

```
DynamicFrame → toDF() → [transformações Spark] → fromDF() → DynamicFrame
```

---

## 📁 Estrutura de Arquivos

```
glue-etl-basics/
├── README.md
├── jobs/
│   ├── bronze_to_silver_orders.py    # Job principal
│   └── utils/
│       ├── transformations.py        # Funções de limpeza reutilizáveis
│       └── validations.py            # Regras de qualidade
├── crawlers/
│   └── setup_crawlers.py             # Criação de crawlers via boto3
└── terraform/
    ├── glue_jobs.tf                  # Infraestrutura dos jobs
    └── glue_crawlers.tf              # Infraestrutura dos crawlers
```

---

## 🐍 Glue Job — Bronze → Silver

### `jobs/bronze_to_silver_orders.py`

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, DoubleType


# ─────────────────────────────────────────────
# Inicialização — padrão obrigatório em jobs Glue
# ─────────────────────────────────────────────
args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "SOURCE_PATH",      # s3://bucket/bronze/orders/
    "TARGET_PATH",      # s3://bucket/silver/orders/
    "DATABASE_NAME",    # glue catalog database
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# ─────────────────────────────────────────────
# Leitura — DynamicFrame do S3
# ─────────────────────────────────────────────
# O DynamicFrame lida com schemas inconsistentes entre arquivos JSON
# sem falhar — fundamental para dados brutos da camada Bronze
raw_dyf = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": [args["SOURCE_PATH"]],
        # Lê recursivamente todas as partições
        "recurse": True,
    },
)

print(f"📥 Registros lidos do Bronze: {raw_dyf.count()}")

# ─────────────────────────────────────────────
# Resolução de conflitos de tipo (choice fields)
# ─────────────────────────────────────────────
# Quando um campo aparece como String em alguns registros
# e Int em outros, o Glue cria um "choice". Precisamos resolver.
resolved_dyf = ResolveChoice.apply(
    raw_dyf,
    choice="make_struct",   # cria struct com ambos os tipos
    transformation_ctx="resolve_choice",
)

# ─────────────────────────────────────────────
# Conversão para DataFrame para transformações Spark
# ─────────────────────────────────────────────
df = resolved_dyf.toDF()

# ─────────────────────────────────────────────
# Transformações Silver: limpeza e padronização
# ─────────────────────────────────────────────
silver_df = (
    df
    # Remove registros sem order_id — campo obrigatório
    .filter(F.col("order_id").isNotNull())

    # Garante tipos corretos — JSON não tem tipagem forte
    .withColumn("total", F.col("total").cast(DoubleType()))
    .withColumn("created_at", F.col("created_at").cast(TimestampType()))

    # Normaliza status para lowercase (dados brutos podem vir inconsistentes)
    .withColumn("status", F.lower(F.trim(F.col("status"))))

    # Adiciona colunas de auditoria — essencial para rastreabilidade
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_layer", F.lit("bronze"))
    .withColumn("_job_name", F.lit(args["JOB_NAME"]))

    # Colunas de partição para escrita eficiente
    .withColumn("year", F.year(F.col("created_at")))
    .withColumn("month", F.month(F.col("created_at")))
    .withColumn("day", F.dayofmonth(F.col("created_at")))

    # Remove duplicatas — Bronze pode ter reingestas
    .dropDuplicates(["order_id"])
)

# Validação básica antes de escrever
total_input = df.count()
total_output = silver_df.count()
dropped = total_input - total_output

print(f"✅ Registros válidos: {total_output}")
print(f"⚠️  Registros descartados: {dropped} ({dropped/total_input:.1%})")

# Alerta se descarte for acima do threshold esperado
if dropped / total_input > 0.05:
    print("🚨 ALERTA: Taxa de descarte acima de 5% — investigar Bronze")

# ─────────────────────────────────────────────
# Escrita — Parquet particionado na Silver
# ─────────────────────────────────────────────
silver_dyf = DynamicFrame.fromDF(silver_df, glueContext, "silver_orders")

glueContext.write_dynamic_frame.from_options(
    frame=silver_dyf,
    connection_type="s3",
    format="glueparquet",
    connection_options={
        "path": args["TARGET_PATH"],
        # Particionamento Hive — compatível com Athena e Redshift Spectrum
        "partitionKeys": ["year", "month", "day"],
    },
    format_options={
        "compression": "snappy",   # Melhor equilíbrio entre compressão e velocidade
    },
    transformation_ctx="write_silver",
)

print(f"✅ Silver escrita em: {args['TARGET_PATH']}")

# ─────────────────────────────────────────────
# Atualiza o Glue Data Catalog com novas partições
# ─────────────────────────────────────────────
# Sem isso, Athena não enxerga as novas partições automaticamente
spark.sql(f"""
    ALTER TABLE {args['DATABASE_NAME']}.silver_orders
    RECOVER PARTITIONS
""")

job.commit()
```

---

## 🏗️ Terraform — Infraestrutura dos Jobs

### `terraform/glue_jobs.tf`

```hcl
# ─────────────────────────────────────────────
# Role IAM para o Glue Job
# ─────────────────────────────────────────────
resource "aws_iam_role" "glue_job_role" {
  name = "${var.project}-glue-job-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_job_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# ─────────────────────────────────────────────
# Glue Job: Bronze → Silver
# ─────────────────────────────────────────────
resource "aws_glue_job" "bronze_to_silver_orders" {
  name     = "${var.project}-bronze-to-silver-orders"
  role_arn = aws_iam_role.glue_job_role.arn

  # Script armazenado no S3 — boa prática para versionamento
  command {
    name            = "glueetl"
    script_location = "s3://${var.scripts_bucket}/glue-jobs/bronze_to_silver_orders.py"
    python_version  = "3"
  }

  # G.1X para desenvolvimento; G.2X para produção
  worker_type       = var.environment == "prod" ? "G.2X" : "G.1X"
  number_of_workers = var.environment == "prod" ? 5 : 2
  glue_version      = "4.0"

  default_arguments = {
    "--SOURCE_PATH"              = "s3://${var.data_lake_bucket}/bronze/orders/"
    "--TARGET_PATH"              = "s3://${var.data_lake_bucket}/silver/orders/"
    "--DATABASE_NAME"            = aws_glue_catalog_database.data_lake.name
    "--enable-metrics"           = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-spark-ui"          = "true"
    # Bookmarks evitam reprocessar dados já processados (incremental automático)
    "--job-bookmark-option"      = "job-bookmark-enable"
  }

  # Retentativas em caso de falha transiente
  max_retries = 1
  timeout     = 60  # minutos
}

# ─────────────────────────────────────────────
# Trigger agendado — roda todo dia às 3h UTC
# ─────────────────────────────────────────────
resource "aws_glue_trigger" "daily_bronze_to_silver" {
  name     = "${var.project}-daily-bronze-to-silver"
  type     = "SCHEDULED"
  schedule = "cron(0 3 * * ? *)"

  actions {
    job_name = aws_glue_job.bronze_to_silver_orders.name
  }
}
```

---

## 🗃️ Setup de Crawlers via boto3

### `crawlers/setup_crawlers.py`

```python
import boto3

glue = boto3.client("glue", region_name="us-east-1")

def create_crawler(name: str, s3_path: str, database: str, role_arn: str):
    """
    Cria um Glue Crawler que detecta schema automaticamente e
    registra no Data Catalog, incluindo partições Hive.
    """
    try:
        glue.create_crawler(
            Name=name,
            Role=role_arn,
            DatabaseName=database,
            Targets={
                "S3Targets": [{
                    "Path": s3_path,
                    # Exclui arquivos temporários do Spark
                    "Exclusions": ["**/_temporary/**", "**/.spark-staging/**"],
                }]
            },
            # Detecta alterações de schema sem deletar tabelas existentes
            SchemaChangePolicy={
                "UpdateBehavior": "UPDATE_IN_DATABASE",
                "DeleteBehavior": "LOG",
            },
            # Agrupa arquivos de partições em uma única tabela
            Configuration='{"Version": 1.0, "Grouping": {"TableGroupingPolicy": "CombineCompatibleSchemas"}}',
            Schedule="cron(0 2 * * ? *)",  # 2h UTC, antes do job de transformação
        )
        print(f"✅ Crawler criado: {name}")
    except glue.exceptions.AlreadyExistsException:
        print(f"ℹ️  Crawler já existe: {name}")


# Crawlers para cada camada
ROLE_ARN = "arn:aws:iam::123456789:role/my-project-glue-job-role"
DATABASE  = "data_lake"

create_crawler("bronze-orders-crawler", "s3://my-lake/bronze/orders/", DATABASE, ROLE_ARN)
create_crawler("silver-orders-crawler", "s3://my-lake/silver/orders/", DATABASE, ROLE_ARN)
create_crawler("gold-orders-crawler",   "s3://my-lake/gold/orders/",   DATABASE, ROLE_ARN)
```

---

## ✅ Checklist de Produção

- [ ] Job Bookmarks habilitado (evita reprocessamento desnecessário)
- [ ] CloudWatch Logs habilitado para debugging
- [ ] Spark UI habilitado para análise de performance
- [ ] Schema evolution validada — o que acontece se uma coluna nova aparecer no Bronze?
- [ ] Alertas de falha configurados no CloudWatch
- [ ] Script do job versionado no S3 e no Git
- [ ] Teste de reprocessamento manual validado
- [ ] Custo de DPU monitorado por job

---

## 🔗 Próximo Módulo

→ [Redshift Setup](../redshift-setup/) — Serving layer com Amazon Redshift, Spectrum e otimizações de performance
