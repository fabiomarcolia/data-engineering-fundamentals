<div align="center">

# 🏗️ Data Engineering Fundamentals

**Fundamentos, padrões e cenários reais de Engenharia de Dados com Modern Data Stack**

[![Stars](https://img.shields.io/github/stars/seu-usuario/data-engineering-fundamentals?style=for-the-badge&color=FFD700)](https://github.com/seu-usuario/data-engineering-fundamentals/stargazers)
[![Forks](https://img.shields.io/github/forks/seu-usuario/data-engineering-fundamentals?style=for-the-badge&color=4A90D9)](https://github.com/seu-usuario/data-engineering-fundamentals/forks)
[![License](https://img.shields.io/github/license/seu-usuario/data-engineering-fundamentals?style=for-the-badge)](LICENSE)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Fabio-0077B5?style=for-the-badge&logo=linkedin)](https://linkedin.com/in/seu-usuario)

<br/>

> *Este repositório reúne fundamentos, padrões de design e cenários end-to-end de Engenharia de Dados.*  
> *Cada módulo é independente, documentado e rodável localmente com Docker.*

<br/>

![Data Engineering Stack](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat&logo=apachekafka&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?style=flat&logo=dbt&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Airflow-017CEE?style=flat&logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-FF9900?style=flat&logo=amazonaws&logoColor=white)
![GCP](https://img.shields.io/badge/GCP-4285F4?style=flat&logo=googlecloud&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=flat&logo=snowflake&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)

</div>

---

## 📋 Índice

- [Sobre o Repositório](#-sobre-o-repositório)
- [Arquitetura de Referência](#-arquitetura-de-referência)
- [Módulos](#-módulos)
  - [Cloud Fundamentals](#01---cloud-fundamentals)
  - [Data Ingestion & Storage](#02---data-ingestion--storage)
  - [Data Transformation & Processing](#03---data-transformation--processing)
  - [Orchestration](#04---orchestration)
  - [Modern Data Stack — Cenários End-to-End](#05---modern-data-stack--cenários-end-to-end)
  - [Data Quality & Observability](#06---data-quality--observability)
- [Como Rodar Localmente](#-como-rodar-localmente)
- [Decisões de Design](#-decisões-de-design)
- [Roadmap](#-roadmap)
- [Contribuindo](#-contribuindo)

---

## 📌 Sobre o Repositório

Este repositório foi criado para ser uma **referência prática e técnica** de Engenharia de Dados moderna. O foco não está em tutoriais introdutórios — está em **como profissionais tomam decisões de arquitetura**, quais trade-offs existem e como implementar soluções que funcionam em produção.

**Para quem é este repositório:**

- Engenheiros de Dados que querem sair do básico e entender arquiteturas modernas
- Engenheiros de Software migrando para a área de dados
- Times que querem referências para decisões técnicas

**O que você encontra aqui:**

- Exemplos com código funcional e comentado
- Docker Compose para rodar tudo localmente
- Diagramas de arquitetura com justificativas de decisão
- Padrões usados em produção: Medallion Architecture, SCD, ELT, Streaming
- Comparação de ferramentas com contexto de quando usar cada uma

---

## 🏛️ Arquitetura de Referência

A arquitetura abaixo guia a organização dos módulos e cenários deste repositório:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         SOURCES                                         │
│  Databases · APIs · SaaS · Files · Streaming Events                     │
└────────────────────────┬────────────────────────────────────────────────┘
                         │
              ┌──────────▼──────────┐
              │   INGESTION LAYER   │
              │  Airbyte · Kafka    │
              │  Python · Spark     │
              └──────────┬──────────┘
                         │
         ┌───────────────▼───────────────┐
         │        STORAGE LAYER          │
         │   Data Lake (S3 / GCS / ADLS) │
         │   ┌─────────────────────────┐ │
         │   │ BRONZE │ SILVER │ GOLD  │ │  ← Medallion Architecture
         │   └─────────────────────────┘ │
         │   Delta Lake · Iceberg        │
         └───────────────┬───────────────┘
                         │
         ┌───────────────▼───────────────┐
         │     TRANSFORMATION LAYER      │
         │   dbt · Spark · SQL Patterns  │
         │   SCD · Window Functions      │
         └───────────────┬───────────────┘
                         │
         ┌───────────────▼───────────────┐
         │      SERVING LAYER            │
         │  Snowflake · BigQuery         │
         │  Redshift · DuckDB            │
         └───────────────┬───────────────┘
                         │
         ┌───────────────▼───────────────┐
         │    CONSUMPTION LAYER          │
         │  BI Tools · APIs · ML Models  │
         └───────────────────────────────┘

         Orquestrado por: Airflow · Prefect
         Qualidade: Great Expectations · dbt Tests · Elementary
```

---

## 📦 Módulos

### 01 - Cloud Fundamentals

Configuração de infraestrutura como código (IaC) e padrões de Data Lake nos principais clouds.

| Tópico | Cloud | Descrição |
|---|---|---|
| [S3 Data Lake Setup](./01-cloud-fundamentals/aws/s3-data-lake-setup/) | AWS | Criação de Data Lake com Terraform, particionamento e lifecycle policies |
| [Glue ETL Basics](./01-cloud-fundamentals/aws/glue-etl-basics/) | AWS | Jobs Glue com PySpark, Crawlers e Data Catalog |
| [BigQuery Basics](./01-cloud-fundamentals/gcp/bigquery-basics/) | GCP | Particionamento, clustering e controle de custos no BQ |
| [Dataflow Pipelines](./01-cloud-fundamentals/gcp/dataflow-pipelines/) | GCP | Pipelines batch e streaming com Apache Beam |
| [ADLS + Synapse](./01-cloud-fundamentals/azure/adls-setup/) | Azure | Data Lake Storage Gen2 e Synapse Analytics |

**Conceitos cobertos:** IAM, Storage Classes, Lifecycle Policies, VPC, Cost Optimization

---

### 02 - Data Ingestion & Storage

Padrões de ingestão batch e streaming, com foco em confiabilidade e escalabilidade.

#### Batch Ingestion

| Tópico | Descrição |
|---|---|
| [Python ETL com Pandas](./02-data-ingestion-storage/batch-ingestion/python-pandas-etl/) | Pipeline simples com boas práticas: logging, retry, idempotência |
| [Spark Ingestion](./02-data-ingestion-storage/batch-ingestion/spark-ingestion/) | Ingestão distribuída com controle de partições e schema enforcement |
| [dbt Seeds & Sources](./02-data-ingestion-storage/batch-ingestion/dbt-seeds/) | Carregamento de dados estáticos e configuração de sources no dbt |

#### Streaming Ingestion

| Tópico | Descrição |
|---|---|
| [Kafka Basics](./02-data-ingestion-storage/streaming-ingestion/kafka-basics/) | Producers, Consumers, Topics, Partitions — conceitos fundamentais |
| [Kafka Connect + PostgreSQL](./02-data-ingestion-storage/streaming-ingestion/kafka-connect-postgres/) | CDC com Debezium: captura de mudanças do Postgres em tempo real |
| [Flink Streaming](./02-data-ingestion-storage/streaming-ingestion/flink-streaming/) | Processamento stateful, janelas de tempo e exactly-once semantics |

#### Storage Patterns

| Tópico | Descrição |
|---|---|
| [Medallion Architecture](./02-data-ingestion-storage/storage-patterns/data-lake-zones/) | Implementação prática de Bronze / Silver / Gold com Delta Lake |
| [Delta Lake Setup](./02-data-ingestion-storage/storage-patterns/delta-lake-setup/) | ACID transactions, time travel e schema evolution no Data Lake |
| [Apache Iceberg Basics](./02-data-ingestion-storage/storage-patterns/iceberg-basics/) | Table format moderno: hidden partitioning e row-level deletes |

---

### 03 - Data Transformation & Processing

Transformação de dados com foco em qualidade, performance e manutenção.

#### dbt Core

| Tópico | Descrição |
|---|---|
| [dbt Project Structure](./03-data-transformation/dbt-core/dbt-project-structure/) | Estrutura de projeto com staging, intermediate e mart layers |
| [dbt Tests & Docs](./03-data-transformation/dbt-core/dbt-tests-docs/) | Testes genéricos, singulares e documentação automatizada |
| [dbt Incremental Models](./03-data-transformation/dbt-core/dbt-incremental-models/) | Estratégias: append, merge, delete+insert — quando usar cada uma |

#### Spark Transformations

| Tópico | Descrição |
|---|---|
| [PySpark Basics](./03-data-transformation/spark-transformations/pyspark-basics/) | DataFrames, lazy evaluation, actions vs transformations |
| [Spark Optimizations](./03-data-transformation/spark-transformations/spark-optimizations/) | Partitioning, broadcast join, caching, AQE — tuning com dados reais |
| [Spark Structured Streaming](./03-data-transformation/spark-transformations/spark-streaming/) | Micro-batch e continuous processing com checkpointing |

#### SQL Patterns

| Tópico | Descrição |
|---|---|
| [Window Functions](./03-data-transformation/sql-patterns/window-functions/) | ROW_NUMBER, RANK, LAG/LEAD, Running Totals — casos de uso reais |
| [Slowly Changing Dimensions](./03-data-transformation/sql-patterns/slowly-changing-dimensions/) | SCD Type 1, 2 e 4 implementados com dbt e SQL puro |

---

### 04 - Orchestration

Orquestração de pipelines com foco em observabilidade, retry e dependências.

| Tópico | Ferramenta | Descrição |
|---|---|---|
| [Airflow Docker Setup](./04-orchestration/airflow/airflow-docker-setup/) | Airflow | Setup local com Docker Compose, CeleryExecutor e Redis |
| [DAG Patterns](./04-orchestration/airflow/dag-patterns/) | Airflow | TaskGroups, dinamic DAGs, XComs, Sensors e custom operators |
| [Airflow + dbt](./04-orchestration/airflow/airflow-dbt-integration/) | Airflow + dbt | Orquestração de modelos dbt com dependency graph e retries |
| [Prefect Basics](./04-orchestration/prefect/prefect-basics/) | Prefect | Flows, tasks, deployments e observabilidade com Prefect Cloud |

---

### 05 - Modern Data Stack — Cenários End-to-End

Cenários completos que simulam problemas reais de negócio com stack moderna.

---

#### 🛒 Cenário 1 — E-commerce Analytics

**Problema:** Uma loja online precisa consolidar dados de pedidos, produtos e usuários de múltiplas fontes para análises de receita, LTV e churn.

```
PostgreSQL ──► Airbyte ──► S3 (Bronze/Silver/Gold) ──► dbt ──► BigQuery ──► Metabase
```

**O que você aprende:**
- Configuração do Airbyte com connector PostgreSQL → S3
- Modelagem dimensional com dbt: fatos e dimensões
- Métricas de negócio: receita por canal, LTV, cohort analysis
- Dashboard operacional no Metabase

📁 [Ver Cenário 1](./05-modern-data-stack/scenario-01-e-commerce/)

---

#### ⚡ Cenário 2 — Streaming de Eventos (Clickstream)

**Problema:** Um produto digital precisa processar eventos de navegação em tempo real para detectar abandono de carrinho e alimentar personalização.

```
Python Producer ──► Kafka ──► Spark Structured Streaming ──► Delta Lake (Bronze/Silver/Gold)
```

**O que você aprende:**
- Produção de eventos com schema Avro
- Processamento de janelas de tempo (tumbling, sliding)
- Escrita transacional no Delta Lake com upserts
- Monitoramento de lag e throughput

📁 [Ver Cenário 2](./05-modern-data-stack/scenario-02-streaming-events/)

---

#### 🏠 Cenário 3 — Lakehouse Moderno

**Problema:** Time de dados quer transações ACID, time travel e schema evolution em um Data Lake sem depender de um Data Warehouse separado.

```
MinIO (S3 local) + Apache Iceberg + Spark + dbt-spark
```

**O que você aprende:**
- Diferenças práticas entre Delta Lake e Iceberg
- Time travel: auditoria e rollback de dados
- Schema evolution sem reprocessamento full
- Query engine: Spark, Trino e DuckDB no mesmo lake

📁 [Ver Cenário 3](./05-modern-data-stack/scenario-03-lakehouse/)

---

#### 🔄 Cenário 4 — ELT Pipeline Completo (mais didático)

**Problema:** Time pequeno precisa de uma stack de dados completa, moderna e de baixo custo operacional.

```
Airbyte ──► Snowflake ──► dbt (+ Elementary) ──► Metabase
             (free trial)      (data quality)     (open source)
```

**O que você aprende:**
- ELT vs ETL: por que o ELT ganhou no cloud
- dbt com testes, macros e packages (dbt-utils, dbt-expectations)
- Elementary para observabilidade de dados
- dbt docs publicado via GitHub Pages

📁 [Ver Cenário 4](./05-modern-data-stack/scenario-04-elt-pipeline/)

---

### 06 - Data Quality & Observability

Qualidade de dados como parte do pipeline, não como afterthought.

| Tópico | Ferramenta | Descrição |
|---|---|---|
| [Great Expectations](./06-data-quality-observability/great-expectations/) | GX | Expectation suites, data docs e integração com Airflow |
| [Soda Core](./06-data-quality-observability/soda-core/) | Soda | Checks YAML, alertas e integração com dbt |
| [dbt Tests Avançados](./06-data-quality-observability/dbt-tests-advanced/) | dbt | Custom tests, macros de validação e testes de freshness |

---

## 🚀 Como Rodar Localmente

**Pré-requisitos:** Docker, Docker Compose, Make, Python 3.10+

```bash
# Clone o repositório
git clone https://github.com/seu-usuario/data-engineering-fundamentals.git
cd data-engineering-fundamentals

# Entre no cenário desejado
cd 05-modern-data-stack/scenario-04-elt-pipeline

# Suba o ambiente
make up

# Verifique os serviços
make status

# Rode o pipeline completo
make run

# Acesse a documentação dbt
make docs
```

Cada módulo tem seu próprio `README.md` com instruções específicas, variáveis de ambiente e comandos disponíveis.

---

## 🧠 Decisões de Design

Algumas escolhas arquiteturais recorrentes neste repositório e o raciocínio por trás delas:

**Por que ELT ao invés de ETL?**  
No cloud, storage e compute são baratos e elásticos. Transformar dados depois de carregá-los (ELT) permite reprocessamento sem reingesta, versionamento das transformações e separação de responsabilidades entre engenharia e analytics.

**Por que dbt para transformações SQL?**  
dbt trata SQL como código: versionamento, testes, documentação e dependency graph automático. O custo de adoção é baixo e o ganho em manutenibilidade é alto.

**Por que Medallion Architecture (Bronze/Silver/Gold)?**  
Preservar os dados brutos no Bronze garante auditabilidade e reprocessamento. A separação em camadas torna o pipeline mais testável e facilita o rastreamento de problemas.

**Por que Delta Lake / Iceberg ao invés de Parquet puro?**  
ACID transactions, schema evolution e time travel são necessários em produção. Parquet puro não oferece nenhum desses mecanismos nativamente.

---

## 🗺️ Roadmap

- [x] Estrutura base do repositório
- [x] Cenário 4 — ELT Pipeline Completo
- [ ] Cenário 1 — E-commerce Analytics
- [ ] Cenário 2 — Streaming com Kafka + Spark
- [ ] Cenário 3 — Lakehouse com Iceberg
- [ ] Módulo Cloud Fundamentals (AWS)
- [ ] Módulo dbt Core completo
- [ ] Integração CI/CD com GitHub Actions
- [ ] Módulo Data Quality com Great Expectations

> 💡 Tem uma sugestão? Abra uma [Issue](https://github.com/seu-usuario/data-engineering-fundamentals/issues)

---

## 🤝 Contribuindo

Contribuições são bem-vindas. Leia o [CONTRIBUTING.md](./CONTRIBUTING.md) antes de abrir um PR.

```bash
# Instale as dependências de desenvolvimento
pip install -r requirements-dev.txt

# Configure os pre-commit hooks
pre-commit install

# Verifique o código antes de commitar
make lint
```

---

<div align="center">

**Se este repositório foi útil para você, considere deixar uma ⭐**

Feito por [Fabio](https://linkedin.com/in/seu-usuario) · [LinkedIn](https://linkedin.com/in/seu-usuario) · [Abrir Issue](https://github.com/seu-usuario/data-engineering-fundamentals/issues)

</div>
