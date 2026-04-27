# 🌊 Dataflow Pipelines

Pipelines batch e streaming com Apache Beam no Google Cloud Dataflow: o modelo unificado que escreve uma vez e roda em batch ou streaming sem mudar o código.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Sources"]
        A1["GCS\n(arquivos Parquet/CSV)"]
        A2["Cloud Pub/Sub\n(streaming de eventos)"]
        A3["BigQuery\n(tabelas existentes)"]
        A4["Cloud Spanner\n(banco relacional)"]
    end

    subgraph BEAM["⚙️ Apache Beam Pipeline"]
        direction TB
        B1["Read\n(PCollection)"]
        B2["Transform\n(ParDo / Map / Filter)"]
        B3["Window\n(batch ou streaming)"]
        B4["GroupBy / Combine"]
        B5["Write\n(Sink)"]
        B1 --> B2 --> B3 --> B4 --> B5
    end

    subgraph DATAFLOW["☁️ Google Dataflow (Runner)"]
        direction TB
        C1["Job Manager"]
        C2["Worker Pool\n(auto-scaling)"]
        C3["Shuffle Service\n(GroupBy distribuído)"]
        C1 --> C2 --> C3
    end

    subgraph SINKS["📤 Sinks"]
        D1["BigQuery\n(tabela de destino)"]
        D2["GCS\n(Parquet particionado)"]
        D3["Cloud Pub/Sub\n(eventos processados)"]
        D4["Bigtable\n(lookup de baixa latência)"]
    end

    SOURCES --> B1
    BEAM -->|"submete job"| DATAFLOW
    B5 --> SINKS

    style D1 fill:#006400,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Por que Apache Beam?

Beam resolve um problema real de portabilidade: você escreve o pipeline uma vez e escolhe onde rodar (Dataflow, Spark, Flink, local) sem mudar o código. Mas o benefício mais importante no contexto GCP é outro: **o mesmo código de pipeline funciona em batch e streaming**.

Em Spark, você escreve código diferente para `spark.read` (batch) e `spark.readStream` (streaming). Em Beam, você escreve um pipeline que lê de uma fonte — e a fonte decide se é batch ou streaming. O mesmo pipeline que processa arquivos GCS do mês passado processa eventos do Pub/Sub em tempo real, usando exatamente o mesmo código de transformação.

### PCollection — o dado no Beam

A unidade central do Beam é a `PCollection` (Parallel Collection): uma coleção distribuída e imutável de elementos. Toda transformação recebe uma PCollection e retorna outra PCollection — similar ao RDD do Spark mas com semântica de tempo (event time, processing time) nativa.

Em batch, uma PCollection representa um dataset finito. Em streaming, representa um fluxo potencialmente infinito. As transformações intermediárias não precisam saber a diferença.

### Windows — como o Beam agrupa eventos temporais

Para computar métricas em streaming (ex: "total de pedidos nos últimos 5 minutos"), o Beam usa **Windows**: grupos de elementos baseados em tempo. Três tipos principais:

**Fixed/Tumbling:** janelas de tamanho fixo sem sobreposição — [14:00-14:05], [14:05-14:10]. Cada evento pertence a exatamente uma janela.

**Sliding:** janelas com sobreposição — "média móvel dos últimos 5 minutos, calculada a cada 1 minuto". Um evento pode pertencer a múltiplas janelas.

**Session:** janelas abertas enquanto há atividade. Fecha após um gap de inatividade. Perfeito para sessões de usuário.

### Triggers e Watermarks — quando emitir resultados

Em streaming, o Beam não sabe exatamente quando todos os eventos de uma janela chegaram. A solução é dupla:

**Watermark:** estimativa de progresso no event time. O Beam usa heurísticas (latência histórica da fonte) para estimar quando parar de esperar por eventos atrasados.

**Triggers:** definem quando emitir resultados parciais antes da janela fechar. Você pode configurar: "emite um resultado a cada 1 minuto de processing time, e emite o resultado final quando o watermark ultrapassar o final da janela".

### Autoscaling — o maior benefício operacional do Dataflow

Diferente de clusters Spark/Flink que você provisiona e gerencia, o Dataflow ajusta o número de workers automaticamente baseado no throughput. Picos de volume recebem mais workers; períodos de baixo volume reduzem para zero. Você paga apenas pelo tempo de worker utilizado.

---

## 📁 Estrutura de Arquivos

```
dataflow-pipelines/
├── README.md
├── pipelines/
│   ├── batch_etl.py            # Pipeline batch: GCS → BigQuery
│   ├── streaming_events.py     # Pipeline streaming: Pub/Sub → BigQuery
│   └── transforms/
│       ├── cleaners.py         # Transformações reutilizáveis
│       └── validators.py       # Validações como DoFns
├── tests/
│   └── test_transforms.py      # Testes com TestPipeline (sem Dataflow)
└── deploy/
    └── submit_job.sh           # Script de submissão ao Dataflow
```

---

## 🐍 Código — Pipelines Apache Beam

### `pipelines/batch_etl.py` — GCS → BigQuery

```python
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions, StandardOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
from apache_beam.io import ReadFromText
import json
import logging
from dataclasses import dataclass, asdict
from datetime import datetime


logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# DoFn: unidade atômica de transformação no Beam
# Equivalente ao map/flatMap do Spark, mas com estado e side outputs
# ─────────────────────────────────────────────
class ParseOrderFn(beam.DoFn):
    """
    Parseia uma linha JSON e emite para o output correto.

    Beam suporta múltiplos outputs de um mesmo DoFn via tagged outputs:
    - Output principal: registros válidos
    - Side output 'invalid': registros com erro de parsing
    """

    INVALID_TAG = beam.pvalue.TaggedOutput('invalid')

    def process(self, element: str, *args, **kwargs):
        try:
            record = json.loads(element)

            # Validação básica
            if not record.get("order_id"):
                yield self.INVALID_TAG, {"raw": element, "error": "missing order_id"}
                return

            if float(record.get("total", 0)) <= 0:
                yield self.INVALID_TAG, {"raw": element, "error": "invalid total"}
                return

            # Normalização
            yield {
                "order_id":    str(record["order_id"]),
                "customer_id": str(record["customer_id"]),
                "total":       float(record["total"]),
                "status":      record.get("status", "").lower().strip(),
                "created_at":  record.get("created_at"),
                "created_date": record.get("created_at", "")[:10],  # Coluna de partição BQ
                "_processed_at": datetime.utcnow().isoformat(),
            }

        except (json.JSONDecodeError, KeyError, ValueError) as e:
            yield self.INVALID_TAG, {"raw": element, "error": str(e)}


class EnrichWithSegmentFn(beam.DoFn):
    """
    Enriquece o registro com o segmento do cliente.

    Em produção, aqui você pode fazer:
    - Lookup em memória (side input com tabela de referência)
    - Chamada a um serviço externo (com cache local no worker)
    - Join com outra PCollection via CoGroupByKey
    """

    def setup(self):
        """Chamado uma vez por worker ao iniciar — carregue dados de referência aqui."""
        # Em produção: self.segments = load_from_gcs("gs://bucket/segments.json")
        self.segments = {
            "high_value": ["CUST-001", "CUST-002"],
            "vip": ["CUST-VIP-001"],
        }

    def process(self, element: dict, *args, **kwargs):
        customer_id = element.get("customer_id", "")
        total = element.get("total", 0)

        # Segmentação por valor total (simplificado)
        if total >= 5000:
            segment = "VIP"
        elif total >= 1000:
            segment = "High Value"
        elif total >= 200:
            segment = "Mid Value"
        else:
            segment = "Low Value"

        yield {**element, "customer_segment": segment}


def run_batch_pipeline(argv=None):
    """
    Pipeline batch: lê arquivos JSON do GCS, limpa, enriquece e escreve no BigQuery.

    Beam determina automaticamente o grau de paralelismo baseado no tamanho
    dos arquivos e no número de workers disponíveis.
    """
    # ── Configuração ──
    pipeline_options = PipelineOptions(argv)
    gcp_options = pipeline_options.view_as(GoogleCloudOptions)
    gcp_options.project = "my-project"
    gcp_options.region = "us-central1"
    gcp_options.staging_location = "gs://my-bucket/dataflow/staging"
    gcp_options.temp_location = "gs://my-bucket/dataflow/temp"

    std_options = pipeline_options.view_as(StandardOptions)
    std_options.runner = "DataflowRunner"  # Troque por "DirectRunner" para rodar local

    # ── Schema BigQuery ──
    BQ_SCHEMA = {
        "fields": [
            {"name": "order_id",          "type": "STRING",    "mode": "REQUIRED"},
            {"name": "customer_id",       "type": "STRING",    "mode": "REQUIRED"},
            {"name": "customer_segment",  "type": "STRING",    "mode": "NULLABLE"},
            {"name": "total",             "type": "FLOAT",     "mode": "REQUIRED"},
            {"name": "status",            "type": "STRING",    "mode": "REQUIRED"},
            {"name": "created_date",      "type": "DATE",      "mode": "REQUIRED"},
            {"name": "created_at",        "type": "TIMESTAMP", "mode": "NULLABLE"},
            {"name": "_processed_at",     "type": "TIMESTAMP", "mode": "NULLABLE"},
        ]
    }

    # ── Pipeline ──
    with beam.Pipeline(options=pipeline_options) as pipeline:

        # Lê arquivos JSON do GCS (suporta glob — lê múltiplos arquivos em paralelo)
        raw_lines = pipeline | "ReadFromGCS" >> ReadFromText(
            "gs://my-data-lake/bronze/orders/*.json"
        )

        # Parseia e separa válidos de inválidos (tagged outputs)
        parsed = raw_lines | "ParseOrders" >> beam.ParDo(
            ParseOrderFn()
        ).with_outputs('invalid', main='valid')

        valid_orders   = parsed.valid
        invalid_orders = parsed.invalid

        # Enriquece registros válidos
        enriched = valid_orders | "EnrichSegment" >> beam.ParDo(EnrichWithSegmentFn())

        # Escreve válidos no BigQuery
        enriched | "WriteToBigQuery" >> WriteToBigQuery(
            table="my-project:analytics.fact_orders",
            schema=BQ_SCHEMA,
            # WRITE_APPEND: adiciona às partições existentes
            # WRITE_TRUNCATE: substitui — use com cuidado em produção
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
            # Particionamento: BigQuery usa a coluna 'created_date' automaticamente
            additional_bq_parameters={"timePartitioning": {"type": "DAY", "field": "created_date"}},
        )

        # Escreve inválidos em GCS para análise (nunca descarte silenciosamente)
        invalid_orders | "WriteInvalidToGCS" >> beam.io.WriteToText(
            "gs://my-data-lake/quarantine/orders/invalid",
            file_name_suffix=".json",
            num_shards=1,
        )

    logger.info("✅ Batch pipeline complete")
```

### `pipelines/streaming_events.py` — Pub/Sub → BigQuery

```python
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows, SlidingWindows
from apache_beam.transforms.trigger import AfterWatermark, AfterProcessingTime, AccumulationMode
from apache_beam.io.gcp.pubsub import ReadFromPubSub
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
import json
import logging
from datetime import datetime


logger = logging.getLogger(__name__)


class ExtractEventTimestampFn(beam.DoFn):
    """
    Extrai o event timestamp do payload e o associa ao elemento.
    Necessário para janelas baseadas em event time — sem isso,
    o Beam usa processing time (momento de chegada ao pipeline).
    """

    def process(self, element: bytes, *args, **kwargs):
        data = json.loads(element.decode("utf-8"))
        event_ts = data.get("event_timestamp")  # milissegundos UTC

        if event_ts:
            # Associa o event time ao elemento para uso em Windows
            yield beam.window.TimestampedValue(data, event_ts / 1000.0)
        else:
            yield data


class AggregateOrdersFn(beam.CombineFn):
    """
    Agrega pedidos dentro de uma janela: count e revenue total.
    CombineFn é incremental — mais eficiente que GroupByKey + map.
    """

    def create_accumulator(self):
        return {"count": 0, "total_revenue": 0.0, "statuses": {}}

    def add_input(self, accumulator, element):
        accumulator["count"] += 1
        accumulator["total_revenue"] += float(element.get("total", 0))
        status = element.get("status", "unknown")
        accumulator["statuses"][status] = accumulator["statuses"].get(status, 0) + 1
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            merged["count"] += acc["count"]
            merged["total_revenue"] += acc["total_revenue"]
            for status, count in acc["statuses"].items():
                merged["statuses"][status] = merged["statuses"].get(status, 0) + count
        return merged

    def extract_output(self, accumulator):
        return {
            "order_count":    accumulator["count"],
            "total_revenue":  round(accumulator["total_revenue"], 2),
            "status_breakdown": json.dumps(accumulator["statuses"]),
        }


def run_streaming_pipeline(argv=None):
    """
    Pipeline streaming: Pub/Sub → agregação em janela de 5min → BigQuery.
    """
    pipeline_options = PipelineOptions(argv)
    pipeline_options.view_as(StandardOptions).streaming = True  # MODO STREAMING

    with beam.Pipeline(options=pipeline_options) as pipeline:

        # Lê eventos do Pub/Sub em tempo real
        events = (
            pipeline
            | "ReadFromPubSub" >> ReadFromPubSub(
                subscription="projects/my-project/subscriptions/orders-sub",
                with_attributes=True,
            )
            | "ExtractPayload" >> beam.Map(lambda msg: msg.data)
            | "ExtractEventTime" >> beam.ParDo(ExtractEventTimestampFn())
        )

        # ── Janela Tumbling de 5 minutos ──
        # Agrega pedidos em janelas fixas de 5 minutos por customer_id
        windowed_aggregations = (
            events
            | "ApplyWindow" >> beam.WindowInto(
                FixedWindows(5 * 60),  # 5 minutos em segundos
                trigger=AfterWatermark(
                    # Emite resultado parcial a cada 1 minuto de processing time
                    early=AfterProcessingTime(1 * 60),
                    # Emite resultado final quando o watermark ultrapassar o final da janela
                    late=AfterProcessingTime(30),  # até 30s após o watermark
                ),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                # Aceita eventos com até 60s de atraso após o watermark
                allowed_lateness=beam.transforms.window.Duration.of(60),
            )
            | "KeyByCustomer" >> beam.Map(lambda e: (e.get("customer_id"), e))
            | "GroupAndAggregate" >> beam.CombinePerKey(AggregateOrdersFn())
        )

        # Formata para BigQuery
        def format_for_bq(element, window=beam.DoFn.WindowParam):
            customer_id, agg = element
            return {
                "customer_id":     customer_id,
                "window_start":    window.start.to_utc_datetime().isoformat(),
                "window_end":      window.end.to_utc_datetime().isoformat(),
                "order_count":     agg["order_count"],
                "total_revenue":   agg["total_revenue"],
                "status_breakdown": agg["status_breakdown"],
                "_processed_at":  datetime.utcnow().isoformat(),
            }

        windowed_aggregations | "FormatForBQ" >> beam.Map(format_for_bq) | "WriteToBigQuery" >> WriteToBigQuery(
            table="my-project:analytics.orders_5min_windows",
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )
```

### `tests/test_transforms.py` — Testes sem Dataflow

```python
import unittest
import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to
from pipelines.batch_etl import ParseOrderFn
import json


class TestParseOrderFn(unittest.TestCase):
    """
    Testa DoFns localmente com TestPipeline — sem precisar do Dataflow.
    DirectRunner executa o pipeline em memória, ideal para CI/CD.
    """

    def test_valid_order_is_parsed(self):
        valid_input = json.dumps({
            "order_id": "ORD-001", "customer_id": "CUST-1",
            "total": "150.00", "status": "Delivered",
            "created_at": "2024-01-15T10:00:00Z"
        })

        with TestPipeline() as p:
            result = (
                p
                | beam.Create([valid_input])
                | beam.ParDo(ParseOrderFn()).with_outputs('invalid', main='valid')
            )

            assert_that(
                result.valid | beam.Map(lambda x: x["status"]),
                equal_to(["delivered"]),  # status deve estar lowercase
            )

    def test_missing_order_id_goes_to_invalid(self):
        invalid_input = json.dumps({
            "customer_id": "CUST-1", "total": "150.00"
            # order_id ausente
        })

        with TestPipeline() as p:
            result = (
                p
                | beam.Create([invalid_input])
                | beam.ParDo(ParseOrderFn()).with_outputs('invalid', main='valid')
            )

            # Nenhum registro válido
            assert_that(result.valid, equal_to([]))
            # Um registro inválido
            assert_that(
                result.invalid | beam.Map(lambda x: x["error"]),
                equal_to(["missing order_id"]),
            )


if __name__ == "__main__":
    unittest.main()
```

---

## 🚀 Deploy

### `deploy/submit_job.sh`

```bash
#!/bin/bash
# Submete o pipeline batch para o Dataflow

PROJECT="my-project"
REGION="us-central1"
BUCKET="gs://my-bucket"
JOB_NAME="orders-batch-etl-$(date +%Y%m%d-%H%M%S)"

python pipelines/batch_etl.py \
  --runner=DataflowRunner \
  --project=$PROJECT \
  --region=$REGION \
  --staging_location=$BUCKET/dataflow/staging \
  --temp_location=$BUCKET/dataflow/temp \
  --job_name=$JOB_NAME \
  --setup_file=./setup.py \
  # Workers
  --num_workers=2 \
  --max_num_workers=10 \
  --worker_machine_type=n1-standard-4 \
  # Autoscaling
  --autoscaling_algorithm=THROUGHPUT_BASED \
  # Custo: preemptible workers são ~80% mais baratos para batch
  --use_public_ips=false \

echo "✅ Job submetido: $JOB_NAME"
echo "   Console: https://console.cloud.google.com/dataflow/jobs/$REGION/$JOB_NAME?project=$PROJECT"
```

---

## ✅ Checklist de Produção

- [ ] Tagged outputs configurados para separar registros inválidos (nunca descarte silenciosamente)
- [ ] `DirectRunner` nos testes de CI/CD — não submeta ao Dataflow para testar
- [ ] Event time configurado para pipelines streaming (não processing time)
- [ ] Watermark e allowed_lateness definidos com base no atraso real da fonte
- [ ] Workers preemptível para jobs batch (reduz custo em ~80%)
- [ ] `max_num_workers` definido para evitar autoscaling ilimitado
- [ ] Side inputs em memória para lookups frequentes (evita chamadas externas por elemento)
- [ ] Logs estruturados — use `beam.metrics` para métricas customizadas no console

---

## 🔗 Próximo Submódulo

→ [GCS Data Lake](../gcs-data-lake/) — Data Lake no Google Cloud Storage com lifecycle e organização por camadas
