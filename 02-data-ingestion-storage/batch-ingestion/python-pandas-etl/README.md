# 🐍 Python ETL com Pandas

Pipeline de ingestão batch construído com Python e Pandas seguindo padrões de produção: logging estruturado, retry com backoff exponencial, idempotência, validação de schema e observabilidade.

---

## 📐 Arquitetura

```mermaid
flowchart TD
    subgraph SOURCES["📥 Sources"]
        A1["REST API"]
        A2["PostgreSQL"]
        A3["CSV / SFTP"]
    end

    subgraph PIPELINE["⚙️ ETL Pipeline"]
        direction TB
        B1["Extractor\n(coleta + retry)"]
        B2["Validator\n(schema + regras)"]
        B3["Transformer\n(limpeza + enriquecimento)"]
        B4["Loader\n(escrita idempotente)"]
        B5["Notifier\n(alertas + métricas)"]

        B1 --> B2 --> B3 --> B4 --> B5
    end

    subgraph STORAGE["🗄️ Bronze — S3"]
        C1["orders/year=2024/month=01/\n{hash}.json"]
    end

    subgraph OBS["📊 Observabilidade"]
        D1["CloudWatch Logs"]
        D2["Pipeline Metrics\n(registros, erros, latência)"]
    end

    SOURCES --> B1
    B4 --> C1
    B5 --> D1 & D2

    style C1 fill:#8B0000,color:#fff
```

---

## 🧠 Conceitos Fundamentais

### Por que Python + Pandas para ingestão batch?

Pandas não é a ferramenta certa para escala — Spark existe para isso. Mas Pandas é a escolha ideal quando o volume está na casa de milhares a poucos milhões de registros por execução, a transformação é simples e a equipe precisa de algo que rode sem infraestrutura de cluster.

A maioria dos pipelines em produção não precisa de Spark. O erro comum é otimizar prematuramente para escala. Use Pandas até doer — e quando doer, você terá dados reais para justificar a migração.

### Idempotência — a propriedade mais importante de um pipeline

Um pipeline idempotente pode ser executado múltiplas vezes sobre os mesmos dados e sempre produz o mesmo resultado, sem duplicação. Em produção, re-execuções acontecem constantemente: falhas de rede, deploys, backfills. Um pipeline não-idempotente transforma re-execução em problema.

A implementação mais simples é usar um hash do conteúdo como nome do arquivo. Se o mesmo dado for processado duas vezes, o arquivo sobrescreve a si mesmo com conteúdo idêntico.

### Retry com Backoff Exponencial

Chamadas a APIs e bancos de dados falham. A questão não é se vão falhar, mas quando. Retry ingênuo (tenta 3 vezes em sequência rápida) piora a situação em casos de sobrecarga. Backoff exponencial com jitter espaça as tentativas de forma crescente e adiciona aleatoriedade para evitar que múltiplos workers retomem ao mesmo tempo — o chamado "thundering herd".

```
Tentativa 1: falhou → aguarda 1s
Tentativa 2: falhou → aguarda 2s + jitter
Tentativa 3: falhou → aguarda 4s + jitter
Tentativa 4: falhou → aguarda 8s + jitter → lança exceção
```

### Logging Estruturado

Logs em texto livre são ilegíveis em escala. Logging estruturado em JSON permite filtrar, agregar e criar alertas no CloudWatch, Datadog ou qualquer ferramenta de observabilidade sem parsing manual.

---

## 📁 Estrutura de Arquivos

```
python-pandas-etl/
├── README.md
├── pipeline/
│   ├── extractor.py        # Coleta de dados com retry
│   ├── validator.py        # Validação de schema e regras
│   ├── transformer.py      # Limpeza e enriquecimento
│   ├── loader.py           # Escrita idempotente no S3
│   ├── notifier.py         # Métricas e alertas
│   └── runner.py           # Orquestração do pipeline
├── config/
│   └── pipeline_config.yaml
└── tests/
    └── test_transformer.py
```

---

## 🐍 Código — Pipeline Completo

### `pipeline/extractor.py` — Coleta com retry e backoff

```python
import time
import random
import logging
import requests
import pandas as pd
from typing import Optional
from functools import wraps


logger = logging.getLogger(__name__)


def retry_with_backoff(max_retries: int = 4, base_delay: float = 1.0):
    """
    Decorator de retry com backoff exponencial e jitter.

    O jitter (aleatoriedade) é essencial em sistemas distribuídos —
    evita que múltiplos workers sincronizem as retentativas e
    sobrecarreguem a fonte simultaneamente (thundering herd problem).
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except (requests.exceptions.RequestException, Exception) as e:
                    if attempt == max_retries - 1:
                        logger.error(
                            "Max retries reached",
                            extra={"function": func.__name__, "error": str(e), "attempts": attempt + 1}
                        )
                        raise

                    # Backoff exponencial: 1s, 2s, 4s, 8s...
                    delay = base_delay * (2 ** attempt) + random.uniform(0, 1)
                    logger.warning(
                        "Attempt failed, retrying",
                        extra={"function": func.__name__, "attempt": attempt + 1, "retry_in": round(delay, 2)}
                    )
                    time.sleep(delay)
        return wrapper
    return decorator


class APIExtractor:
    """
    Extrai dados de uma REST API com paginação automática,
    retry transparente e logging estruturado.
    """

    def __init__(self, base_url: str, api_key: str, timeout: int = 30):
        self.base_url = base_url
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        })
        self.timeout = timeout

    @retry_with_backoff(max_retries=4, base_delay=1.0)
    def _fetch_page(self, endpoint: str, page: int, page_size: int) -> dict:
        """Busca uma página de dados com retry automático."""
        response = self.session.get(
            f"{self.base_url}/{endpoint}",
            params={"page": page, "page_size": page_size},
            timeout=self.timeout,
        )
        response.raise_for_status()
        return response.json()

    def extract(self, endpoint: str, page_size: int = 500) -> pd.DataFrame:
        """
        Extrai todos os registros de um endpoint com paginação automática.

        Continua buscando páginas até receber uma resposta vazia —
        funciona com qualquer API que siga o padrão de paginação por offset.
        """
        all_records = []
        page = 1

        logger.info("Starting extraction", extra={"endpoint": endpoint, "page_size": page_size})

        while True:
            response = self._fetch_page(endpoint, page, page_size)
            records = response.get("data", [])

            if not records:
                break

            all_records.extend(records)
            logger.info(
                "Page extracted",
                extra={"endpoint": endpoint, "page": page, "records": len(records), "total": len(all_records)}
            )

            # Se retornou menos que o page_size, é a última página
            if len(records) < page_size:
                break

            page += 1

        logger.info(
            "Extraction complete",
            extra={"endpoint": endpoint, "total_records": len(all_records), "pages": page}
        )

        return pd.DataFrame(all_records)
```

### `pipeline/validator.py` — Validação de schema e regras de negócio

```python
import pandas as pd
import logging
from dataclasses import dataclass, field


logger = logging.getLogger(__name__)


@dataclass
class ValidationResult:
    is_valid: bool
    total_records: int
    valid_records: int
    invalid_records: int
    errors: list[str] = field(default_factory=list)

    @property
    def error_rate(self) -> float:
        return self.invalid_records / self.total_records if self.total_records > 0 else 0


class OrderValidator:
    """
    Valida o schema e regras de negócio de um DataFrame de pedidos.

    Separar validação de transformação é uma decisão de design importante:
    permite rejeitar dados corrompidos antes de qualquer processamento
    e gera relatórios de qualidade independentes do pipeline.
    """

    # Schema esperado: coluna → tipo pandas
    REQUIRED_SCHEMA = {
        "order_id":    "object",
        "customer_id": "object",
        "total":       "float64",
        "status":      "object",
        "created_at":  "object",
    }

    VALID_STATUSES = {"pending", "processing", "delivered", "cancelled", "refunded"}

    def validate(self, df: pd.DataFrame, error_threshold: float = 0.05) -> tuple[pd.DataFrame, ValidationResult]:
        """
        Valida o DataFrame e retorna apenas os registros válidos.

        O threshold de erro é um parâmetro de negócio: 5% de registros
        inválidos pode ser aceitável em uma fonte, mas crítico em outra.
        Expô-lo como parâmetro evita hardcode de decisões de negócio no código.

        Returns:
            (df_valid, ValidationResult) — dado limpo + relatório de qualidade
        """
        errors = []
        mask_valid = pd.Series([True] * len(df), index=df.index)

        # 1. Verifica colunas obrigatórias
        missing_cols = set(self.REQUIRED_SCHEMA.keys()) - set(df.columns)
        if missing_cols:
            raise ValueError(f"Schema inválido — colunas ausentes: {missing_cols}")

        # 2. order_id não pode ser nulo (chave primária)
        mask_null_id = df["order_id"].isna()
        if mask_null_id.any():
            errors.append(f"{mask_null_id.sum()} registros sem order_id")
            mask_valid &= ~mask_null_id

        # 3. total deve ser positivo
        df["total"] = pd.to_numeric(df["total"], errors="coerce")
        mask_invalid_total = df["total"].isna() | (df["total"] <= 0)
        if mask_invalid_total.any():
            errors.append(f"{mask_invalid_total.sum()} registros com total inválido (nulo ou ≤ 0)")
            mask_valid &= ~mask_invalid_total

        # 4. status deve estar no domínio esperado
        mask_invalid_status = ~df["status"].str.lower().isin(self.VALID_STATUSES)
        if mask_invalid_status.any():
            invalid_values = df.loc[mask_invalid_status, "status"].unique().tolist()
            errors.append(f"{mask_invalid_status.sum()} registros com status inválido: {invalid_values}")
            mask_valid &= ~mask_invalid_status

        # 5. customer_id não pode ser nulo
        mask_null_customer = df["customer_id"].isna()
        if mask_null_customer.any():
            errors.append(f"{mask_null_customer.sum()} registros sem customer_id")
            mask_valid &= ~mask_null_customer

        df_valid = df[mask_valid].copy()

        result = ValidationResult(
            is_valid=True,
            total_records=len(df),
            valid_records=len(df_valid),
            invalid_records=len(df) - len(df_valid),
            errors=errors,
        )

        # Alerta se taxa de erro ultrapassar o threshold
        if result.error_rate > error_threshold:
            result.is_valid = False
            logger.error(
                "Validation failed — error rate above threshold",
                extra={
                    "error_rate": f"{result.error_rate:.1%}",
                    "threshold": f"{error_threshold:.1%}",
                    "errors": errors,
                }
            )
        else:
            logger.info(
                "Validation passed",
                extra={
                    "valid": result.valid_records,
                    "invalid": result.invalid_records,
                    "error_rate": f"{result.error_rate:.1%}",
                }
            )

        return df_valid, result
```

### `pipeline/transformer.py` — Limpeza e enriquecimento

```python
import pandas as pd
import hashlib
import json
import logging
from datetime import datetime


logger = logging.getLogger(__name__)


class OrderTransformer:
    """
    Aplica limpeza, padronização e enriquecimento ao DataFrame de pedidos.

    Transformações são puras (sem side effects) e determinísticas —
    o mesmo input sempre produz o mesmo output, facilitando testes unitários.
    """

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        logger.info("Starting transformation", extra={"records": len(df)})

        result = (
            df
            .pipe(self._normalize_types)
            .pipe(self._clean_strings)
            .pipe(self._add_partitioning_columns)
            .pipe(self._add_audit_columns)
            .pipe(self._add_content_hash)
            .pipe(self._remove_duplicates)
        )

        logger.info("Transformation complete", extra={"records_out": len(result)})
        return result

    def _normalize_types(self, df: pd.DataFrame) -> pd.DataFrame:
        """Garante tipos corretos independente do que veio da fonte."""
        df["total"]      = pd.to_numeric(df["total"], errors="coerce").round(2)
        df["created_at"] = pd.to_datetime(df["created_at"], utc=True, errors="coerce")
        df["order_id"]   = df["order_id"].astype(str)
        df["customer_id"] = df["customer_id"].astype(str)
        return df

    def _clean_strings(self, df: pd.DataFrame) -> pd.DataFrame:
        """Padroniza campos string: lowercase, trim de espaços."""
        str_cols = ["status", "order_id", "customer_id"]
        for col in str_cols:
            df[col] = df[col].str.strip().str.lower()
        return df

    def _add_partitioning_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Adiciona colunas de partição no padrão Hive.
        Athena, Glue e Spark as usam para partition pruning automático.
        """
        df["year"]  = df["created_at"].dt.year
        df["month"] = df["created_at"].dt.month
        df["day"]   = df["created_at"].dt.day
        return df

    def _add_audit_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Rastreabilidade: quando e por qual pipeline o dado foi processado."""
        df["_processed_at"]  = datetime.utcnow().isoformat()
        df["_pipeline_name"] = "orders-bronze-ingestion"
        df["_schema_version"] = "1.0"
        return df

    def _add_content_hash(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Hash MD5 do conteúdo por linha — chave para idempotência.
        O mesmo registro sempre gera o mesmo hash, independente de quando foi processado.
        """
        business_cols = ["order_id", "customer_id", "total", "status", "created_at"]

        df["_content_hash"] = df[business_cols].apply(
            lambda row: hashlib.md5(
                json.dumps(row.astype(str).to_dict(), sort_keys=True).encode()
            ).hexdigest(),
            axis=1,
        )
        return df

    def _remove_duplicates(self, df: pd.DataFrame) -> pd.DataFrame:
        """Remove duplicatas mantendo o registro mais recente por order_id."""
        before = len(df)
        df = df.sort_values("created_at", ascending=False).drop_duplicates(subset=["order_id"])
        dropped = before - len(df)

        if dropped > 0:
            logger.warning("Duplicates removed", extra={"count": dropped})

        return df
```

### `pipeline/loader.py` — Escrita idempotente no S3

```python
import boto3
import pandas as pd
import logging
from io import BytesIO


logger = logging.getLogger(__name__)


class S3Loader:
    """
    Escreve DataFrames no S3 em formato JSON ou Parquet
    com particionamento Hive e idempotência garantida por hash.
    """

    def __init__(self, bucket: str, region: str = "us-east-1"):
        self.bucket = bucket
        self.s3 = boto3.client("s3", region_name=region)

    def write_bronze(self, df: pd.DataFrame, source: str) -> list[str]:
        """
        Escreve registros no Bronze como JSON (formato original preservado).

        Cada registro vira um arquivo separado nomeado pelo seu content_hash —
        isso garante idempotência: reprocessar o mesmo dado sobrescreve
        o arquivo com conteúdo idêntico, sem criar duplicatas.
        """
        written_keys = []

        for _, row in df.iterrows():
            s3_key = (
                f"bronze/{source}/"
                f"year={row['year']}/"
                f"month={row['month']:02d}/"
                f"day={row['day']:02d}/"
                f"{row['_content_hash']}.json"
            )

            self.s3.put_object(
                Bucket=self.bucket,
                Key=s3_key,
                Body=row.to_json(force_ascii=False, date_format="iso"),
                ContentType="application/json",
            )
            written_keys.append(s3_key)

        logger.info(
            "Bronze write complete",
            extra={"source": source, "files_written": len(written_keys), "bucket": self.bucket}
        )

        return written_keys

    def write_parquet(self, df: pd.DataFrame, prefix: str) -> str:
        """
        Escreve DataFrame como Parquet no S3 — usado para camadas Silver e Gold.
        Parquet com Snappy: ~75% menor que CSV, leitura colunar, tipagem forte.
        """
        buffer = BytesIO()
        df.to_parquet(buffer, engine="pyarrow", compression="snappy", index=False)
        buffer.seek(0)

        s3_key = f"{prefix}/data.parquet"
        self.s3.put_object(Bucket=self.bucket, Key=s3_key, Body=buffer.getvalue())

        logger.info("Parquet write complete", extra={"key": s3_key, "size_mb": round(buffer.tell() / 1e6, 2)})
        return s3_key
```

### `pipeline/runner.py` — Orquestração do pipeline

```python
import logging
import json
import time
from datetime import datetime

from .extractor import APIExtractor
from .validator import OrderValidator
from .transformer import OrderTransformer
from .loader import S3Loader


# Logging estruturado em JSON — compatível com CloudWatch, Datadog, etc.
logging.basicConfig(
    level=logging.INFO,
    format='{"time": "%(asctime)s", "level": "%(levelname)s", "msg": "%(message)s", %(extra)s}',
)
logger = logging.getLogger(__name__)


def run_orders_pipeline(config: dict) -> dict:
    """
    Orquestra o pipeline completo de ingestão de pedidos.

    Retorna um dicionário de métricas para uso pelo orquestrador
    (Airflow XCom, Prefect state, etc.)
    """
    start_time = time.time()
    run_id = datetime.utcnow().strftime("%Y%m%d_%H%M%S")

    logger.info("Pipeline started", extra={"run_id": run_id, "source": "orders-api"})

    try:
        # 1. Extração
        extractor = APIExtractor(
            base_url=config["api_base_url"],
            api_key=config["api_key"],
        )
        df_raw = extractor.extract(endpoint="orders", page_size=500)

        # 2. Validação — falha rápido se dados estiverem corrompidos
        validator = OrderValidator()
        df_valid, validation_result = validator.validate(df_raw, error_threshold=0.05)

        if not validation_result.is_valid:
            raise ValueError(
                f"Validation failed: {validation_result.error_rate:.1%} error rate. "
                f"Errors: {validation_result.errors}"
            )

        # 3. Transformação
        transformer = OrderTransformer()
        df_transformed = transformer.transform(df_valid)

        # 4. Carga
        loader = S3Loader(bucket=config["s3_bucket"])
        written_keys = loader.write_bronze(df_transformed, source="orders")

        # Métricas finais
        elapsed = round(time.time() - start_time, 2)
        metrics = {
            "run_id": run_id,
            "status": "success",
            "elapsed_seconds": elapsed,
            "records_extracted": len(df_raw),
            "records_valid": validation_result.valid_records,
            "records_invalid": validation_result.invalid_records,
            "error_rate": validation_result.error_rate,
            "files_written": len(written_keys),
        }

        logger.info("Pipeline completed", extra=metrics)
        return metrics

    except Exception as e:
        elapsed = round(time.time() - start_time, 2)
        logger.error(
            "Pipeline failed",
            extra={"run_id": run_id, "error": str(e), "elapsed_seconds": elapsed}
        )
        raise


# ─────────────────────────────────────────────
# Execução local ou via Airflow PythonOperator
# ─────────────────────────────────────────────
if __name__ == "__main__":
    import os

    config = {
        "api_base_url": os.getenv("API_BASE_URL"),
        "api_key":      os.getenv("API_KEY"),
        "s3_bucket":    os.getenv("S3_BUCKET"),
    }

    metrics = run_orders_pipeline(config)
    print(json.dumps(metrics, indent=2))
```

---

## 🧪 Testes — `tests/test_transformer.py`

```python
import pytest
import pandas as pd
from pipeline.transformer import OrderTransformer
from pipeline.validator import OrderValidator


@pytest.fixture
def sample_df():
    return pd.DataFrame([
        {"order_id": "ORD-001", "customer_id": "C-1", "total": 150.0, "status": "delivered", "created_at": "2024-01-15T10:00:00Z"},
        {"order_id": "ORD-002", "customer_id": "C-2", "total": 89.99, "status": "PENDING",   "created_at": "2024-01-15T11:00:00Z"},
        {"order_id": "ORD-003", "customer_id": "C-3", "total": -5.0,  "status": "delivered", "created_at": "2024-01-15T12:00:00Z"},
        {"order_id": None,      "customer_id": "C-4", "total": 200.0, "status": "delivered", "created_at": "2024-01-15T13:00:00Z"},
    ])


def test_validator_removes_invalid_records(sample_df):
    validator = OrderValidator()
    df_valid, result = validator.validate(sample_df, error_threshold=1.0)

    # Deve remover total negativo e order_id nulo
    assert len(df_valid) == 2
    assert result.invalid_records == 2


def test_transformer_normalizes_status(sample_df):
    transformer = OrderTransformer()
    validator = OrderValidator()

    df_valid, _ = validator.validate(sample_df, error_threshold=1.0)
    df_transformed = transformer.transform(df_valid)

    # Status deve estar em lowercase após transformação
    assert all(df_transformed["status"].str.islower())


def test_transformer_adds_partition_columns(sample_df):
    transformer = OrderTransformer()
    validator = OrderValidator()

    df_valid, _ = validator.validate(sample_df, error_threshold=1.0)
    df_transformed = transformer.transform(df_valid)

    assert "year" in df_transformed.columns
    assert "month" in df_transformed.columns
    assert "day" in df_transformed.columns


def test_content_hash_is_deterministic(sample_df):
    """O mesmo dado deve sempre gerar o mesmo hash — garantia de idempotência."""
    transformer = OrderTransformer()
    validator = OrderValidator()

    df_valid, _ = validator.validate(sample_df, error_threshold=1.0)
    run1 = transformer.transform(df_valid.copy())
    run2 = transformer.transform(df_valid.copy())

    assert list(run1["_content_hash"]) == list(run2["_content_hash"])
```

---

## ✅ Checklist de Produção

- [ ] Retry com backoff exponencial em todas as chamadas externas
- [ ] Threshold de erro configurável por pipeline (não hardcoded)
- [ ] Logging estruturado em JSON (sem `print()` em produção)
- [ ] Testes unitários cobrindo validador e transformer
- [ ] Credenciais via variáveis de ambiente ou Secrets Manager (nunca no código)
- [ ] Pipeline retorna métricas para o orquestrador
- [ ] Hash de conteúdo validado em cenário de reprocessamento
- [ ] Timeout configurado em todas as chamadas HTTP

---

## 🔗 Próximo Submódulo

→ [Spark Ingestion](../spark-ingestion/) — Ingestão distribuída para volumes que Pandas não aguenta
