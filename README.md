# Pipeline ETL Medallion — E-commerce Brasileño

Pipeline de datos que procesa 6 CSVs de e-commerce (clientes, productos, órdenes, items, pagos, reseñas) con la arquitectura **Medallion (Bronze / Silver / Gold)**, observabilidad en cada etapa y cuarentena de registros inválidos.

> Para el enunciado original de la prueba ver el historial de Git (commit inicial).

---

## Cómo ejecutarlo

### Con Docker (recomendado)

```bash
docker compose up pipeline    # corre Bronze → Silver → Gold y termina
docker compose up jupyter     # levanta JupyterLab en http://localhost:8888
```

El servicio `pipeline` deposita los Parquet en `./data/{bronze,silver,gold,quality}/` (volumen montado). El servicio `jupyter` arranca sin token y sirve el notebook `pipeline_walkthrough.ipynb`.

Para correr los tests dentro del contenedor:

```bash
docker compose run --rm pipeline pytest -q
```

### Localmente (sin Docker)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,notebook]"
python -m pipeline.main
pytest -q
```

Variables de entorno:

| Variable | Default | Descripción |
|---|---|---|
| `DATA_ROOT` | `./data` | Raíz de las capas Bronze/Silver/Gold/quality |

---

## Arquitectura

```
data/raw/*.csv
      │
      ▼   ingesta + metadata (_source_file, _ingested_at)
┌─────────────┐
│   BRONZE    │  Parquet 1:1 con raw + DQ: row_count, null, duplicate por PK
└─────────────┘
      │
      ▼   dedupe + normalize + reglas de negocio
┌─────────────┐    ┌──────────────────────┐
│   SILVER    │ ─► │ silver/*_rejects.pq  │ cuarentena con reject_reason
└─────────────┘    └──────────────────────┘
      │              DQ: row_count, reject:<reason>, null/duplicate post-clean
      ▼
┌─────────────┐
│    GOLD     │  4 tablas analíticas + DQ: row_count, null, non_negative
└─────────────┘
      │
      ▼
data/quality/dq_report.parquet   (DQ acumulado de las 3 etapas)
```

### Tablas Gold

| Tabla | Granularidad | Métricas |
|---|---|---|
| `gold_sales_by_state` | `state` | `revenue`, `n_orders`, `avg_ticket` (solo `delivered`) |
| `gold_product_performance` | `product_id` | `revenue`, `units_sold`, `avg_score`, `cancel_rate` |
| `gold_customer_segments` | `customer_id` | RFM: `recency_days`, `frequency`, `monetary`, `r/f/m_score`, `rfm_score`, `segment` (`Champions`/`Loyal`/`At Risk`/`Lost`) |
| `gold_monthly_kpis` | `year_month` | `revenue`, `n_orders`, `n_cancellations`, `avg_review_score` |

---

## Decisiones de diseño

### Stack: Polars + DuckDB + PyArrow

- **Polars** para todas las transformaciones (Bronze, Silver, Gold). Razones: expresiones type-safe, lazy evaluation opcional, escritura nativa de Parquet, rendimiento muy superior a Pandas en este volumen (~70k filas totales). Las APIs son declarativas, lo que facilita auditar la lógica de limpieza.
- **DuckDB** para consultas SQL ad-hoc en el notebook sobre los Parquet. Permite mostrar el mismo dato desde dos paradigmas (DataFrame y SQL) sin volver a cargar.
- **PyArrow** como motor Parquet por debajo.

No se usó Pandas para evitar coerción implícita de tipos y `apply` lentos.

### Cuarentena en `*_rejects.parquet`

Cada tabla Silver tiene su par `silver/<tabla>_rejects.parquet` con todos los registros descartados + una columna `reject_reason`. Esto da:

- **Trazabilidad completa**: ningún registro se pierde silenciosamente.
- **Auditoría**: el evaluador puede inspeccionar exactamente qué se descartó y por qué.
- **Iteración rápida**: si una regla está demasiado agresiva, se ve al instante revisando los rejects.

### Reglas de Silver (resumen)

| Tabla | Rechazos | Normalizaciones |
|---|---|---|
| `customers` | email no matchea regex; state ∉ 27 siglas BR; duplicados PK | trim + lowercase email, trim + uppercase state, parsea `created_at` |
| `products` | `price ≤ 0`; duplicados PK | `category` null → `'unknown'` |
| `orders` | status ∉ set válido; `order_date` null; FK rota a customers; duplicados PK | lowercase + trim status, parsea las 3 fechas |
| `order_items` | `quantity ≤ 0`; `unit_price` null; FK rota a orders/products | — |
| `payments` | `payment_type` ∉ set válido (descarta `bitcoin`); `amount ≤ 0`; FK rota a orders | lowercase + trim payment_type |
| `reviews` | score ∉ [1,5]; FK rota a orders; duplicados PK | parsea `created_at`, mantiene `title`/`comment` nulos |

Los valores válidos (`VALID_ORDER_STATUS`, `VALID_PAYMENT_TYPES`, `VALID_BRAZIL_STATES`, etc.) viven en `src/pipeline/config.py` — no hay magic strings dispersas.

### DQ Report único y acumulado

`data/quality/dq_report.parquet` con schema fijo:

```
check_name | table | column | records_checked | records_failed | pct_failed | stage | executed_at
```

Una sola tabla para los 3 stages permite responder en una sola query: *"¿cuál es la columna con peor calidad de todo el pipeline?"*. El `executed_at` se inyecta a nivel del `QualityReporter` (no se llama `datetime.now()` dentro de funciones puras) para que los tests sean deterministas.

### Funciones puras + orquestadores aislados

Cada capa expone:
- `silver_<tabla>(bronze_df, ...) → (silver_df, rejects_df)`: pura, testeable sin IO.
- `run_<capa>(reporter)`: orquesta IO + DQ.

Esta separación facilita testear la lógica sin tocar el filesystem y reusar las funciones desde un notebook o un job de Spark/Dask si fuera necesario.

---

## Estructura del repo

```
.
├── Dockerfile, docker-compose.yml, pyproject.toml
├── src/pipeline/
│   ├── config.py        # PATHS, constantes (regex, sets válidos)
│   ├── io_utils.py      # read_csv, read/write_parquet
│   ├── quality.py       # DQCheck + primitivas + QualityReporter
│   ├── bronze.py        # ingesta raw → bronze
│   ├── silver.py        # limpieza → silver + rejects
│   ├── gold.py          # agregaciones → 4 tablas analíticas
│   └── main.py          # orquestador end-to-end
├── tests/               # 39 tests: unitarios + integración E2E
│   ├── conftest.py      # fixtures + isolated_paths
│   ├── test_quality.py, test_bronze.py, test_silver.py, test_gold.py
│   └── test_pipeline.py # E2E con CSVs sintéticos
├── notebooks/
│   ├── pipeline_walkthrough.ipynb   # walkthrough ejecutado
│   └── _build_walkthrough.py        # generador reproducible del notebook
└── data/
    ├── raw/             # CSVs originales
    ├── bronze/          # *.parquet
    ├── silver/          # *.parquet + *_rejects.parquet
    ├── gold/            # gold_*.parquet
    └── quality/         # dq_report.parquet
```

---

## Tests

```bash
pytest -q     # 39 tests, ~0.25s
```

| Archivo | Tests | Cubre |
|---|---|---|
| `test_quality.py` | 17 | cada primitiva DQ, `_pct`, `QualityReporter` (add/add_many/flush/append/empty), schema invariante |
| `test_bronze.py` | 2 | metadata de ingesta + escritura Parquet + emisión DQ |
| `test_silver.py` | 10 | `_split` con masks que contienen nulls, `_split_by_fk`, cada función `silver_<tabla>` |
| `test_gold.py` | 6 | invariantes de agregación (sum total = sum por estado), no-negatividad, segmentos RFM válidos |
| `test_pipeline.py` | 4 | **E2E**: corre las 3 capas sobre CSVs sintéticos vía la fixture `isolated_paths`; valida invariante `bronze = silver + rejects + duplicados` por tabla |

Linter: `ruff check src tests` (configurado en `pyproject.toml` con `E, F, I, UP, B, SIM`).

---

## Observabilidad: cómo consultar la calidad

```python
import polars as pl
dq = pl.read_parquet("data/quality/dq_report.parquet")

# ¿Qué tabla tiene la peor tasa de fallas en Silver?
dq.filter(pl.col("stage") == "silver").sort("pct_failed", descending=True).head(5)

# ¿Cuántos registros se descartaron por razón en Silver?
dq.filter(pl.col("check_name").str.starts_with("reject:")).select(
    "table", "check_name", "records_failed", "pct_failed"
)
```

El notebook `pipeline_walkthrough.ipynb` muestra estas consultas con gráficos.

---

## Mejoras con más tiempo

- **Orquestador**: hoy `main.py` corre las capas en serie. Migrar a Prefect/Dagster permitiría reintentos, scheduling, lineage visual y backfills selectivos por capa.
- **Tests de propiedad** con Hypothesis sobre las funciones `silver_<tabla>` para generar DataFrames aleatorios con shapes válidos y verificar invariantes (ej: ningún registro aparece simultáneamente en silver y rejects).
- **DQ con umbrales y alertas**: hoy se persiste el reporte; faltaría una capa que falle el pipeline si `pct_failed > X%` en checks críticos (ej: FK customers > 10%). Great Expectations o Soda Core encajan acá.
- **Schema registry / contracts**: validar el schema de los CSVs con Pandera o Pydantic antes de Bronze para detectar drift de la fuente.
- **Particionamiento**: hoy Bronze/Silver/Gold son un único Parquet por tabla. Para datasets reales convendría particionar por `year_month` para queries selectivas baratas.
- **CDC / incrementalidad**: hoy todo es full-refresh; un Bronze idempotente con `_ingested_at` + watermark permitiría incrementales.
- **Métricas Gold adicionales**: cohort analysis de retención, LTV por segmento RFM, contribución de freight al revenue.
