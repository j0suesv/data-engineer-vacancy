"""Genera notebooks/pipeline_walkthrough.ipynb. Ejecutar una vez tras cualquier cambio."""
from __future__ import annotations

from pathlib import Path

import nbformat as nbf

nb = nbf.v4.new_notebook()
cells: list = []


def md(source: str) -> None:
    cells.append(nbf.v4.new_markdown_cell(source))


def code(source: str) -> None:
    cells.append(nbf.v4.new_code_cell(source))


md(
    "# Pipeline Medallion — Walkthrough\n"
    "\n"
    "Recorrido paso a paso del ETL **Bronze → Silver → Gold** sobre los CSVs de e-commerce.\n"
    "\n"
    "El notebook asume que ya corriste el pipeline una vez:\n"
    "```\n"
    "docker compose up pipeline   # o: python -m pipeline.main\n"
    "```\n"
    "y que las capas viven en `data/{bronze,silver,gold,quality}/`.\n"
)

md("## 0. Setup")

code(
    "import os\n"
    "from pathlib import Path\n"
    "\n"
    "import duckdb\n"
    "import matplotlib.pyplot as plt\n"
    "import polars as pl\n"
    "\n"
    "DATA = Path(os.environ.get('DATA_ROOT', '../data')).resolve()\n"
    "RAW, BRONZE, SILVER, GOLD, QUALITY = (\n"
    "    DATA / 'raw', DATA / 'bronze', DATA / 'silver', DATA / 'gold', DATA / 'quality'\n"
    ")\n"
    "con = duckdb.connect()\n"
    "print('Data root:', DATA)"
)

md(
    "## 1. Raw — qué problemas trae la data\n"
    "\n"
    "Antes de transformar, perfilamos lo que llega: nulos, duplicados, fuera de rango y FK rotos.\n"
)

code(
    "tables = ['customers', 'products', 'orders', 'order_items', 'payments', 'reviews']\n"
    "raw_counts = {t: pl.read_csv(RAW / f'{t}.csv').height for t in tables}\n"
    "pl.DataFrame({'tabla': list(raw_counts), 'filas_raw': list(raw_counts.values())})"
)

code(
    "# Duplicados exactos por tabla\n"
    "rows = []\n"
    "for t in tables:\n"
    "    df = pl.read_csv(RAW / f'{t}.csv')\n"
    "    rows.append({'tabla': t, 'filas': df.height, 'duplicados_exactos': df.height - df.unique().height})\n"
    "pl.DataFrame(rows)"
)

code(
    "# Ejemplos de problemas conocidos\n"
    "products = pl.read_csv(RAW / 'products.csv')\n"
    "reviews = pl.read_csv(RAW / 'reviews.csv')\n"
    "orders = pl.read_csv(RAW / 'orders.csv')\n"
    "print('Products con price <= 0:', products.filter(pl.col('price') <= 0).height)\n"
    "print('Reviews con score fuera de [1,5]:', reviews.filter(~pl.col('score').is_between(1, 5)).height)\n"
    "print('Status en orders (valores únicos):', orders['status'].unique().to_list())"
)

md(
    "## 2. Bronze — ingesta cruda + metadata\n"
    "\n"
    "Bronze conserva los CSVs sin transformaciones de negocio. Solo agregamos `_source_file` y `_ingested_at` para trazabilidad.\n"
)

code(
    "bronze_counts = {t: pl.read_parquet(BRONZE / f'{t}.parquet').height for t in tables}\n"
    "pl.DataFrame({'tabla': list(bronze_counts), 'filas_bronze': list(bronze_counts.values())})"
)

code(
    "pl.read_parquet(BRONZE / 'customers.parquet').head(3)"
)

md(
    "## 3. Silver — limpieza con cuarentena (`*_rejects.parquet`)\n"
    "\n"
    "Cada regla rechazada se persiste con `reject_reason`. Esto permite auditoría completa: ninguna fila se pierde silenciosamente.\n"
)

code(
    "rows = []\n"
    "for t in tables:\n"
    "    b = pl.read_parquet(BRONZE / f'{t}.parquet').height\n"
    "    s = pl.read_parquet(SILVER / f'{t}.parquet').height\n"
    "    r = pl.read_parquet(SILVER / f'{t}_rejects.parquet').height\n"
    "    rows.append({\n"
    "        'tabla': t, 'bronze': b, 'silver': s, 'rejects': r,\n"
    "        'pct_descartado': round((b - s) / b * 100, 2),\n"
    "    })\n"
    "summary = pl.DataFrame(rows)\n"
    "summary"
)

code(
    "# Rejects agrupados por tabla y razón\n"
    "frames = []\n"
    "for t in tables:\n"
    "    rej = pl.read_parquet(SILVER / f'{t}_rejects.parquet')\n"
    "    if rej.height > 0:\n"
    "        frames.append(rej.select(['reject_reason']).with_columns(pl.lit(t).alias('tabla')))\n"
    "rejects_long = pl.concat(frames)\n"
    "by_reason = (\n"
    "    rejects_long.group_by(['tabla', 'reject_reason'])\n"
    "    .agg(pl.len().alias('n'))\n"
    "    .sort('n', descending=True)\n"
    ")\n"
    "by_reason"
)

code(
    "fig, ax = plt.subplots(figsize=(10, 5))\n"
    "labels = [f\"{r['tabla']}: {r['reject_reason']}\" for r in by_reason.iter_rows(named=True)]\n"
    "ax.barh(labels, by_reason['n'].to_list(), color='steelblue')\n"
    "ax.invert_yaxis()\n"
    "ax.set_xlabel('# registros rechazados')\n"
    "ax.set_title('Silver rejects por tabla y razón')\n"
    "plt.tight_layout()\n"
    "plt.show()"
)

code(
    "# Inspección concreta: 5 customers rechazados\n"
    "pl.read_parquet(SILVER / 'customers_rejects.parquet').head(5)"
)

code(
    "pl.read_parquet(SILVER / 'orders_rejects.parquet').head(5)"
)

md(
    "## 4. DQ Report — observabilidad acumulada\n"
    "\n"
    "Una única tabla (`data/quality/dq_report.parquet`) con todos los checks de Bronze + Silver + Gold.\n"
)

code(
    "dq = pl.read_parquet(QUALITY / 'dq_report.parquet')\n"
    "(\n"
    "    dq.group_by('stage')\n"
    "    .agg(pl.len().alias('checks'), pl.sum('records_failed').alias('total_failed'))\n"
    "    .sort('stage')\n"
    ")"
)

code(
    "# Top 10 checks con mayor pct_failed\n"
    "(\n"
    "    dq.sort('pct_failed', descending=True)\n"
    "    .head(10)\n"
    "    .select('stage', 'table', 'column', 'check_name', 'records_failed', 'pct_failed')\n"
    ")"
)

md(
    "## 5. Gold — tablas analíticas listas para consumo\n"
)

md("### 5.1 Top estados por revenue")

code(
    "sales = pl.read_parquet(GOLD / 'gold_sales_by_state.parquet').head(10)\n"
    "sales"
)

code(
    "fig, ax = plt.subplots(figsize=(10, 4))\n"
    "ax.bar(sales['state'].to_list(), sales['revenue'].to_list(), color='steelblue')\n"
    "ax.set_ylabel('Revenue (R$)')\n"
    "ax.set_title('Top 10 estados por revenue (delivered)')\n"
    "plt.tight_layout()\n"
    "plt.show()"
)

md("### 5.2 Top productos")

code(
    "perf = pl.read_parquet(GOLD / 'gold_product_performance.parquet').head(10)\n"
    "perf.select('product_id', 'product_name', 'category', 'revenue', 'units_sold', 'avg_score', 'cancel_rate')"
)

md("### 5.3 Segmentación RFM de clientes")

code(
    "segments = pl.read_parquet(GOLD / 'gold_customer_segments.parquet')\n"
    "seg_dist = segments.group_by('segment').agg(pl.len().alias('n_clientes')).sort('n_clientes', descending=True)\n"
    "seg_dist"
)

code(
    "colors = {'Champions': 'gold', 'Loyal': 'steelblue', 'At Risk': 'orange', 'Lost': 'gray'}\n"
    "fig, ax = plt.subplots(figsize=(7, 4))\n"
    "bars = ax.bar(\n"
    "    seg_dist['segment'].to_list(),\n"
    "    seg_dist['n_clientes'].to_list(),\n"
    "    color=[colors.get(s, 'lightgray') for s in seg_dist['segment'].to_list()],\n"
    ")\n"
    "ax.set_ylabel('# clientes')\n"
    "ax.set_title('Distribución de clientes por segmento RFM')\n"
    "for bar, v in zip(bars, seg_dist['n_clientes'].to_list()):\n"
    "    ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height(), str(v), ha='center', va='bottom')\n"
    "plt.tight_layout()\n"
    "plt.show()"
)

md("### 5.4 Evolución mensual de KPIs")

code(
    "kpis = pl.read_parquet(GOLD / 'gold_monthly_kpis.parquet').sort('year_month')\n"
    "kpis.head(6)"
)

code(
    "fig, ax = plt.subplots(figsize=(12, 4))\n"
    "x = kpis['year_month'].to_list()\n"
    "ax.plot(x, kpis['revenue'].to_list(), marker='o', color='steelblue', label='Revenue')\n"
    "ax.set_ylabel('Revenue (R$)', color='steelblue')\n"
    "ax2 = ax.twinx()\n"
    "ax2.bar(x, kpis['n_cancellations'].to_list(), alpha=0.3, color='red', label='Cancelaciones')\n"
    "ax2.set_ylabel('# cancelaciones', color='red')\n"
    "ax.set_xticks(range(len(x)))\n"
    "ax.set_xticklabels(x, rotation=45, ha='right')\n"
    "ax.set_title('KPIs mensuales: revenue (línea) vs cancelaciones (barras)')\n"
    "plt.tight_layout()\n"
    "plt.show()"
)

md("### 5.5 Consulta SQL directa con DuckDB sobre los Parquet")

code(
    "con.execute(\n"
    "    f'''\n"
    "    SELECT state, revenue, n_orders, avg_ticket\n"
    "    FROM read_parquet('{GOLD}/gold_sales_by_state.parquet')\n"
    "    ORDER BY revenue DESC\n"
    "    LIMIT 5\n"
    "    '''\n"
    ").pl()"
)

md(
    "## 6. Resumen del recorrido\n"
    "\n"
    "1. **Raw** trae nulos, duplicados, fuera de rango y FK rotos — todo documentado en el perfilado inicial.\n"
    "2. **Bronze** persiste tal cual + metadata de ingesta; los problemas quedan visibles en el DQ report (etapa bronze).\n"
    "3. **Silver** aplica reglas de limpieza/normalización y manda los registros inválidos a `*_rejects.parquet` con `reject_reason`.\n"
    "4. **Gold** expone 4 tablas analíticas — todas con métricas no negativas, sin nulls en columnas críticas (validado en Silver).\n"
    "5. **DQ report** acumula todos los checks en una única tabla consultable por etapa; sirve de base para alertas/dashboards.\n"
)

nb.cells = cells

target = Path(__file__).parent / "pipeline_walkthrough.ipynb"
nbf.write(nb, target)
print(f"Escrito {target} con {len(cells)} celdas.")
