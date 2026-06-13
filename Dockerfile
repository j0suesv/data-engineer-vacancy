FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY pyproject.toml ./
RUN pip install --upgrade pip && \
    pip install ".[dev,notebook]"

COPY src ./src
COPY tests ./tests
COPY notebooks ./notebooks

ENV PYTHONPATH=/app/src \
    DATA_ROOT=/app/data

CMD ["python", "-m", "pipeline.main"]
