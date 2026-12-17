FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --upgrade pip && pip install .

COPY configs ./configs
COPY data/bank_demo ./data/bank_demo
COPY examples ./examples
COPY benchmark ./benchmark

RUN useradd --create-home --uid 10001 stf && chown -R stf:stf /app
USER stf

EXPOSE 8000
ENV STF_ALLOWED_BASE_DIR=/app/data
CMD ["stf", "serve", "--host", "0.0.0.0", "--port", "8000"]