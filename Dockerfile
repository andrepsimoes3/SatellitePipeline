FROM apache/airflow:3.1.6-python3.11

USER root

# -----------------------------
# System dependencies
# -----------------------------
RUN apt-get update && apt-get install -y \
    openjdk-17-jdk \
    gcc \
    g++ \
    libpq-dev \
    curl \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# -----------------------------
# Python tooling
# -----------------------------
USER airflow
RUN pip install --no-cache-dir uv

# -----------------------------
# Copy dependency definitions
# -----------------------------
COPY pyproject.toml uv.lock /opt/airflow/

# Install project dependencies ONLY
ENV UV_SYSTEM_PYTHON=1
RUN uv sync --locked

# -----------------------------
# Copy project files
# -----------------------------
COPY ETL /opt/airflow/ETL

# -----------------------------
# Create data directories with proper permissions
# -----------------------------
USER root
RUN mkdir -p /opt/airflow/data/raw /opt/airflow/data/processed && \
    chown -R airflow:0 /opt/airflow && \
    chmod -R 755 /opt/airflow/data
USER airflow
