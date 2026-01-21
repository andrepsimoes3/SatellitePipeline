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
RUN uv sync --locked

# -----------------------------
# Copy project files
# -----------------------------
COPY ETL /opt/airflow/ETL

USER root
RUN chown -R airflow:0 /opt/airflow
USER airflow
