FROM apache/airflow:3.1.6-python3.11

# Switch to root to install system dependencies
USER root

# -----------------------------
# System dependencies
# -----------------------------
RUN apt-get update && apt-get install -y \
    openjdk-17-jdk \
    gcc \
    g++ \
    curl \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Java / Spark environment
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# -----------------------------
# Python tooling
# -----------------------------
RUN pip install --no-cache-dir uv

# Switch back to airflow user
USER airflow

# -----------------------------
# Copy dependency definitions
# -----------------------------
COPY pyproject.toml uv.lock /opt/airflow/

# Install Python dependencies inside image
RUN uv pip install --system --no-cache .

# -----------------------------
# Copy project files
# -----------------------------
COPY ETL /opt/airflow/ETL
COPY dags /opt/airflow/dags

# Ensure airflow owns files
USER root
RUN chown -R airflow:0 /opt/airflow
USER airflow
