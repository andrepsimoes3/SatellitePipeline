# SatellitePipeline

An ETL pipeline for satellite data, built with Apache Airflow and PySpark.

## Overview

This pipeline extracts satellite data from two authoritative sources, transforms it into a normalized database schema, and loads it into PostgreSQL.

### Data Sources

1. **UNOOSA** (United Nations Office for Outer Space Affairs)
   - Satellite registration data including launch dates, states, and status
   - Contains historical records of all registered space objects

2. **NORAD/Celestrak**
   - GP (General Perturbations) element sets for active satellites
   - Current orbital parameters including inclination, eccentricity, mean motion, etc.
   - TLE (Two-Line Element) data

### Database Schema

The pipeline creates three tables in PostgreSQL:

#### 1. `satellites` (Main Table)
| Column | Type | Description |
|--------|------|-------------|
| satellite_id | INTEGER | Unique identifier (starting at 1) |
| international_designator | VARCHAR(50) | International designator (e.g., "1998-067A") |

#### 2. `unoosa_details`
| Column | Type | Description |
|--------|------|-------------|
| unoosa_id | INTEGER | Unique row identifier |
| satellite_id | INTEGER | Foreign key to satellites table |
| international_designator | VARCHAR(50) | International designator |
| name | VARCHAR(500) | Satellite name |
| state | VARCHAR(100) | State of registry |
| launch_date | DATE | Date of launch |
| unregistered | VARCHAR(50) | UN registration status |
| status | VARCHAR(100) | Object status |
| decay_date | DATE | Date of decay (if applicable) |
| is_active | BOOLEAN | Whether satellite is active |

#### 3. `norad_gp_elements`
| Column | Type | Description |
|--------|------|-------------|
| gp_element_id | INTEGER | Unique row identifier |
| satellite_id | INTEGER | Foreign key to satellites table |
| international_designator | VARCHAR(50) | International designator |
| object_name | VARCHAR(200) | Object name |
| norad_cat_id | INTEGER | NORAD catalog ID |
| epoch | TIMESTAMP | Epoch of the element set |
| mean_motion | FLOAT | Mean motion (revs/day) |
| eccentricity | FLOAT | Eccentricity |
| inclination | FLOAT | Inclination (degrees) |
| ... | ... | Additional orbital elements |

## Project Structure

```
SatellitePipeline/
├── dags/
│   └── satellite_etl_dag.py    # Airflow DAG definition
├── ETL/
│   └── scripts/
│       ├── extraction_unoosa.py  # UNOOSA data extraction
│       ├── extraction_norad.py   # NORAD GP data extraction
│       ├── transform.py          # Data transformation (PySpark)
│       ├── load.py              # PostgreSQL loading
│       └── file_manager.py      # File cleanup utilities
├── config/
│   └── airflow.cfg             # Airflow configuration
├── data/
│   ├── raw/                    # Raw extracted CSV files
│   └── processed/              # Transformed parquet files
├── docker-compose.yaml         # Docker services configuration
├── Dockerfile                  # Airflow image with dependencies
├── pyproject.toml             # Python dependencies
└── README.md
```

## Pipeline Flow

```
┌─────────────────┐     ┌─────────────────┐
│ Extract UNOOSA  │     │ Extract NORAD   │
│     Data        │     │   GP Data       │
└────────┬────────┘     └────────┬────────┘
         │                       │
         └───────────┬───────────┘
                     │
                     ▼
         ┌───────────────────────┐
         │   Transform Data      │
         │     (PySpark)         │
         └───────────┬───────────┘
                     │
                     ▼
         ┌───────────────────────┐
         │  Load to PostgreSQL   │
         │   (3 tables)          │
         └───────────────────────┘
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- At least 4GB of available memory

### Running the Pipeline

1. **Start the services:**
   ```bash
   docker compose up -d
   ```

2. **Access Airflow UI:**
   - URL: http://localhost:8080
   - Default credentials: airflow/airflow

3. **Trigger the DAG:**
   - Find `satellite_etl_pipeline` in the DAGs list
   - Enable it and trigger manually or wait for scheduled run

4. **Access pgAdmin:**
   - URL: http://localhost:8085
   - Email: admin@admin.com
   - Password: root

### Database Connection (pgAdmin)

- Host: pgdatabase
- Port: 5432
- Database: satellite
- Username: root
- Password: root

## Running Scripts Manually

You can also run the ETL scripts manually:

```bash
# Extract UNOOSA data
python ETL/scripts/extraction_unoosa.py --output data/raw/unoosa.csv

# Extract NORAD data
python ETL/scripts/extraction_norad.py --output data/raw/norad.csv --group active

# Transform data
python ETL/scripts/transform.py \
    --unoosa-csv data/raw/unoosa.csv \
    --norad-csv data/raw/norad.csv \
    --output-dir data/processed/transformed

# Load to PostgreSQL
python ETL/scripts/load.py \
    --input-dir data/processed/transformed \
    --pg-host localhost \
    --pg-db satellite
```

## Schedule

The pipeline runs weekly by default (configured in the DAG).

## Technologies

- **Apache Airflow 3.x** - Workflow orchestration
- **PySpark** - Data transformation
- **PostgreSQL** - Data warehouse
- **Pandas** - Data loading
- **Docker** - Containerization