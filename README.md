# ETL Pipeline Project

## Architecture Diagram
```mermaid
flowchart TD
    subgraph Data Generation
        gen[Generate Synthetic Events]
    end
    subgraph MinIO
        bronze[Bronze Bucket]
        silver[Silver Bucket]
        gold[Gold Bucket]
    end
    subgraph Spark
        spark[PySpark ETL Job]
    end
    subgraph Airflow
        dag[Airflow DAG]
    end
    subgraph Postgres
        pg[PostgreSQL DB]
    end
    subgraph Streamlit
        ui[Streamlit Dashboard]
    end
    gen --> bronze
    bronze --> spark
    spark --> silver
    spark --> gold
    silver --> dag
    gold --> dag
    dag --> pg
    pg --> ui
```

## Project Structure
```
etl/
├─ docker-compose.yml
├─ generate_data.py
├─ spark_etl.py
├─ load_to_postgres.py
├─ requirements.txt
├─ dags/
│   └─ etl_dag.py
├─ streamlit/
│   ├─ app.py
│   └─ requirements.txt
└─ README.md
```

## Prerequisites
- Docker & Docker Compose installed
- At least 4 GB RAM allocated to Docker

## Setup & Run
1. **Clone the repository** (or copy the `etl/` folder).
2. **Navigate to the project root**:
   ```bash
   cd etl
   ```
3. **Build and start all services**:
   ```bash
   docker compose up -d
   ```
   This will start MinIO, PostgreSQL, Airflow (webserver, scheduler, worker), Spark master/worker, and Streamlit.
4. **Access services**:
   - Airflow UI: <http://localhost:8080>
   - MinIO Console: <http://localhost:9001> (user: `minioadmin`, pass: `minioadmin`)
   - Streamlit Dashboard: <http://localhost:8501>
5. **Create Airflow connections** (once via UI > Admin > Connections):
   - **minio_conn** (Conn Type: `S3`) – set `login`=`minioadmin`, `password`=`minioadmin`, `extra`=`{"host":"http://minio:9000"}`
   - **postgres_conn** (Conn Type: `Postgres`) – set host=`postgres`, schema=`analytics`, login=`admin`, password=`admin`
6. **Trigger the DAG** for today (or any date):
   ```bash
   docker exec -it airflow-webserver airflow dags trigger etl_pipeline -e $(date +%Y-%m-%d)
   ```
   Or use the Airflow UI → DAG → Trigger.
7. **Monitor execution** in the Airflow UI. All tasks should finish with a green check.
8. **View results**:
   - Open MinIO console and browse `bronze`, `silver`, `gold` buckets – you will see partitioned folders.
   - Connect to PostgreSQL:
     ```bash
     docker exec -it postgres psql -U admin -d analytics
     SELECT COUNT(*) FROM dau_$(date +%Y_%m_%d);
     ```
   - Open the Streamlit dashboard to see total events, daily active users chart, and top‑selling product.

## Verification Steps
- **Automated tests** are included in the `implementation_plan.md` (run the scripts on a small sample).
- **Idempotency**: Re‑trigger the DAG for the same date; the silver/gold Parquet files are overwritten and the Postgres tables are replaced (`if_exists='replace'`).
- **Data quality checks** are part of the DAG (PythonOperator `quality_check`).

## Cleanup
```bash
docker compose down -v   # removes containers and volumes
```

## Video Demo
Record a short 2‑4 min video showing:
1. `docker compose up`
2. Airflow DAG trigger and logs
3. MinIO bucket contents
4. PostgreSQL query results
5. Streamlit dashboard interaction.

---
*All code is under the MIT license.*
