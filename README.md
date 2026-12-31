cd C:\\Users\\asus\\Documents\\Enterprise\_DB\_Migration\_Framework



@'

\# Enterprise Database Migration \& Data Reconciliation Framework



An automated, Dockerized database migration and data reconciliation pipeline that transfers data from \*\*MySQL 8.0\*\* to \*\*PostgreSQL 15\*\* with schema mapping, full-load and incremental migration support, MD5 checksum-based validation, audit logging, and \*\*Apache Airflow 2.9.3\*\* orchestration.



\---



\## Key Features

\- \*\*Automated MySQL to PostgreSQL Migration:\*\* End-to-end ETL workflow orchestrated with Apache Airflow (`mysql\_to\_postgres\_migration\_dag`).

\- \*\*Schema Mapping \& Datatype Conversion:\*\* Converts source types (`TINYINT(1)` → `BOOLEAN`, `DECIMAL` → `NUMERIC`, `DATETIME` → `TIMESTAMP`) cleanly during load.

\- \*\*Full-Load \& Incremental Support:\*\* Supports full table truncation/reload and watermark-based incremental upserts (`ON CONFLICT DO UPDATE`).

\- \*\*Data Reconciliation \& MD5 Checksum Validation:\*\* Compares source and target record counts, detects missing or mismatched records, and validates deterministic MD5 checksums across sorted rows.

\- \*\*Audit Logging \& Validation Reports:\*\* Logs every migration run into PostgreSQL (`migration\_audit\_logs`) and exports timestamped CSV reconciliation reports.



\---



\## Tech Stack

\- \*\*Languages \& Libraries:\*\* Python, SQL, Pandas, SQLAlchemy, PyMySQL, psycopg2

\- \*\*Databases:\*\* MySQL 8.0 (Source), PostgreSQL 15 (Target)

\- \*\*Orchestration \& Infrastructure:\*\* Apache Airflow 2.9.3, Docker Compose



\---



\## Project Structure

```text

Enterprise-DB-Migration-Framework/

├── dags/

│   └── db\_migration\_dag.py        # Airflow DAG (full load -> reconcile)

├── scripts/

│   └── migrate\_and\_reconcile.py   # ETL, schema mapping, MD5 checksum \& audit logic

├── sql/

│   ├── mysql\_init.sql             # Source MySQL schema and seed data

│   └── postgres\_init.sql          # Target PostgreSQL schema and audit log table

├── docker-compose.yml             # Multi-container setup (MySQL, Postgres, Airflow)

├── requirements.txt               # Python dependencies

├── .gitignore                     # Excludes .env, reports/, logs/

└── README.md



