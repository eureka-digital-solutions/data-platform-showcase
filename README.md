# Modern Data Platform Showcase (Prefect + PostgreSQL + Python)

A production-grade, modular ELT/ETL data platform architecture designed for multi-source ingestion, automated data warehouse (DWH) modeling, and resilient orchestration.

## Architecture Highlights
- **Orchestration (`flows/`):** Prefect 2.x/3.x flows with automated retries, concurrency control, and queue health monitoring.
- **Database & DWH (`sql/`, `services/`):** PostgreSQL data warehouse with Medallion/dimensional modeling, `REFRESH MATERIALIZED VIEW CONCURRENTLY` using `AUTOCOMMIT` SQLAlchemy sessions to prevent lock contention.
- **Multi-Source Ingestion (`src/`, `blocks/`):**
  - ERP / transactional database extraction with incremental watermarks.
  - Dynamic Google Sheets / Forms bidirectional synchronization with robust numeric/boolean parsers.
- **Shift-Left Analytics:** Pre-computation of heavy business metrics (visit frequency, compliance, forecasting bands) in the ETL layer to keep the BI semantic layer (Power BI / Metabase) fast and lightweight.
- **Testing & Deployment (`tests/`, `deploy_services.py`):** Automated validation and service deployment scripts.

*(Note: Client-specific schemas, credentials, and proprietary business data have been omitted for confidentiality.)*
