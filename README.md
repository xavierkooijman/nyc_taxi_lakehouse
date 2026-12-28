# NYC Taxi Lakehouse

> **NYC Taxi Lakehouse** A Medallion Architecture lakehouse and ELT pipeline. Transforms ~3 million NYC Yellow Taxi rows with Apache Spark through Bronze, Silver and Gold layers, using S3-compatible storage with Apache Iceberg table format and Apache Airflow for orchestration. Fully containerized with Docker Compose and reproducible locally.

[![Python](https://img.shields.io/badge/python-3.14-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/apache%20spark-E25A1C?style=flat-square&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Iceberg](https://img.shields.io/badge/apache%20iceberg-2B6CB0?style=flat-square)](https://iceberg.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/apache%20airflow-017CEE?style=flat-square&logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green?style=flat-square)](LICENSE)

## Current capabilities

- [ ] Raw NYC Yellow Taxi dataset ingestion
- [x] Silver layer: data cleaning, validation, and quality checks
- [x] Gold layer: yellow taxi trips fact and location dimension
- [ ] Airflow orchestration
- [x] Unit and integration tests (`pytest`)
- [x] CI workflow on push and pull request: lint (`ruff`), type check (`mypy`), tests (`pytest`)

## Technology stack

| Area | Selection |
|------|-----------|
| Language | Python 3.14 |
| Transformation | Apache Spark (PySpark) |
| Table format | Apache Iceberg |
| Object storage | RustFS (S3-compatible) |
| Orchestration | Apache Airflow |
| Testing | `pytest` |
| Linting / typing | `ruff`, `mypy` |
| Containerization | Docker Compose |

## Attribution

Built as a public portfolio project by [@xavierkooijman](https://github.com/xavierkooijman) - Data Engineer.

Source data: [NYC Taxi & Limousine Commission (TLC) Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## License

MIT - see [LICENSE](LICENSE).