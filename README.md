# **ZIP-Data-Pipeline**
| Category | Badges |
| :--- | :--- |
| **Infrastructure** | [![CI](https://github.com/IliaTimchuk/ZIP-Data-Pipeline/actions/workflows/ci.yaml/badge.svg)](https://github.com/IliaTimchuk/ZIP-Data-Pipeline/actions/workflows/ci.yaml) ![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white) |
| **Tools** | ![Apache Airflow](https://img.shields.io/badge/Airflow-3.2.0-%230374B5) ![PyArrow](https://img.shields.io/badge/PyArrow-25.0.1-%23121212?logo=apachearrow) |
| **Storage** | ![MinIO](https://img.shields.io/badge/MinIO-Community_Edition-%23C72E49?logo=minio)|

ZIP-Data-Pipeline is an ELT pipeline that ingests raw ZIP archives from external S3 buckets and converts the CSV and JSON files inside them into Parquet.

<p align="center">
  <img src="./docs/images/architecture-overview.svg" alt="The ZIP-Data-Pipeline architecture" width="1000">
</p>

## **Why this project exists**

When a provider delivers data in ZIP archives, every feed needs the same preparation before you can query it. You have to fetch the archives, decompress their contents, check the file schemas, and handle retries without duplicating output. ZIP-Data-Pipeline gives you a reusable workflow for those steps.

Landing stores the original ZIPs in MinIO. Bronze streams each archive, checks the extracted CSV and JSON files against the expected schema, and writes Parquet with row-level lineage. Files with schema mismatches go to a separate partition, and a `_SUCCESS` marker identifies completed archives.

Bronze Parquet is the handoff to your own data stack.

## **Workflow**

### **Ingestion**
The ingestion layer of the ZIP path is represented by the <code>[ingest_from_s3](airflow/dags/ingestion.py)</code> DAG that extracts data from S3 buckets daily and saves it to the MinIO Landing bucket.

![ingest_from_s3 architecture](./docs/images/ingest_from_s3-graph.png)

| Decision | Why |
| --- | --- |
| All sources are defined in one YAML [configuration file](settings/README.md) with templated endpoints (e.g. `{symbol}-trades-{date}.zip`). | A new source or dataset can be added without code changes, and one entry can expand into many files. |
| Each source in the source configuration is validated separately; malformed sources are skipped and reported by email. | One malformed entry does not stop ingestion for all other sources. |
| One mapped task group per source/endpoint pair. | Every file is waited for, retried and monitored independently, and one failing file does not block the others. |
| `S3KeySensor` in `reschedule` mode, checking hourly for up to 24 hours. | Source files are published at unknown times, and rescheduling frees the worker slot between checks. |
| The uploaded size is compared with the source size, and the object is deleted on mismatch. | A truncated file never reaches Bronze. |
| Landing keys are partitioned as `source/dataset/ingest_date=.../file` using the DAG run's logical date. | A re-run for the same date overwrites the same key instead of creating a duplicate. |
| boto3 streaming instead of `S3CopyObjectOperator`. | `S3CopyObjectOperator` uses server-side copy, which works only within one S3 service, while the source bucket and MinIO are different services. |
| `stream_file` writes a Landing asset event with the bucket, key and dataset as extra event data. | Bronze starts for files as soon as they land, without its own schedule or polling. |

<div style="height: 16px;"></div>

### **Bronze**
The Bronze layer turns each landed ZIP into validated Parquet files in the Bronze bucket. The <code>[bronze_zip_to_parquet](airflow/dags/bronze.py)</code> DAG runs when it receives a Landing asset event.

![Bronze Architecture](./docs/images/bronze_zip_to_parquet-graph.png)
![Bronze Architecture Details](./docs/images/bronze-architecture.svg)

| Decision | Why |
| --- | --- |
| Each ZIP is streamed from S3 and decompressed file by file in its own Docker container. PyArrow handles the tabular data. | Containers run in parallel across archives, and streaming avoids loading the entire ZIP into memory. |
| All CSV data and JSON numeric data are read as strings. | Preserving the original values lets downstream jobs change cast rules without decompressing the ZIP archives again. |
| Each supported data file is validated against the expected schema and written under `schema_status=valid` or `schema_status=invalid`. Airflow sends alerts for schema mismatches. | Downstream jobs can read the valid partition while you inspect quarantined data and reprocess it after updating the schema. |
| Bronze keys are partitioned as:<br>`source/dataset/ingest_date=.../zip_name=.../`<br>`schema_status=.../{file_name}_part-*.parquet` | Each archive can be cleaned and marked as complete independently. Downstream jobs can read valid files by dataset and date. |
| The key of the ZIP archive within the destination bucket is cleaned before writing the data. | Re-runs of the transformation never duplicate data. |
| A `_SUCCESS` marker is written under the key of the ZIP archive as the last step of the transformation. | Downstream jobs can use the marker to identify complete archives. |
| Lineage columns are added to every row: DAG run id, processing time, ZIP name, source file name and schema status. | Every row can be traced back to its archive, file and pipeline run. |
| CSV files are read in chunks, while each JSON file is loaded into memory entirely, up to a configured size limit (8 MB by default). A JSON file above the limit fails the transformation of the entire archive. | PyArrow's JSON reader supports only newline-delimited JSON, while source files may contain a single object or an array of records. The size limit protects the container's memory from unexpectedly large JSON files. |
| Empty files inside a ZIP archive are skipped, while a file that cannot be parsed fails the transformation of the entire archive. | Empty files are expected behavior of the source systems and therefore do not raise an exception. Malformed files indicate a defect in the source data, so they are never discarded silently. |
| Parquet files target ~128–512 MB, with row groups of ~64–128 MB. | Query engines can read row groups in parallel. |

## Getting started

1. **Clone the repository.**

   ```sh
   git clone https://github.com/IliaTimchuk/ZIP-Data-Pipeline
   ```

2. **Configure.** From the repo root, run `cp .env.example .env`. In `.env`, set your MinIO credentials and `AWS_ENDPOINT=http://minio:9000`. Use the same credentials, endpoint and region in `AIRFLOW_CONN_AWS_CONN`.
3. **Configure sources.** Follow the [source configuration guide](settings/README.md).
4. **Start.** With Docker running, build the Bronze image and start the stack.

   ```sh
   docker compose up -d --build
   ```

5. **Run.** In [Airflow](http://localhost:8080), unpause both DAGs and trigger `ingest_from_s3` for a date with published archives. In [MinIO](http://localhost:9002), look for ZIPs in `landing` and Parquet files with `_SUCCESS` markers in `bronze`.

6. **Your transformations.** Write your own transformation jobs to apply your business rules. Use the existing Airflow and MinIO setup to run those jobs and read the Parquet files from the Bronze bucket.

## **Project Structure**

```
.
├── airflow/
│   ├── config/                          # airflow.cfg 
│   ├── dags/
│   │   ├── bronze.py                    # Bronze layer DAG
│   │   └── ingestion.py                 # Ingestion DAG
│   └── logs/
├── docker/                              # Custom Dockerfiles and image requirements
├── docs/
│   └── images/                          # README diagrams
├── settings/
│   ├── schemas/
│   │   └── bronze_schemas.py            # Bronze layer schema definitions
│   ├── README.md
│   ├── airflow_assets.py                # Airflow asset definitions
│   ├── pipeline_config.py               # Main project configurations
│   └── sources.yaml
├── src/
│   ├── bronze/
│   │   ├── context.py                   # Bronze run context
│   │   ├── entrypoint.py                # Entrypoint for bronze containers
│   │   ├── io_wrapper.py                # File-like wrapper for iterators
│   │   ├── readers.py                   # Unarchived files readers
│   │   └── unarchive_zip.py             # ZIP decompression logic
│   ├── ingestion/
│   │   ├── read_sources.py              # sources.yaml readers
│   │   └── upload_dataset.py
│   └── utils/                           # Shared helpers
│       └── build_layer_key.py
├── tests/
│   ├── dag_tests/
│   ├── integration_tests/
│   └── unit_tests/
└── docker-compose.yaml                  # Infrastructure setup
```

## **Docker Services**
| Service | URL | Login |
| --- | --- | --- |
| Airflow UI | `http://localhost:8080` | `AIRFLOW_USERNAME` / `AIRFLOW_PASSWORD` |
| MinIO Console | `http://localhost:9002` | `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` |

