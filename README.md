# Spark Oracle Export

**A production-style Spark-on-Kubernetes ETL pipeline that turns slow, single-threaded database exports into parallel, metadata-driven fixed-width file generation—demonstrable end-to-end on a local Kubernetes cluster.**

---

## Purpose

This project solves a common enterprise problem: **legacy mainframe and downstream systems expect fixed-width flat files**, while source data lives in relational databases (Oracle or compatible). Traditional JDBC exports are single-threaded and can run for hours. Here, **Apache Spark** parallelizes extraction and transformation, and **metadata-driven layout rules** produce fixed-width records (numeric left-padded with zeros, character right-padded with spaces) without hardcoding column logic. The pipeline is designed to run on **Kubernetes** via the **Spark Operator**, so the same patterns apply from local proof-of-concept to production (e.g., OCI Data Flow, EKS, or on-prem K8s).

---

## One-Sentence Summary

**It reads from a relational database via JDBC, applies configurable fixed-width formatting from a layout definition, and writes the result to persistent storage—all orchestrated as a Spark application on Kubernetes, so you can validate the full stack locally before scaling to cloud or on-prem.**

---

## Engineering Story

**Constraint / challenge**  
Legacy exports often rely on pure JDBC jobs that run for **four or more hours** due to single-threaded reads, no partitioning, and no predicate pushdown. At the same time, downstream systems (mainframe, SAP, SaaS) require **fixed-width file formats** with strict byte lengths and padding rules. The question was: how do we get a **portable, production-style pipeline** that proves parallel extraction + metadata-driven fixed-width generation, without requiring a full cloud or multi-node cluster?

**Tradeoffs**  
- **Local database**: The repo uses **MySQL** in-cluster as a stand-in for Oracle so the pipeline runs on **Docker Desktop Kubernetes** with minimal setup; the ETL design (JDBC + layout-driven padding) is **database-agnostic** and maps directly to Oracle (or Oracle Autonomous DB) in production.  
- **Single-node K8s**: Docker Desktop’s built-in Kubernetes is used for **local validation**—storage uses `hostPath`/compatible PVCs; the same Spark application and operator model extend to multi-node and managed K8s.  
- **Metadata over code**: Fixed-width behavior is driven by **layout metadata** (e.g. `layout.json`: column name, length, type, padding). This keeps the Spark job generic and makes new record layouts a config change, not a code change.

**What this validates**  
- End-to-end **Spark-on-K8s** flow: custom Spark image (with JDBC driver), Spark Operator, SparkApplication CRD, PVC-backed output.  
- **Metadata-driven formatting** for fixed-width output, suitable for mainframe/SAP-style integrations.  
- A path from **local run** to **production**: same job structure can be moved to OCI Data Flow, EMR, or Kubernetes with more resources and Oracle as the source.

---

## Architecture (Conceptual)

Source for the diagram: **`architecture.puml`** (PlantUML; generate PNG from it for docs or slides).

![Architecture diagram](architecture.svg)

- **Source database**: In-cluster relational store (here, MySQL for local runs; Oracle or Oracle-compatible in production). Accessed via JDBC.  
- **Spark Operator**: Submits and manages the Spark application as a Kubernetes custom resource; handles driver/executor pods and scheduling.  
- **ETL job**: Reads table(s) via JDBC, loads layout metadata, applies padding (e.g. `lpad`/`rpad` by type), concatenates columns into one fixed-width record per row, writes a single coalesced text file to a mounted volume.  
- **Layout config**: Defines column names, lengths, and types (e.g. numeric vs character) so padding and record assembly are driven by data, not hardcoded columns.

Data flow: **DB → Spark (parallel read) → in-memory transform (layout-driven) → text write to PVC**. Control flow: **kubectl/Helm** for namespace, storage, DB, operator, and SparkApplication; one command can run the full pipeline (see Quick start).

### Deployment

Source for the diagram: **`deployment.puml`** (PlantUML; generate PNG from it for docs or slides).

![Deployment diagram](deployment.svg)

- **Docker Desktop**: Host platform providing the Kubernetes cluster; used for local development and validation.
- **Kubernetes cluster**: Single-node (Docker Desktop) or multi-node; runs the Spark Operator and all workloads.
- **spark-etl namespace**: Isolated namespace for the ETL pipeline—database, operator, Spark application, and output storage.
- **Source database**: MySQL (local) or Oracle (production); deployed as a pod/service, accessed via ClusterIP and JDBC.
- **Spark Operator**: Installed via Helm; watches for SparkApplication CRDs and creates driver/executor pods.
- **Spark Application**: Driver pod orchestrates executors; both use a custom Spark image with the JDBC driver and ETL code.
- **PVC**: Persistent volume claim for fixed-width output; typically backed by `hostPath` locally, or cloud storage in production.
- **Docker Registry**: Holds the custom Spark image; can be local (e.g. Docker Desktop) or a remote registry for multi-node/production.

---

## Key Features

- **Parallel JDBC extraction** — Spark can partition reads (e.g. by key column) and use multiple connections, turning multi-hour single-threaded exports into minutes at scale.  
- **Metadata-driven fixed-width generation** — One layout file defines field lengths and padding rules; the Spark job stays generic and reusable across schemas.  
- **Kubernetes-native execution** — Custom Spark image (with JDBC driver), Spark Operator, and SparkApplication CRD; no need for a separate Spark cluster outside K8s.  
- **Local-to-production path** — Same pipeline runs on Docker Desktop Kubernetes for validation, then can target OCI Data Flow, EMR, or production K8s with Oracle as source.  
- **Single-file output** — Coalesced write produces one fixed-width file (e.g. for mainframe/SAP ingestion) with configurable output path on a PVC.

---

## Quick Start

**Prerequisites:** Docker Desktop with Kubernetes enabled, `kubectl`, Helm.

From the `spark-k8s-etl/` directory, a single invocation runs the full flow (namespace, storage, MySQL, sample data, Spark Operator, custom Spark image build, Spark job submission):

```bash
cd spark-k8s-etl
./Deploy.sh
```

Step-by-step options (namespace only, DB only, operator only, etc.) are documented in **`spark-k8s-etl/README.md`**, including how to read the fixed-width output from the PVC.

---

## Why This Project Matters

- **Technical leadership**: It demonstrates the ability to **design and implement** a modern data pipeline (Spark, Kubernetes, metadata-driven ETL) that addresses a real enterprise constraint—slow exports and legacy fixed-width requirements—and to **validate it end-to-end** on minimal local infrastructure.  
- **Strategic relevance**: Many organizations still depend on **mainframe and fixed-width interfaces**. Showing a path from “4+ hour JDBC job” to “Spark-on-K8s with configurable layouts” signals understanding of both legacy integration and modern execution models.  
- **Portability and reuse**: The split between **orchestration** (K8s, operator, deploy scripts), **job logic** (PySpark + layout), and **configuration** (layout JSON, env-based JDBC) makes it easy to adapt the same pipeline to Oracle, different tables, or different target formats with minimal code change.

---

## Repository Layout

| Area | Contents |
|------|----------|
| **`spark-k8s-etl/`** | ETL app: PySpark job, layout config, K8s manifests (namespace, MySQL/Oracle, storage, SparkApplication), Dockerfile for Spark + JDBC driver, and `Deploy.sh` for full or stepwise deployment. |
| **`spark-operator/`** | Helm chart and templates for the Spark Operator (optional/variant; the ETL flow uses the Kubeflow Spark Operator from Helm). |

For detailed setup, troubleshooting, and output retrieval, see **`spark-k8s-etl/README.md`**.

---

## Timeline

| Date       | Milestone |
|------------|-----------|
| 2026-01-20 | Project bootstrap: prompts and Cursor-generated scaffold; switch to MySQL as in-cluster source DB for local runs. |
| 2026-01-20 | Custom Spark image with application code; driver configured to pull image and run ETL job. |
| 2026-01-21 | Spark service account and RBAC fixes; MySQL connection and executor deletion permissions resolved. |
| 2026-01-22 | Spark Operator experimental work (Helm chart / CRD integration). |
| 2026-01-27 | Driver pod lifecycle restored; executor debug sleep disabled for normal runs. |
| 2026-02-07 | Spark Operator experimental branch merged to main. |

---
Note: The full source code is available in a private repository: https://github.com/vijayvepa/SparkOracleExport — access available upon request.