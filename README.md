# Real-Time Air Quality Monitoring & MLOps Platform

An integrative Master's project building an end-to-end DataOps and MLOps pipeline for IoT sensor data streams[cite: 1].

## Overview

This platform is developed as part of the Master in Embedded AI (MIAE) coursework under the supervision of Prof. Yasmine Lamari[cite: 1]. The objective is to bridge the gap between raw IoT sensor data streaming and production-ready machine learning models by integrating modern DataOps and MLOps best practices[cite: 1].

## Architecture & Project Phases

1. **Data Ingestion & Streaming (Phase 1):** Simulates IoT air quality sensors[cite: 1], streams data via Apache Kafka, and processes it using Python and Spark Structured Streaming[cite: 2] into a PostgreSQL database[cite: 2].
2. **Workflow Orchestration (Phase 2):** Utilizes Apache Airflow and Docker[cite: 2] to automate data extraction, quality validation, model training, and evaluation pipelines[cite: 2].
3. **ML Lifecycle Management (Phase 3):** Tracks experiments using MLflow, manages model versioning, and serves predictions through a FastAPI backend[cite: 2].
4. **Data Cataloging & Visualization (Phase 4):** Organizes metadata, tracks data lineage, and provides live operational dashboards[cite: 3].

## Tech Stack

* **Streaming & Ingestion:** Apache Kafka, Python, Spark Structured Streaming[cite: 2]
* **Orchestration:** Apache Airflow, Docker & Docker Compose[cite: 2]
* **ML Lifecycle & Serving:** MLflow, Scikit-learn / XGBoost[cite: 2], FastAPI[cite: 2]
* **Storage & Databases:** PostgreSQL, MongoDB[cite: 2]
* **Documentation & Reporting:** LaTeX (Overleaf)[cite: 3]
