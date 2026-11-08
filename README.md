# 🌍 Real-Time Air Quality Monitoring & MLOps Platform
> An integrative Master's project building an end-to-end DataOps and MLOps pipeline for IoT sensor data streams[cite: 1].

## 👋 Welcome to our Project!
We are building this platform as part of our **Master in Embedded AI (MIAE)** coursework under the supervision of Prof. Yasmine Lamari[cite: 1]. Our goal is to bridge the gap between raw IoT sensor data streaming and production-ready machine learning models by integrating modern **DataOps** and **MLOps** best practices[cite: 1].

## 🚀 What We Are Building
1. **Streams & Cleans Data (Phase 1):** Simulates IoT air quality sensors[cite: 1], streams data through **Apache Kafka**, and processes it using **Python / Spark Structured Streaming**[cite: 2] into a **PostgreSQL** database[cite: 2].
2. **Orchestrates Workflows (Phase 2):** Uses **Apache Airflow** and Docker[cite: 2] to automate data extraction, quality validation, model training, and evaluation pipelines[cite: 2].
3. **Manages the ML Lifecycle (Phase 3):** Tracks experiments with **MLflow**, registers model versions, and serves predictions via a **FastAPI** backend[cite: 2].
4. **Catalogs & Visualizes (Phase 4):** Organizes metadata, tracks lineage, and builds live dashboards[cite: 3].

## 🛠️ Tech Stack
* **Streaming & Ingestion:** Apache Kafka, Python, Spark Structured Streaming[cite: 2]
* **Orchestration:** Apache Airflow, Docker & Docker Compose[cite: 2]
* **ML Lifecycle & Serving:** MLflow, Scikit-learn / XGBoost[cite: 2], FastAPI[cite: 2]
* **Storage & Databases:** PostgreSQL, MongoDB[cite: 2]
* **Documentation & Reporting:** LaTeX (Overleaf)[cite: 3]
