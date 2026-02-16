# Hospital Data Pipeline Project
A real‑time hospital operations monitoring system that ingests simulated events from Kafka, processes them with Apache Spark Structured Streaming, stores data in Cassandra, and serves insights through a Flask API and a React dashboard. The entire stack runs locally using Docker, making it easy to set up, experiment, and learn about streaming data pipelines. 

## Overview
This project simulates a live hospital environment where various operational events (admissions, discharges, wait times, staff changes, equipment usage, incidents, etc.) are continuously generated and streamed through Kafka. Apache Spark Structured Streaming consumes these events, performs real‑time windowed aggregations (e.g., average bed occupancy, average wait time, staff‑to‑patient ratio, incident count per department), and writes both raw data and aggregated insights to Cassandra. A Flask backend provides a REST API to query the latest insights, which are then visualized in a React dashboard. Additionally, Grafana can be connected to Cassandra for advanced monitoring and alerting.

The system is designed to demonstrate a complete end‑to‑end streaming data pipeline using modern open‑source technologies, all running locally with Docker for easy development and testing.

![architecture](architecture.png)

## Key Features
- Real‑time Data Generation – A Python script (data_generator.py) simulates hospital events and publishes them to a Kafka topic.

- Stream Processing with Spark – Spark Structured Streaming reads from Kafka, performs tumbling window aggregations (30‑second windows), and writes results to Cassandra.

- Scalable Storage – Cassandra stores both raw events and time‑series aggregated insights.

- REST API – A Flask application exposes the latest aggregated data for each department.

- Interactive Dashboard – A React frontend displays real‑time metrics and alerts, pulling data from the Flask API.

- Optional Monitoring – Grafana can be used to build custom dashboards on top of Cassandra.

## Technology Stack
- Apache Kafka – Message broker for event ingestion.

- Apache Spark – Structured Streaming for real‑time processing.

- Cassandra – Distributed NoSQL database for persistent storage.

- Flask – Lightweight Python web framework for the API.

- React – Frontend library for the dashboard.

- Grafana – Visualization and monitoring platform.

- Docker – Containerisation of all services except the local Python scripts (Spark and data generator run outside containers for simplicity).

## Architecture Overview

- **Kafka** – Message broker for raw hospital events.
- **Spark Structured Streaming** – Consumes from Kafka, computes windowed aggregations (e.g., average occupancy, wait times, incident counts) and writes both raw events and aggregated insights to Cassandra.
- **Cassandra** – Scalable, fault‑tolerant storage for raw events and time‑series insights.
- **Flask API** – Exposes the latest insights to the frontend.
- **React Dashboard** – Visualizes real‑time metrics and alerts.
- **Grafana** – Optional monitoring and alerting on the same Cassandra data.

## Prerequisites

- Docker & Docker Compose (v2.x)
- Python 3.10+
- Node.js 18+ and npm
- Java 8 or 11 (for Spark, if running locally)
- Apache Spark 3.5.0 (download and set `SPARK_HOME` if you intend to use `spark-submit`)


## Setup & Installation

### 1. Clone the repository
```bash
git clone https://github.com/jmreddy2106/hackfest-2026
cd hospital-pipeline
```

## Project Structure
```
hospital-pipeline/
├── docker-compose.yml          ← main file below
├── cassandra-init/             ← optional init scripts
│   └── init.cql
├── flask-backend/              ← your Flask app
│   ├── app.py
│   ├── requirements.txt
│   └── Dockerfile              ← optional if you want to containerize Flask
├── react-frontend/             ← your React app
│   ├── src/
│   ├── public/
│   ├── package.json
│   └── Dockerfile              ← optional
├── data_generator.py           ← run locally
└── spark_processor.py          ← run locally
│__ requirements.txt            ← run locally
```
---

```bash
# Docker + Docker Compose
docker --version
docker compose version     # should show v2.x

# Python 3.10+ (for local scripts)
python --version

# Node.js 18+ (for React)
node --version
npm --version

```
---

## Normal startup sequence

```bash
# From project root (hospital-pipeline/)

# Step A: Start all Docker services in background
docker compose build --no-cache
docker compose up -d --build

# Wait ~30–60 seconds for everything to be healthy
# You can watch logs if you want:
# docker compose logs -f cassandra
# docker compose logs -f grafana
# docker compose logs -f flask-backend

# Step B: In separate terminals, run the two local processes

# Terminal 1 – Data Generator
python data_generator.py

# Terminal 2 – Spark Streaming Processor
python spark_processor.py
# (or spark-submit spark_processor.py if you prefer)

# Step C: Open the dashboard in browser
# Option 1: Flask background API (NOTE: Wait for cassandra to load)
open http://lcoalhost:5000/api/insights 
# Option 1: React frontend (recommended for your custom dashboard)
open http://localhost:3001
# or
# http://127.0.0.1:3001

# Option 2: Grafana (if you want classic dashboard / alerts)
open http://localhost:3000
# login: admin / admin123

# Kill entire container 
docker compose down -v
```

---



