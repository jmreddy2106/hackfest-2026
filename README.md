# Hospital Data Pipeline Project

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
```
---

## Prerequisites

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


## One-time setup

```bash
# Go to project root
cd hospital-pipeline

# 1. Install Python dependencies (local scripts + Flask if developing locally)
pip install kafka-python pyspark cassandra-driver flask flask-cors

# 2. Install React dependencies
cd react-frontend
npm install
cd ..

# 3. (Optional) Build everything once
docker compose build

```

---

## Normal startup sequence

```bash
# From project root (hospital-pipeline/)

# Step A: Start all Docker services in background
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
# Option 1: React frontend (recommended for your custom dashboard)
open http://localhost:3001
# or
# http://127.0.0.1:3001

# Option 2: Grafana (if you want classic dashboard / alerts)
open http://localhost:3000
# login: admin / admin123

```

---



