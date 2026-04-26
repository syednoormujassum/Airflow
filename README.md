# Airflow V2 - Model Training Pipeline

A containerized Apache Airflow 3.2.1 setup for automated machine learning model training and selection workflows using Docker Compose with PostgreSQL and Redis.

## 📋 Table of Contents

- [Overview](#overview)
- [Project Structure](#project-structure)
- [Architecture](#architecture)
- [Workflows](#workflows)
- [Getting Started](#getting-started)
- [Running the Project](#running-the-project)
- [Configuration](#configuration)

## 🎯 Overview

This project demonstrates a complete Airflow 2.0+ DAG (Directed Acyclic Graph) setup for:
- **Parallel Model Training**: Simultaneously train three different ML models
- **Automatic Selection**: Use a branching operator to choose the best model based on accuracy
- **Task Execution**: Execute downstream tasks based on model performance

## 📁 Project Structure

```
Airflow_V2/
├── dags/
│   ├── mydag.py                 # Main DAG with model training workflow
│   └── __pycache__/
├── config/
│   └── airflow.cfg              # Airflow configuration file
├── logs/
│   └── dag_id=mydag/            # DAG execution logs
├── plugins/                      # Custom Airflow plugins
├── docker-compose.yaml          # Docker Compose configuration
├── pyproject.toml               # Python project metadata
├── main.py                      # Entry point
└── README.md                    # This file
```

## 🏗️ Architecture

### System Components

```
┌─────────────────────────────────────────────────────────────┐
│                    Docker Compose Network                    │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────────┐    ┌──────────────────┐               │
│  │   PostgreSQL     │    │     Redis        │               │
│  │  (Metadata DB)   │    │  (Message Broker)│               │
│  │  Port: 5432      │    │  Port: 6379      │               │
│  └──────────────────┘    └──────────────────┘               │
│         ▲                         ▲                          │
│         │                         │                          │
│  ┌──────┴─────────────┬──────────┴──────┐                   │
│  │  Scheduler         │  Web UI          │                  │
│  │  (Orchestration)   │  (Port: 8080)    │                  │
│  └────────────────────┴─────────────────┘                   │
│         ▲                                                     │
│         │                                                     │
│  ┌──────┴─────────────────────────────────┐                 │
│  │   Celery Workers                       │                 │
│  │   (Task Execution - CeleryExecutor)    │                 │
│  └────────────────────────────────────────┘                 │
│                                                               │
└─────────────────────────────────────────────────────────────┘
```

## 🔄 Workflows

### Main DAG: Model Training Pipeline (`mydag.py`)

This DAG implements a machine learning model selection workflow with parallel training and branching logic.

#### Workflow Diagram

```
                    START
                      │
       ┌──────────────┼──────────────┐
       │              │              │
       ▼              ▼              ▼
  ┌─────────┐   ┌─────────┐   ┌─────────┐
  │Training │   │Training │   │Training │
  │Model A  │   │Model B  │   │Model C  │
  │(Acc: 1) │   │(Acc: 2) │   │(Acc: 0) │
  └────┬────┘   └────┬────┘   └────┬────┘
       │              │              │
       └──────────────┼──────────────┘
                      │
         Collect Accuracies = [1, 2, 0]
                      │
                      ▼
           ┌──────────────────────┐
           │  Choose Best Model   │
           │   (Branch Operator)  │
           │  max(acc) = 2 > 2?   │
           │  Result: False       │
           └──────────┬───────────┘
                      │
                      ▼
           ┌──────────────────────┐
           │  Inaccurate Path     │
           │ (Echo: 'inaccurate') │
           └──────────┬───────────┘
                      │
                      ▼
                    END
```

#### Task Details

| Task | Type | Description | Output |
|------|------|-------------|--------|
| `training_model_a` | Python | Trains Model A | Returns accuracy: 1 |
| `training_model_b` | Python | Trains Model B | Returns accuracy: 2 |
| `training_model_c` | Python | Trains Model C | Returns accuracy: 0 |
| `choose_best_model` | Branch | Selects best model based on accuracy threshold (>2) | Routes to "accurate" or "inaccurate" |
| `accurate` | Bash | Executes when best model accuracy > 2 | Echoes "accurate" |
| `inaccurate` | Bash | Executes when best model accuracy ≤ 2 | Echoes "inaccurate" |

#### Execution Logic

```
Step 1: Parallel Training
  └─ Models A, B, and C train in parallel
  └─ Each returns an accuracy score

Step 2: Accuracy Aggregation
  └─ Combine results: [1, 2, 0]
  └─ Identify best: max = 2

Step 3: Branch Decision
  └─ Condition: max_accuracy > 2?
  └─ Result: 2 is NOT > 2 → False

Step 4: Execute Path
  └─ Execute "inaccurate" task
  └─ Print: "inaccurate"
```

## 🚀 Getting Started

### Prerequisites

- Docker & Docker Compose
- Python 3.8+ (for local development)
- 4GB+ RAM available for containers

### Initial Setup

1. **Clone/Access the repository**
   ```bash
   cd /Users/syednoormujassum/Documents/Airflow_V2
   ```

2. **Create .env file** (if not exists)
   ```bash
   echo "AIRFLOW_UID=$(id -u)" > .env
   echo "ENV_FILE_PATH=.env" >> .env
   ```

3. **Generate Fernet Key** (for encryption)
   ```bash
   python -c "from cryptography.fernet import Fernet; print('FERNET_KEY=' + Fernet.generate_key().decode())" >> .env
   ```

## 🏃 Running the Project

### Using Docker Compose

1. **Initialize the database**
   ```bash
   docker-compose up airflow-init
   ```

2. **Start all services**
   ```bash
   docker-compose up -d
   ```

3. **Access Airflow Web UI**
   - URL: http://localhost:8080
   - Username: `airflow`
   - Password: `airflow`

4. **View DAG Logs**
   ```bash
   tail -f logs/dag_id=mydag/run_id=*/task_id=*/logs.txt
   ```

5. **Stop services**
   ```bash
   docker-compose down
   ```

### Using Virtual Environment (Local Development)

1. **Create and activate virtual environment**
   ```bash
   python -m venv .venv
   source .venv/bin/activate
   ```

2. **Run main.py**
   ```bash
   python main.py
   ```

## ⚙️ Configuration

### Environment Variables

Key variables in `docker-compose.yaml`:

| Variable | Default | Purpose |
|----------|---------|---------|
| `AIRFLOW_IMAGE_NAME` | apache/airflow:3.2.1 | Docker image version |
| `AIRFLOW_UID` | 50000 | Container user ID |
| `_AIRFLOW_WWW_USER_USERNAME` | airflow | Web UI username |
| `_AIRFLOW_WWW_USER_PASSWORD` | airflow | Web UI password |
| `AIRFLOW__CORE__EXECUTOR` | CeleryExecutor | Task execution engine |
| `AIRFLOW__CELERY__BROKER_URL` | redis://:@redis:6379/0 | Message broker |
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | postgresql://airflow:airflow@postgres/airflow | Metadata database |

### Airflow Config

Configuration in `config/airflow.cfg`:
- DAGs are paused on creation
- Example DAGs are loaded
- Health check enabled on scheduler

## 📊 Monitoring

### View Active DAGs

```bash
# Using Web UI
Open http://localhost:8080 → DAGs tab

# Using CLI
docker-compose exec airflow-scheduler airflow dags list
```

### Check Task Status

```bash
# View recent DAG runs
docker-compose exec airflow-scheduler airflow dags list-runs

# View specific task logs
docker-compose exec airflow-scheduler airflow tasks logs mydag <task_id> <run_id>
```

### Database

PostgreSQL runs on `localhost:5432`:
- Username: `airflow`
- Password: `airflow`
- Database: `airflow`

## 🔧 Troubleshooting

| Issue | Solution |
|-------|----------|
| Containers won't start | Check Docker daemon is running; verify disk space |
| Port 8080 already in use | Change port in docker-compose.yaml or kill process |
| Database connection errors | Ensure postgres service is healthy: `docker-compose ps` |
| Task failures | Check logs: `docker-compose logs airflow-scheduler` |

## 📝 Notes

- This setup uses **CeleryExecutor** for distributed task execution
- **PostgreSQL** stores metadata, configuration, and execution history
- **Redis** acts as the message broker for task distribution
- DAGs are automatically discovered from the `dags/` folder
- Logs are persisted in the `logs/` directory

## 📚 Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow Docker Stack](https://airflow.apache.org/docs/docker-stack/)
- [DAG Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

---

**Last Updated**: April 26, 2026
