# Airflow V2 - Model Training Pipeline

A containerized Apache Airflow 3.2.1 setup for automated machine learning model training and selection workflows using Colima (Container Runtimes on macOS) with Docker Compose, PostgreSQL, and Redis.

## 📋 Table of Contents

- [Overview](#overview)
- [Project Structure](#project-structure)
- [Architecture](#architecture)
- [Workflows](#workflows)
- [Getting Started](#getting-started)
- [Colima Setup](#colima-setup)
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

- **Colima** (Container Runtimes on macOS) - lightweight alternative to Docker Desktop
- **Docker CLI** and **Docker Compose** (compatible with Colima)
- Python 3.8+ (for local development)
- 4GB+ RAM available for containers
- macOS 11+ with Apple Silicon or Intel processor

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

## 🐋 Colima Setup

Colima is a lightweight container runtime for macOS that provides Docker CLI compatibility without the resource overhead of Docker Desktop.

### Install Colima

#### Using Homebrew (Recommended)
```bash
brew install colima
brew install docker docker-compose
```

#### Manual Installation
Download from: [Colima Releases](https://github.com/abiosoft/colima/releases)

### Start Colima

**First Time Setup:**
```bash
# Start Colima with 4GB memory and 2 CPUs
colima start --memory 4 --cpu 2

# Verify installation
docker ps
```

**Subsequent Starts:**
```bash
# Start Colima (uses previous configuration)
colima start

# Check status
colima status
```

### Colima Configuration

Edit `~/.colima/default/colima.yaml` to customize:
```yaml
cpu: 2
memory: 4
disk: 50
runtime: docker  # or containerd
```

Apply changes:
```bash
colima start --edit
```

### Stop Colima

```bash
# Gracefully stop Colima
colima stop

# Force stop (if needed)
colima stop --force
```

### Troubleshooting Colima

| Issue | Solution |
|-------|----------|
| `Cannot connect to Docker daemon` | Run `colima start` |
| `Colima not starting` | Check logs: `colima logs` |
| `Connection timeout` | Restart: `colima stop && colima start` |
| `Volume mount issues` | Ensure paths are within `$HOME` (Colima limitation) |

### Colima vs Docker Desktop

| Feature | Colima | Docker Desktop |
|---------|--------|----------------|
| **Memory Usage** | ~200MB idle | ~500MB+ idle |
| **CPU Overhead** | Minimal | Higher |
| **Cost** | Free & Open Source | Free (Personal) / Paid (Pro) |
| **macOS Support** | 11+ | 11+ |
| **Performance** | Optimized for M1/M2 | Good |
| **GUI** | CLI only | Full UI |
| **Kubernetes** | Can enable | Built-in |

**Benefits for this project:**
- ✅ Lighter resource footprint
- ✅ Faster startup on Apple Silicon
- ✅ Perfect for local development
- ✅ Full Docker Compose compatibility

## 🏃 Running the Project

### Using Docker Compose with Colima

1. **Ensure Colima is running**
   ```bash
   colima start
   docker ps  # Verify connection
   ```

2. **Initialize the database**
   ```bash
   docker compose up airflow-init
   ```

3. **Start all services**
   ```bash
   docker compose up -d
   ```

4. **Access Airflow Web UI**
   - URL: http://localhost:8080
   - Username: `airflow`
   - Password: `airflow`

5. **View DAG Logs**
   ```bash
   tail -f logs/dag_id=mydag/run_id=*/task_id=*/logs.txt
   ```

6. **Check container status**
   ```bash
   docker compose ps
   docker compose logs airflow-scheduler  # View scheduler logs
   ```

7. **Stop services**
   ```bash
   docker compose down
   ```

8. **Stop Colima** (when done with development)
   ```bash
   colima stop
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

### Common Issues

| Issue | Solution |
|-------|----------|
| `Cannot connect to Docker daemon` | Start Colima: `colima start` |
| Containers won't start | Verify Colima running: `colima status`; check disk space |
| Port 8080 already in use | Change port in docker-compose.yaml or kill process: `lsof -i :8080` |
| Database connection errors | Ensure postgres healthy: `docker compose ps` |
| Task failures | Check logs: `docker compose logs airflow-scheduler` |
| Colima socket error (`ENOENT`) | Restart Colima: `colima stop && colima start` |
| Volume permissions denied | Ensure paths under `$HOME`; set correct AIRFLOW_UID |

### Quick Diagnostics

```bash
# Check Colima status
colima status

# View Colima logs
colima logs

# List running containers
docker ps

# Inspect specific container
docker inspect <container_id>

# Check resource usage
colima stats
```

## 📝 Notes

- This setup uses **CeleryExecutor** for distributed task execution
- **PostgreSQL** stores metadata, configuration, and execution history
- **Redis** acts as the message broker for task distribution
- DAGs are automatically discovered from the `dags/` folder
- Logs are persisted in the `logs/` directory
- **Colima** runs as lightweight container runtime, significantly reducing memory/CPU overhead
- All file paths must be within `$HOME` directory for Colima volume mounts
- Consider increasing Colima memory if DAGs are memory-intensive: `colima start --memory 8`

## 📚 Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow Docker Stack](https://airflow.apache.org/docs/docker-stack/)
- [DAG Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Colima GitHub Repository](https://github.com/abiosoft/colima)
- [Colima Documentation](https://github.com/abiosoft/colima#readme)

---

**Last Updated**: May 3, 2026  
**Container Runtime**: Colima (Lightweight container runtime for macOS)
