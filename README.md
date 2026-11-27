# Real-Time E-Commerce Fraud Detection Pipeline

A streaming system that detects suspicious e-commerce transactions as they happen. Transactions flow through Kafka and Spark, get scored by a machine learning model and a rule engine together, and each one ends with a recommended action: **allow**, **verify**, or **block**.
---

## Table of Contents
- [Problem](#problem)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [How Detection Works](#how-detection-works)
- [Tech Stack](#tech-stack)
- [Results](#results)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Monitoring and Alerting](#monitoring-and-alerting)
- [Limitations](#limitations)
- [Future Work](#future-work)
- [Author](#author)

---

## Problem

Fraud has to be caught while the transaction is happening, not hours later in a batch report. Blocking everything suspicious also hurts genuine customers. This project handles both: it scores each transaction in real time and recommends a proportionate action instead of a simple yes or no.

## Key Features

- **Real-time streaming:** processes 500+ events per second using Kafka and Spark.
- **Hybrid detection:** combines a machine learning anomaly detector with a rule engine, so the two cover each other's weaknesses.
- **Behavioral feature engineering:** builds features that capture high-risk patterns in streaming transaction data.
- **Risk scoring and decision layer:** merges all signals into one risk score and recommends allow, verify, or block.
- **Live monitoring and alerting:** shows system health and fraud activity as it happens.
- **Containerized:** runs the same way on any machine using Docker.

## Architecture

```
 Transaction        +-------+       +---------+       +---------------------------+
 source / producer  | Kafka | ----> |  Spark  | ----> | Feature engineering       |
 ------------------>| topic |       | stream  |       |   |-> ML anomaly detector |
                    +-------+       +---------+       |   |-> Rule engine         |
                                                      +-------------+-------------+
                                                                    |
                                                                    v
                                                      +---------------------------+
                                                      | Risk scoring and decision |
                                                      | allow / verify / block    |
                                                      +-------------+-------------+
                                                                    |
                                                                    v
                                                      +---------------------------+
                                                      | Monitoring and alerting   |
                                                      +---------------------------+
```

> Replace this with a proper diagram image (draw.io or Excalidraw) once you have one. Add it as `docs/architecture.png` and reference it here.

## How Detection Works

1. **Ingest:** transactions are published to a Kafka topic. Kafka acts as a buffer between the event source and processing, so traffic spikes do not cause data loss.
2. **Process:** Spark consumes the stream and handles each event in near real time.
3. **Engineer features:** behavioral features compare each transaction against normal behavior.
   - Example features: `[list your actual features here, e.g. transaction amount vs user average, transaction frequency, time of day, location change]`
4. **Score with ML:** a Scikit-learn anomaly detection model flags unusual transactions, including patterns nobody wrote a rule for.
5. **Score with rules:** a rule engine catches known fraud patterns. Rules are fast and easy to explain.
6. **Decide:** the risk layer combines both results into one score and recommends an action.

| Risk level | Recommended action |
|------------|--------------------|
| Low        | Allow              |
| Medium     | Ask for verification |
| High       | Block              |

> Update the thresholds above to match your implementation.

**Why hybrid?** Rules are explainable and catch known fraud but miss new tactics. ML catches new patterns but is harder to explain and can raise false alarms. Combined, they are stronger than either alone.

## Tech Stack

| Area               | Tools         |
|--------------------|---------------|
| Language           | Python        |
| Streaming          | Apache Kafka  |
| Processing         | Apache Spark  |
| Machine learning   | Scikit-learn  |
| Containerization   | Docker        |

## Results

| Metric               | Value |
|----------------------|-------|
| Throughput           | 500+ events/sec |
| Precision            | `[add]` |
| Recall               | `[add]` |
| F1 score             | `[add]` |
| False-positive rate  | `[add]` |
| End-to-end latency   | `[add]` |

**Dataset:** `[name the dataset, and say clearly whether it is real, public, or simulated]`

> Fraud data is heavily imbalanced, so accuracy alone is misleading. Report precision, recall and false-positive rate.

## Project Structure

```
.
├── docker-compose.yml
├── producer/            # sends transactions to Kafka
├── streaming/           # Spark streaming job
├── features/            # feature engineering
├── models/              # trained anomaly detection model
├── rules/               # rule engine
├── decision/            # risk scoring and decision layer
├── monitoring/          # dashboards and alerts
├── requirements.txt
└── README.md
```

> This is a placeholder layout. Edit it to match your real folders.

## Getting Started

### Prerequisites
- Docker and Docker Compose
- Python 3.x (only if running parts outside Docker)

### Run

```bash
# 1. Clone the repository
git clone https://github.com/vinayp2219/<repo-name>.git
cd <repo-name>

# 2. Start Kafka, Spark and the other services
docker-compose up --build

# 3. Start the transaction producer
python producer/producer.py
```

> Replace the commands and file names with the real ones. If someone cannot run your project from this section, they will not look further.

### Stop

```bash
docker-compose down
```

## Monitoring and Alerting

The system shows live pipeline health and fraud activity, and raises alerts when high-risk transactions appear.

- Dashboard: `[describe or link, e.g. http://localhost:xxxx]`
- Alerts: `[describe what triggers an alert and where it goes]`

## Limitations

- `[e.g. trained on simulated or public data, which may not match real-world fraud]`
- `[e.g. model is not retrained automatically as fraud patterns change]`
- `[e.g. rule thresholds are set by hand]`

Stating limitations yourself shows you understand the system.

## Future Work

- Automatic model retraining on new data
- Threshold tuning based on measured business cost of false positives and missed fraud
- Model explainability for flagged transactions

## Author

**Pabbu Vinay Goud**
- LinkedIn: [linkedin.com/in/pabbu-vinay](https://linkedin.com/in/pabbu-vinay)
- GitHub: [github.com/vinayp2219](https://github.com/vinayp2219)
- Email: pabbuvinayg@gmail.com
