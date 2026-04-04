# Yelp Fake Review Detection & Sentiment Analysis — Big Data Project

Real-time review analysis powered by **Apache Kafka** streaming and **Apache Spark ML** models.

## Architecture

```
Browser (Submit Review)
    │
    ▼
Flask App (Kafka Producer)  ──►  Kafka Topic: "reviews"
                                       │
                                       ▼
                              Spark ML Consumer
                              (Fake Detection + Sentiment)
                                       │
                                       ▼
                                Kafka Topic: "results"
                                       │
                                       ▼
Flask App (Background Consumer)  ──►  Browser (Show Results)
```

## Prerequisites

- Python 3.10+
- Apache Spark 3.5.x
- Apache Kafka (with Zookeeper)
- Java 8 (Eclipse Adoptium / AdoptOpenJDK)

## Setup

### 1. Install Python Dependencies

```bash
pip install -r requirements.txt
```

### 2. Start Kafka

Open **3 separate terminals**:

**Terminal 1 — Zookeeper:**

```bash
cd C:\kafka
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

**Terminal 2 — Kafka Broker:**

```bash
cd C:\kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

**Terminal 3 — Create Topics (one-time):**

```bash
cd C:\kafka
.\bin\windows\kafka-topics.bat --create --topic reviews --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --create --topic results --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 3. Start the ML Consumer

```bash
python consumer_ml.py
```

Wait for `🟢 Ready — Waiting for reviews...` before proceeding.

### 4. Start the Flask Web App

```bash
python app.py
```

### 5. Open Browser

- http://localhost:5000

## How It Works

1. User submits a review through the web UI
2. Flask sends the review to Kafka's `reviews` topic with a unique request ID
3. The Spark ML consumer picks up the review in real-time
4. Two models run: **GBT Fake Review Detection** + **SVM Sentiment Analysis**
5. Results are published to Kafka's `results` topic
6. Flask's background thread picks up the result and displays it to the user

## Testing Without Web UI

You can also test the pipeline using the standalone producer:

```bash
python producer.py
```

This sends sample reviews to Kafka, and the consumer will process them.

> ⚠️ The app uses PySpark to load Spark ML pipelines. First startup may take a few seconds while models load.
