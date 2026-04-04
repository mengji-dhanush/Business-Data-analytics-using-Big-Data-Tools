# =====================================
# Flask Web App with Kafka Integration
# Reviews flow: UI → Kafka → Spark ML → Kafka → UI
# =====================================

import os
import sys
import json
import uuid
import time
import threading
from pathlib import Path
from flask import Flask, render_template, request, jsonify

# ================================
# Kafka Imports
# ================================

from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable

# ================================
# Config
# ================================

KAFKA_BROKER = "localhost:9092"
REVIEWS_TOPIC = "reviews"
RESULTS_TOPIC = "results"
RESULT_TIMEOUT = 30  # seconds to wait for ML result

NUMERIC_COLUMNS = [
    "rating",
    "reviewUsefulCount",
    "friendCount",
    "reviewCount",
    "firstCount",
    "usefulCount",
    "coolCount",
    "funnyCount",
    "complimentCount",
    "tipCount",
    "fanCount",
    "restaurantRating",
    "ReviewLength"
]

# ================================
# Thread-safe Results Store
# ================================

results_store = {}
results_lock = threading.Lock()

# ================================
# Flask App
# ================================

app = Flask(__name__)

# ================================
# Kafka Producer (lazy init)
# ================================

_producer = None


def get_producer():
    """Lazily initialize the Kafka producer."""
    global _producer
    if _producer is None:
        try:
            _producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3
            )
            print("✅ Kafka Producer connected")
        except NoBrokersAvailable:
            print("❌ Cannot connect to Kafka at", KAFKA_BROKER)
            raise
    return _producer


# ================================
# Background Result Consumer Thread
# ================================

def result_consumer_thread():
    """
    Background thread that continuously consumes from the 'results' topic
    and stores results keyed by request_id.
    """
    print("🔄 Starting background result consumer...")

    while True:
        try:
            consumer = KafkaConsumer(
                RESULTS_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset="latest",
                group_id="flask-result-consumer",
                value_deserializer=lambda x: json.loads(x.decode("utf-8")),
                consumer_timeout_ms=1000  # poll timeout
            )
            print("✅ Background result consumer connected")

            while True:
                # poll() returns records in batches
                records = consumer.poll(timeout_ms=500)
                for tp, messages in records.items():
                    for message in messages:
                        result = message.value
                        req_id = result.get("request_id")
                        if req_id:
                            with results_lock:
                                results_store[req_id] = result
                            print(f"📥 Result received for request {req_id[:8]}...")

        except NoBrokersAvailable:
            print("⚠️ Result consumer: Kafka not available, retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"⚠️ Result consumer error: {e}, retrying in 5s...")
            time.sleep(5)


# Start background thread
consumer_thread = threading.Thread(target=result_consumer_thread, daemon=True)
consumer_thread.start()


# ================================
# Helper: Wait for Result
# ================================

def wait_for_result(request_id, timeout=RESULT_TIMEOUT):
    """Poll the results_store for a result matching request_id."""
    start = time.time()
    while time.time() - start < timeout:
        with results_lock:
            if request_id in results_store:
                return results_store.pop(request_id)
        time.sleep(0.3)
    return None


# ================================
# Routes
# ================================

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/predict", methods=["POST"])
def predict():
    """Form-based prediction via Kafka pipeline."""

    review_text = request.form.get("reviewContent", "").strip()
    if not review_text:
        return render_template("index.html", error="Please enter a review.")

    # Build message with all features
    request_id = str(uuid.uuid4())

    message = {
        "request_id": request_id,
        "reviewContent": review_text,
    }

    # Add numeric features
    for col in NUMERIC_COLUMNS:
        val = request.form.get(col, "0")
        try:
            message[col] = float(val) if val else 0.0
        except ValueError:
            message[col] = 0.0

    # Send to Kafka
    try:
        producer = get_producer()
        producer.send(REVIEWS_TOPIC, message)
        producer.flush()
        print(f"📤 Sent review to Kafka (request_id: {request_id[:8]}...)")
    except Exception as e:
        return render_template("index.html", error=f"Kafka error: {e}")

    # Wait for result from consumer
    result = wait_for_result(request_id)

    if result is None:
        return render_template(
            "index.html",
            error="⏱️ Timeout: ML consumer did not respond within 30 seconds. "
                  "Make sure consumer_ml.py is running."
        )

    return render_template("index.html", result=result, kafka=True)


@app.route("/api/predict", methods=["POST"])
def api_predict():
    """JSON API prediction via Kafka pipeline."""

    data = request.get_json()
    if not data or not data.get("reviewContent"):
        return jsonify({"error": "reviewContent is required"}), 400

    request_id = str(uuid.uuid4())

    message = {"request_id": request_id, **data}

    # Add defaults for missing numeric columns
    for col in NUMERIC_COLUMNS:
        if col not in message:
            message[col] = 0.0

    try:
        producer = get_producer()
        producer.send(REVIEWS_TOPIC, message)
        producer.flush()
    except Exception as e:
        return jsonify({"error": f"Kafka error: {e}"}), 500

    result = wait_for_result(request_id)

    if result is None:
        return jsonify({"error": "Timeout waiting for ML consumer"}), 504

    return jsonify(result)


@app.route("/health")
def health():
    """Health check endpoint."""
    kafka_ok = False
    try:
        get_producer()
        kafka_ok = True
    except Exception:
        pass

    return jsonify({
        "status": "ok",
        "kafka": "connected" if kafka_ok else "disconnected"
    })


if __name__ == "__main__":
    print("\n" + "=" * 50)
    print("  Fake Review Detection — Kafka Pipeline")
    print("=" * 50)
    print(f"  Kafka Broker : {KAFKA_BROKER}")
    print(f"  Producer Topic: {REVIEWS_TOPIC}")
    print(f"  Results Topic : {RESULTS_TOPIC}")
    print("=" * 50 + "\n")
    app.run(debug=False, port=5000)