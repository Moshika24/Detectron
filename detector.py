# detector.py

from confluent_kafka import Consumer, Producer
import json
import joblib
import pandas as pd
import sys

# Kafka broker and topics
KAFKA_BROKER = "localhost:9092"
RAW_DATA_TOPIC = "raw-data"
ANOMALIES_TOPIC = "anomalies"

# The path to the trained model file
MODEL_FILE = "isolation_forest.joblib"

def load_model(filename):
    """
    Loads a pre-trained machine learning model from a file.
    """
    print(f"Loading model from {filename}...")
    try:
        model = joblib.load(filename)
        print("Model loaded successfully.")
        return model
    except FileNotFoundError:
        print(f"Error: Model file '{filename}' not found. Please run train.py first.", file=sys.stderr)
        return None

def run_detector(model):
    """
    Runs the Kafka consumer to detect anomalies in real time.
    """
    # Set up the consumer to read from the raw data topic
    print(f"Subscribing to topic: {RAW_DATA_TOPIC}")
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'detector-group',
        'auto.offset.reset': 'earliest'
    })
    consumer.subscribe([RAW_DATA_TOPIC])

    # Set up the producer to send anomalies to the anomalies topic
    producer = Producer({'bootstrap.servers': KAFKA_BROKER})
    
    print("Starting anomaly detection consumer...")
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == "PARTITION_EOF":
                    continue
                else:
                    print(f"Consumer error: {message.error()}", file=sys.stderr)
                    continue

            data = json.loads(message.value().decode('utf-8'))
            df = pd.DataFrame([data])
            
            try:
                prediction = model.predict(df[['value']])
                score = model.decision_function(df[['value']])
                
                # Anomaly prediction is -1, normal is 1
                if prediction == -1:
                    print(f"ANOMALY DETECTED: {data}")
                    
                    # Enrich the data with anomaly score
                    data["anomaly_score"] = float(score)
                    data["prediction"] = int(prediction)
                    
                    # Publish the enriched data to the anomalies topic
                    producer.poll(0)
                    producer.produce(ANOMALIES_TOPIC, value=json.dumps(data).encode('utf-8'))
            
            except Exception as e:
                print(f"Error processing message: {e}", file=sys.stderr)
    finally:
        consumer.close()
        producer.flush()

if __name__ == "__main__":
    trained_model = load_model(MODEL_FILE)
    if trained_model:
        run_detector(trained_model)
