# alerter.py

from confluent_kafka import Consumer
import json
import os
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

# Kafka broker and topic
KAFKA_BROKER = "localhost:9092"
ANOMALIES_TOPIC = "anomalies"

# Slack configuration (requires SLACK_TOKEN environment variable)
# NOTE: Make sure to set your SLACK_TOKEN environment variable
# on your system before running this script.
SLACK_TOKEN = os.environ.get("SLACK_TOKEN")
SLACK_CHANNEL = "#bot-updates"  # Or a channel ID

def run_alerter():
    """
    Runs the Kafka consumer to send Slack alerts for detected anomalies.
    """
    if not SLACK_TOKEN:
        print("Error: SLACK_TOKEN environment variable not set.")
        print("Please set it using 'set SLACK_TOKEN=your_token' (Windows CMD) or 'export SLACK_TOKEN=your_token' (Linux/macOS).")
        return

    # Initialize the Slack WebClient
    slack_client = WebClient(token=SLACK_TOKEN)

    # Set up the consumer to read from the anomalies topic
    print(f"Subscribing to topic: {ANOMALIES_TOPIC}")
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'alerter-group',
        'auto.offset.reset': 'earliest'
    })
    consumer.subscribe([ANOMALIES_TOPIC])

    print("Starting Slack alerter consumer...")
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == "PARTITION_EOF":
                    continue
                else:
                    print(f"Consumer error: {message.error()}")
                    continue

            anomaly_data = json.loads(message.value().decode('utf-8'))
            
            # Create a human-readable message from the anomaly data
            alert_message = (
                f"ALERT: Anomaly Detected!\n"
                f"Sensor ID: {anomaly_data['sensor_id']}\n"
                f"Timestamp: {anomaly_data['timestamp']}\n"
                f"Value: {anomaly_data['value']}\n"
                f"Anomaly Score: {anomaly_data['anomaly_score']:.2f}\n"
            )
            
            print(f"Sending Slack alert for: {anomaly_data}")
            
            try:
                # Send the message to the Slack channel
                response = slack_client.chat_postMessage(
                    channel=SLACK_CHANNEL,
                    text=alert_message
                )
                print("Alert sent successfully.")
            except SlackApiError as e:
                print(f"Error sending Slack message: {e.response['error']}")
    finally:
        consumer.close()

if __name__ == "__main__":
    run_alerter()
