# producer.py

from confluent_kafka import Producer
import json
import time
import random

# Kafka broker configuration
KAFKA_BROKER = "localhost:9092"
RAW_DATA_TOPIC = "raw-data"

# Data simulation parameters
SENSOR_COUNT = 10
SIMULATION_DURATION_SECONDS = 300
MESSAGE_INTERVAL_SECONDS = 1
ANOMALY_PROBABILITY = 0.05
ANOMALY_SPIKE_FACTOR = 5

def generate_sensor_data(sensor_id, timestep):
    """
    Generates a simulated sensor reading (a sine wave) with occasional spikes.
    """
    base_value = 100 + 50 * (random.uniform(-1, 1))
    
    # Introduce a random spike as an anomaly with a low probability
    if random.random() < ANOMALY_PROBABILITY:
        anomaly_spike = base_value + base_value * ANOMALY_SPIKE_FACTOR * random.random()
        return anomaly_spike
    return base_value

def run_producer():
    """
    Creates a Kafka producer and sends simulated sensor data to a topic.
    """
    print(f"Connecting to Kafka broker at {KAFKA_BROKER}...")
    try:
        producer = Producer({'bootstrap.servers': KAFKA_BROKER})
        print("Producer connected successfully.")
    except Exception as e:
        print(f"Error connecting to Kafka: {e}")
        return

    start_time = time.time()
    timestep = 0
    while time.time() - start_time < SIMULATION_DURATION_SECONDS:
        for sensor_id in range(SENSOR_COUNT):
            value = generate_sensor_data(sensor_id, timestep)
            data_point = {
                "sensor_id": f"sensor_{sensor_id}",
                "timestamp": int(time.time()),
                "value": round(value, 2)
            }
            
            # Publish the data to the Kafka topic
            try:
                producer.poll(0)
                producer.produce(RAW_DATA_TOPIC, value=json.dumps(data_point).encode("utf-8"))
                print(f"Sent: {data_point}")
            except Exception as e:
                print(f"Error sending message: {e}")
                
        # Pause to simulate a real-time stream
        time.sleep(MESSAGE_INTERVAL_SECONDS)
        timestep += 1

    producer.flush()
    producer.close()
    print("Producer finished.")

if __name__ == "__main__":
    run_producer()
