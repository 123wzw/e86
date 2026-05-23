import json
import time
import random
import paho.mqtt.client as mqtt

MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "sensors/data"


def generate_sensor_data():
    return {
        "sensor_id": f"sensor_{random.randint(1, 5)}",
        "temperature": round(random.uniform(20.0, 35.0), 2),
        "humidity": round(random.uniform(40.0, 80.0), 2),
        "pressure": round(random.uniform(1000.0, 1020.0), 2),
        "timestamp": time.time()
    }


def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("Connected to MQTT broker")
    else:
        print(f"Connection failed with code {rc}")


def main():
    client = mqtt.Client()
    client.on_connect = on_connect

    try:
        client.connect(MQTT_BROKER, MQTT_PORT, 60)
        client.loop_start()

        print(f"Publishing sensor data to {MQTT_TOPIC} (Ctrl+C to stop)...")

        while True:
            data = generate_sensor_data()
            payload = json.dumps(data)
            client.publish(MQTT_TOPIC, payload)
            print(f"Published: {payload}")
            time.sleep(2)

    except KeyboardInterrupt:
        print("\nStopping publisher...")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
