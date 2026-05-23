import json
import time
import random
import threading
import paho.mqtt.client as mqtt

MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "sensors/data"
MESSAGE_COUNT = 500
THREAD_COUNT = 4
DELAY_BETWEEN_MESSAGES = 0.01


def generate_sensor_data(thread_id: int, message_id: int):
    return {
        "sensor_id": f"thread_{thread_id}_sensor_{random.randint(1, 10)}",
        "temperature": round(random.uniform(20.0, 35.0), 2),
        "humidity": round(random.uniform(40.0, 80.0), 2),
        "pressure": round(random.uniform(1000.0, 1020.0), 2),
        "thread_id": thread_id,
        "message_id": message_id,
        "timestamp": time.time()
    }


def publisher_thread(thread_id: int, start_event: threading.Event):
    client = mqtt.Client()
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    client.loop_start()

    start_event.wait()

    for i in range(MESSAGE_COUNT):
        data = generate_sensor_data(thread_id, i)
        payload = json.dumps(data)
        client.publish(MQTT_TOPIC, payload)
        time.sleep(DELAY_BETWEEN_MESSAGES)

    client.loop_stop()
    client.disconnect()
    print(f"Thread {thread_id}: Published {MESSAGE_COUNT} messages")


def main():
    print(f"Starting high load test with {THREAD_COUNT} threads...")
    print(f"Each thread will publish {MESSAGE_COUNT} messages")
    print(f"Total expected messages: {THREAD_COUNT * MESSAGE_COUNT}")
    print(f"Delay between messages: {DELAY_BETWEEN_MESSAGES}s")
    print("=" * 50)

    start_event = threading.Event()
    threads = []

    for i in range(THREAD_COUNT):
        t = threading.Thread(target=publisher_thread, args=(i, start_event))
        threads.append(t)
        t.start()

    time.sleep(1)
    print("Starting all threads simultaneously...")
    start_event.set()

    for t in threads:
        t.join()

    print("=" * 50)
    print("High load test completed!")
    print(f"Total messages published: {THREAD_COUNT * MESSAGE_COUNT}")
    print("Check gateway and CoAP server logs for results")


if __name__ == "__main__":
    main()
