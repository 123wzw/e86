import asyncio
import json
import sys
import threading
import time

import aiocoap
import paho.mqtt.client as mqtt

GATEWAY_COAP_HOST = "localhost"
GATEWAY_COAP_PORT = 5684
MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_COMMAND_TOPIC = "devices/command"

received_commands = []


def on_mqtt_connect(client, userdata, flags, rc):
    if rc == 0:
        print(f"[MQTT] Connected to broker, subscribing to {MQTT_COMMAND_TOPIC}")
        client.subscribe(MQTT_COMMAND_TOPIC)
    else:
        print(f"[MQTT] Connection failed with code {rc}")


def on_mqtt_message(client, userdata, msg):
    try:
        payload = msg.payload.decode('utf-8')
        command = json.loads(payload)
        received_commands.append(command)
        print(f"\n[MQTT] Received command on {msg.topic}:")
        print(json.dumps(command, indent=2))
    except Exception as e:
        print(f"[MQTT] Error processing message: {e}")


def start_mqtt_listener():
    client = mqtt.Client()
    client.on_connect = on_mqtt_connect
    client.on_message = on_mqtt_message
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    client.loop_start()
    return client


async def send_coap_command(command: dict):
    uri = f"coap://{GATEWAY_COAP_HOST}:{GATEWAY_COAP_PORT}/command"
    payload = json.dumps(command).encode('utf-8')

    request = aiocoap.Message(
        uri=uri,
        code=aiocoap.PUT,
        payload=payload
    )

    print(f"\n[CoAP] Sending PUT to {uri}:")
    print(json.dumps(command, indent=2))

    try:
        response = await asyncio.wait_for(
            aiocoap.Context.create_client_context().request(request).response,
            timeout=10
        )
        print(f"[CoAP] Response: {response.code}")
        if response.payload:
            try:
                response_data = json.loads(response.payload.decode('utf-8'))
                print(json.dumps(response_data, indent=2))
            except:
                print(response.payload.decode('utf-8'))
        return True
    except Exception as e:
        print(f"[CoAP] Error: {e}")
        return False


async def main():
    print("=" * 60)
    print("Testing Bidirectional Communication")
    print("=" * 60)

    print("\n1. Starting MQTT listener to receive commands...")
    mqtt_client = start_mqtt_listener()
    time.sleep(1)

    print("\n2. Sending test commands via CoAP PUT...")

    commands = [
        {
            "device_id": "device_001",
            "command": "set_power",
            "value": "on",
            "timestamp": time.time()
        },
        {
            "device_id": "device_001",
            "command": "set_threshold",
            "value": 25.5,
            "unit": "C",
            "timestamp": time.time()
        },
        {
            "device_id": "device_002",
            "command": "reboot",
            "delay_seconds": 10,
            "timestamp": time.time()
        }
    ]

    for i, cmd in enumerate(commands, 1):
        print(f"\n--- Command {i}/{len(commands)} ---")
        success = await send_coap_command(cmd)
        if not success:
            print("Warning: Command may not have been sent successfully")
        await asyncio.sleep(1)

    print("\n" + "=" * 60)
    print("Waiting for MQTT messages to be received...")
    print("(Press Ctrl+C to exit)")
    print("=" * 60)

    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        print("\n\nStopping test...")

    mqtt_client.loop_stop()
    mqtt_client.disconnect()

    print(f"\nSummary:")
    print(f"  Commands sent via CoAP: {len(commands)}")
    print(f"  Commands received via MQTT: {len(received_commands)}")

    if len(received_commands) == len(commands):
        print("\n✓ SUCCESS: All commands were forwarded correctly!")
    else:
        print("\n⚠ Warning: Some commands may not have been forwarded")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nTest aborted by user")
