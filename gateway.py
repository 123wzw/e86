import asyncio
import json
import logging
import time
from datetime import datetime
from typing import Dict, Any, Optional
from dataclasses import dataclass

import aiocoap
import aiocoap.resource as resource
import paho.mqtt.client as mqtt

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("gateway")


@dataclass
class QueuedMessage:
    data: Dict[str, Any]
    retry_count: int = 0
    first_queued_at: float = 0.0
    last_attempt_at: Optional[float] = None


class GatewayStatus:
    def __init__(self, max_queue_size: int):
        self.start_time = time.time()
        self.max_queue_size = max_queue_size
        self.mqtt_connected = False
        self.messages_received = 0
        self.messages_forwarded = 0
        self.messages_failed = 0
        self.messages_dropped = 0
        self.messages_retried = 0
        self.queue_size = 0
        self.active_workers = 0
        self.last_message_time = None
        self.last_message_content = None
        self.commands_received = 0
        self.commands_published = 0
        self.commands_failed = 0
        self.last_command_time = None
        self.last_command_content = None

    def get_status(self) -> Dict[str, Any]:
        return {
            "uptime_seconds": int(time.time() - self.start_time),
            "start_time": datetime.fromtimestamp(self.start_time).isoformat(),
            "mqtt_connected": self.mqtt_connected,
            "messages_received": self.messages_received,
            "messages_forwarded": self.messages_forwarded,
            "messages_failed": self.messages_failed,
            "messages_dropped": self.messages_dropped,
            "messages_retried": self.messages_retried,
            "commands_received": self.commands_received,
            "commands_published": self.commands_published,
            "commands_failed": self.commands_failed,
            "queue": {
                "current_size": self.queue_size,
                "max_size": self.max_queue_size,
                "utilization": f"{(self.queue_size / self.max_queue_size * 100):.1f}%"
            },
            "active_workers": self.active_workers,
            "last_message_time": self.last_message_time,
            "last_message_content": self.last_message_content,
            "last_command_time": self.last_command_time,
            "last_command_content": self.last_command_content
        }


class StatusResource(resource.Resource):
    def __init__(self, status: GatewayStatus):
        super().__init__()
        self.status = status

    async def render_get(self, request):
        status_data = json.dumps(self.status.get_status()).encode('utf-8')
        return aiocoap.Message(
            content_format=aiocoap.numbers.media_types_rev['application/json'],
            payload=status_data
        )


class CommandResource(resource.Resource):
    def __init__(self, gateway: 'ProtocolGateway'):
        super().__init__()
        self.gateway = gateway

    async def render_put(self, request):
        try:
            payload = request.payload.decode('utf-8')
            command = json.loads(payload)

            self.gateway.status.commands_received += 1
            self.gateway.status.last_command_time = datetime.now().isoformat()
            self.gateway.status.last_command_content = command

            logger.info(f"Received command via CoAP: {command}")

            success = await self.gateway.publish_command(command)

            if success:
                response = json.dumps({
                    "status": "success",
                    "message": "Command published to MQTT"
                }).encode('utf-8')
                return aiocoap.Message(
                    code=aiocoap.CHANGED,
                    content_format=aiocoap.numbers.media_types_rev['application/json'],
                    payload=response
                )
            else:
                response = json.dumps({
                    "status": "error",
                    "message": "Failed to publish command to MQTT"
                }).encode('utf-8')
                return aiocoap.Message(
                    code=aiocoap.INTERNAL_SERVER_ERROR,
                    content_format=aiocoap.numbers.media_types_rev['application/json'],
                    payload=response
                )

        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in command: {e}")
            self.gateway.status.commands_failed += 1
            return aiocoap.Message(
                code=aiocoap.BAD_REQUEST,
                payload=b"Invalid JSON format"
            )
        except Exception as e:
            logger.error(f"Error processing command: {e}")
            self.gateway.status.commands_failed += 1
            return aiocoap.Message(
                code=aiocoap.INTERNAL_SERVER_ERROR,
                payload=b"Internal server error"
            )


class ProtocolGateway:
    def __init__(
        self,
        mqtt_broker: str = "localhost",
        mqtt_port: int = 1883,
        mqtt_topic: str = "sensors/data",
        mqtt_command_topic: str = "devices/command",
        coap_server: str = "coap://localhost:5683/sensors/data",
        coap_bind_host: str = "localhost",
        coap_bind_port: int = 5684,
        max_queue_size: int = 1000,
        worker_count: int = 3,
        max_retries: int = 3,
        request_timeout: int = 10,
        rate_limit_per_worker: float = 2.0
    ):
        self.mqtt_broker = mqtt_broker
        self.mqtt_port = mqtt_port
        self.mqtt_topic = mqtt_topic
        self.mqtt_command_topic = mqtt_command_topic
        self.coap_server = coap_server
        self.coap_bind_host = coap_bind_host
        self.coap_bind_port = coap_bind_port
        self.max_queue_size = max_queue_size
        self.worker_count = worker_count
        self.max_retries = max_retries
        self.request_timeout = request_timeout
        self.rate_limit_per_worker = rate_limit_per_worker

        self.status = GatewayStatus(max_queue_size)
        self.mqtt_client = mqtt.Client()
        self.coap_context = None
        self.loop = None
        self.message_queue: asyncio.Queue[QueuedMessage] = None
        self.semaphore: asyncio.Semaphore = None
        self.workers = []
        self.shutdown_event = asyncio.Event()

    def on_mqtt_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("Connected to MQTT broker successfully")
            self.status.mqtt_connected = True
            client.subscribe(self.mqtt_topic)
            logger.info(f"Subscribed to MQTT topic: {self.mqtt_topic}")
        else:
            logger.error(f"MQTT connection failed with code {rc}")
            self.status.mqtt_connected = False

    def on_mqtt_disconnect(self, client, userdata, rc):
        logger.warning("Disconnected from MQTT broker")
        self.status.mqtt_connected = False

    def on_mqtt_message(self, client, userdata, msg):
        try:
            payload = msg.payload.decode('utf-8')

            self.status.messages_received += 1
            self.status.last_message_time = datetime.now().isoformat()

            data = json.loads(payload)
            self.status.last_message_content = data

            if self.message_queue.qsize() >= self.max_queue_size:
                logger.warning(
                    f"Queue full ({self.max_queue_size}), dropping message. "
                    f"Consider increasing queue size or workers."
                )
                self.status.messages_dropped += 1
                return

            queued_msg = QueuedMessage(
                data=data,
                first_queued_at=time.time()
            )
            self.message_queue.put_nowait(queued_msg)
            self.status.queue_size = self.message_queue.qsize()

            logger.debug(
                f"Queued MQTT message. Queue size: {self.status.queue_size}/{self.max_queue_size}"
            )

        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in MQTT message: {e}")
            self.status.messages_failed += 1
        except asyncio.QueueFull:
            logger.warning("Queue is full, message dropped")
            self.status.messages_dropped += 1
        except Exception as e:
            logger.error(f"Error processing MQTT message: {e}")
            self.status.messages_failed += 1

    async def send_coap_request(self, data: Dict[str, Any]) -> bool:
        try:
            payload = json.dumps(data).encode('utf-8')
            request = aiocoap.Message(
                uri=self.coap_server,
                code=aiocoap.POST,
                payload=payload
            )

            response = await asyncio.wait_for(
                self.coap_context.request(request).response,
                timeout=self.request_timeout
            )

            logger.debug(f"CoAP response: {response.code}")
            return True

        except asyncio.TimeoutError:
            logger.warning(f"CoAP request timed out after {self.request_timeout}s")
            return False
        except Exception as e:
            logger.warning(f"CoAP request failed: {e}")
            return False

    async def worker(self, worker_id: int):
        logger.info(f"Worker {worker_id} started")
        min_interval = 1.0 / self.rate_limit_per_worker

        while not self.shutdown_event.is_set():
            try:
                self.status.active_workers += 1

                try:
                    queued_msg = await asyncio.wait_for(
                        self.message_queue.get(),
                        timeout=1.0
                    )
                except asyncio.TimeoutError:
                    continue

                self.status.queue_size = self.message_queue.qsize()
                queued_msg.last_attempt_at = time.time()

                success = await self.send_coap_request(queued_msg.data)

                if success:
                    self.status.messages_forwarded += 1
                    self.message_queue.task_done()
                    queue_time = time.time() - queued_msg.first_queued_at
                    logger.debug(
                        f"Worker {worker_id}: Message forwarded successfully. "
                        f"Queue time: {queue_time:.2f}s"
                    )
                else:
                    if queued_msg.retry_count < self.max_retries:
                        queued_msg.retry_count += 1
                        self.status.messages_retried += 1
                        retry_delay = min(2 ** queued_msg.retry_count, 30)

                        logger.info(
                            f"Worker {worker_id}: Retrying message "
                            f"(attempt {queued_msg.retry_count}/{self.max_retries}) "
                            f"after {retry_delay}s delay"
                        )

                        await asyncio.sleep(retry_delay)
                        await self.message_queue.put(queued_msg)
                        self.message_queue.task_done()
                        self.status.queue_size = self.message_queue.qsize()
                    else:
                        logger.error(
                            f"Worker {worker_id}: Message failed after "
                            f"{self.max_retries} retries, dropping"
                        )
                        self.status.messages_failed += 1
                        self.message_queue.task_done()

                await asyncio.sleep(min_interval)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Worker {worker_id} error: {e}")
            finally:
                self.status.active_workers -= 1

        logger.info(f"Worker {worker_id} stopped")

    async def publish_command(self, command: Dict[str, Any]) -> bool:
        try:
            def _publish():
                payload = json.dumps(command)
                result = self.mqtt_client.publish(
                    self.mqtt_command_topic,
                    payload,
                    qos=1
                )
                result.wait_for_publish(timeout=5)
                return result.is_published()

            success = await asyncio.to_thread(_publish)

            if success:
                logger.info(f"Command published to MQTT topic {self.mqtt_command_topic}")
                self.status.commands_published += 1
                return True
            else:
                logger.error("Failed to publish command to MQTT")
                self.status.commands_failed += 1
                return False

        except Exception as e:
            logger.error(f"Error publishing command to MQTT: {e}")
            self.status.commands_failed += 1
            return False

    async def start_coap_server(self):
        root = resource.Site()
        root.add_resource(['status'], StatusResource(self.status))
        root.add_resource(['command'], CommandResource(self))
        root.add_resource(['.well-known', 'core'], resource.WKCResource(root.get_resources_as_linkheader))

        self.coap_context = await aiocoap.Context.create_server_context(
            root,
            bind=(self.coap_bind_host, self.coap_bind_port)
        )
        logger.info(f"Gateway CoAP server started on coap://{self.coap_bind_host}:{self.coap_bind_port}")
        logger.info(f"  GET  /status - Get gateway status")
        logger.info(f"  PUT  /command - Send command to devices via MQTT")

    async def start_mqtt_client(self):
        self.mqtt_client.on_connect = self.on_mqtt_connect
        self.mqtt_client.on_disconnect = self.on_mqtt_disconnect
        self.mqtt_client.on_message = self.on_mqtt_message

        try:
            self.mqtt_client.connect(self.mqtt_broker, self.mqtt_port, 60)
            self.mqtt_client.loop_start()
            logger.info(f"MQTT client connecting to {self.mqtt_broker}:{self.mqtt_port}")
        except Exception as e:
            logger.error(f"Failed to connect to MQTT broker: {e}")

    async def queue_monitor(self):
        while not self.shutdown_event.is_set():
            queue_size = self.message_queue.qsize()
            utilization = queue_size / self.max_queue_size

            if utilization > 0.8:
                logger.warning(
                    f"Queue utilization high: {utilization*100:.1f}% "
                    f"({queue_size}/{self.max_queue_size})"
                )

            if queue_size > 0 and queue_size % 100 == 0:
                logger.info(
                    f"Queue status: {queue_size}/{self.max_queue_size} messages, "
                    f"{self.status.active_workers} active workers"
                )

            await asyncio.sleep(5)

    async def run(self):
        self.loop = asyncio.get_running_loop()
        self.message_queue = asyncio.Queue(maxsize=self.max_queue_size)
        self.semaphore = asyncio.Semaphore(self.worker_count)

        await self.start_coap_server()
        await self.start_mqtt_client()

        logger.info(f"Starting {self.worker_count} worker threads")
        for i in range(self.worker_count):
            worker_task = asyncio.create_task(self.worker(i))
            self.workers.append(worker_task)

        monitor_task = asyncio.create_task(self.queue_monitor())

        logger.info("Protocol gateway started successfully")
        logger.info("Gateway configuration:")
        logger.info(f"  MQTT Broker: {self.mqtt_broker}:{self.mqtt_port}")
        logger.info(f"  MQTT Sensor Topic: {self.mqtt_topic}")
        logger.info(f"  MQTT Command Topic: {self.mqtt_command_topic}")
        logger.info(f"  CoAP Server: {self.coap_server}")
        logger.info(f"  Gateway Status: coap://{self.coap_bind_host}:{self.coap_bind_port}/status")
        logger.info(f"  Gateway Command: coap://{self.coap_bind_host}:{self.coap_bind_port}/command")
        logger.info("Queue & Rate Limiting:")
        logger.info(f"  Max queue size: {self.max_queue_size}")
        logger.info(f"  Worker count: {self.worker_count}")
        logger.info(f"  Max retries: {self.max_retries}")
        logger.info(f"  Request timeout: {self.request_timeout}s")
        logger.info(f"  Rate limit per worker: {self.rate_limit_per_worker}/s")

        try:
            await self.shutdown_event.wait()
        except asyncio.CancelledError:
            logger.info("Gateway shutdown requested")
        finally:
            self.shutdown_event.set()
            monitor_task.cancel()

            logger.info("Stopping workers...")
            for worker_task in self.workers:
                worker_task.cancel()
            await asyncio.gather(*self.workers, return_exceptions=True)

            logger.info("Gateway stopped")


def main():
    import argparse

    parser = argparse.ArgumentParser(description="MQTT-CoAP Protocol Gateway")
    parser.add_argument("--mqtt-broker", default="localhost", help="MQTT broker host")
    parser.add_argument("--mqtt-port", type=int, default=1883, help="MQTT broker port")
    parser.add_argument("--mqtt-topic", default="sensors/data", help="MQTT topic to subscribe for sensor data")
    parser.add_argument("--mqtt-command-topic", default="devices/command", help="MQTT topic for device commands")
    parser.add_argument("--coap-server", default="coap://localhost:5683/sensors/data", help="Target CoAP server URI")
    parser.add_argument("--coap-host", default="localhost", help="Gateway CoAP bind host")
    parser.add_argument("--coap-port", type=int, default=5684, help="Gateway CoAP bind port")
    parser.add_argument("--max-queue-size", type=int, default=1000, help="Maximum queue size")
    parser.add_argument("--worker-count", type=int, default=3, help="Number of worker coroutines")
    parser.add_argument("--max-retries", type=int, default=3, help="Maximum retry attempts")
    parser.add_argument("--request-timeout", type=int, default=10, help="CoAP request timeout in seconds")
    parser.add_argument("--rate-limit", type=float, default=2.0, help="Rate limit per worker (requests/second)")

    args = parser.parse_args()

    gateway = ProtocolGateway(
        mqtt_broker=args.mqtt_broker,
        mqtt_port=args.mqtt_port,
        mqtt_topic=args.mqtt_topic,
        mqtt_command_topic=args.mqtt_command_topic,
        coap_server=args.coap_server,
        coap_bind_host=args.coap_host,
        coap_bind_port=args.coap_port,
        max_queue_size=args.max_queue_size,
        worker_count=args.worker_count,
        max_retries=args.max_retries,
        request_timeout=args.request_timeout,
        rate_limit_per_worker=args.rate_limit
    )

    try:
        asyncio.run(gateway.run())
    except KeyboardInterrupt:
        logger.info("Gateway shutdown requested by user")
    finally:
        gateway.mqtt_client.loop_stop()
        gateway.mqtt_client.disconnect()


if __name__ == "__main__":
    main()
