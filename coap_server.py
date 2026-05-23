import asyncio
import aiocoap
import aiocoap.resource as resource
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("coap_server")


class SensorDataResource(resource.Resource):
    def __init__(self):
        super().__init__()
        self.received_data = []

    async def render_post(self, request):
        try:
            payload = request.payload.decode('utf-8')
            data = json.loads(payload)
            self.received_data.append(data)
            logger.info(f"Received sensor data: {data}")
            return aiocoap.Message(code=aiocoap.CHANGED, payload=b"Data received successfully")
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON: {e}")
            return aiocoap.Message(code=aiocoap.BAD_REQUEST, payload=b"Invalid JSON format")
        except Exception as e:
            logger.error(f"Error processing request: {e}")
            return aiocoap.Message(code=aiocoap.INTERNAL_SERVER_ERROR, payload=b"Internal server error")

    async def render_get(self, request):
        data = json.dumps(self.received_data).encode('utf-8')
        return aiocoap.Message(content_format=aiocoap.numbers.media_types_rev['application/json'], payload=data)


async def main():
    root = resource.Site()
    root.add_resource(['sensors', 'data'], SensorDataResource())
    root.add_resource(['.well-known', 'core'], resource.WKCResource(root.get_resources_as_linkheader))

    await aiocoap.Context.create_server_context(root, bind=('localhost', 5683))
    logger.info("CoAP server started on coap://localhost:5683")
    logger.info("Available resources:")
    logger.info("  POST /sensors/data - Receive sensor data from gateway")
    logger.info("  GET  /sensors/data - Get all received sensor data")

    await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
