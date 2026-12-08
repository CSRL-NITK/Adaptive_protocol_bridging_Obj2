import asyncio
import json
import uuid
import aiocoap
import pytest


def test_coap_live_deliver_roundtrip():
    async def _test():
        client_context = await aiocoap.Context.create_client_context()
        try:
            msg_id = f"test-coap-live-{uuid.uuid4().hex[:8]}"
            test_payload = {
                "message_id": msg_id,
                "canonical_message": {
                    "source_protocol": "KAFKA",
                    "device_id": "device_coap_test_01",
                    "domain": "wf_test1",
                    "sensor_type": "water_flow",
                    "field_name": "valve_1",
                    "value": 42.0,
                    "unit": "L/min",
                    "timestamp": "2026-11-02T15:30:00Z"
                },
                "qos": {
                    "priority": 1,
                    "deadline_ms": 1000,
                    "reliability": 0.99
                }
            }

            request = aiocoap.Message(
                code=aiocoap.POST,
                uri="coap://127.0.0.1:15683/deliver",
                payload=json.dumps(test_payload).encode("utf-8")
            )

            response = await asyncio.wait_for(client_context.request(request).response, timeout=5.0)
            assert response.code.is_successful(), f"CoAP returned error code {response.code}"

            ack = json.loads(response.payload.decode("utf-8"))
            assert ack.get("acknowledged") is True
            assert ack.get("message_id") == msg_id
            assert ack.get("status") in ("RECEIVED_AND_STORED", "ALREADY_RECEIVED")
            assert "ack_id" in ack
            print(f"CoAP Live Roundtrip Succeeded: {ack}")
        finally:
            await client_context.shutdown()

    asyncio.run(_test())
