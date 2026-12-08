import asyncio
import json
import uuid
from asyncua import Client
import pytest


def test_opcua_live_deliver_roundtrip():
    async def _test():
        url = "opc.tcp://127.0.0.1:14840/freeopcua/server/"
        ns = "http://objective2.telemetry.org"

        msg_id = f"test-opcua-live-{uuid.uuid4().hex[:8]}"
        test_payload = {
            "message_id": msg_id,
            "canonical_message": {
                "source_protocol": "KAFKA",
                "device_id": "device_opcua_test_01",
                "domain": "wf_test1",
                "sensor_type": "water_flow",
                "field_name": "valve_1",
                "value": 99.5,
                "unit": "L/min",
                "timestamp": "2026-11-02T15:40:00Z"
            },
            "qos": {
                "priority": 1,
                "deadline_ms": 2000,
                "reliability": 0.99
            }
        }

        async with Client(url=url) as client:
            idx = await client.get_namespace_index(ns)
            target_obj = await client.nodes.root.get_child(["0:Objects", f"{idx}:TargetReceiver"])
            res_str = await target_obj.call_method(f"{idx}:Deliver", json.dumps(test_payload))
            ack = json.loads(res_str)

            assert ack.get("acknowledged") is True
            assert ack.get("message_id") == msg_id
            assert ack.get("status") in ("RECEIVED_AND_STORED", "ALREADY_RECEIVED")
            assert "ack_id" in ack
            print(f"OPC UA Live Roundtrip Succeeded: {ack}")

    asyncio.run(_test())
