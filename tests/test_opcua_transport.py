import asyncio
import json
import pytest

import opcua_delivery_worker as opcua_worker


class FakeNode:
    def __init__(self, response_dict=None, delay=0.0):
        self.response_dict = response_dict
        self.delay = delay

    async def get_child(self, path):
        return self

    async def call_method(self, method_name, body_str):
        if self.delay > 0:
            await asyncio.sleep(self.delay)
        return json.dumps(self.response_dict)


class FakeClient:
    def __init__(self, response_dict=None, delay=0.0):
        self.nodes = type("Nodes", (), {"root": FakeNode(response_dict, delay)})()


def test_opcua_accepts_valid_application_ack():
    async def _run():
        message_id = "opcua-test-valid-001"
        message = {"message_id": message_id}

        ack_payload = {
            "acknowledged": True,
            "message_id": message_id,
            "status": "RECEIVED_AND_STORED",
            "ack_id": "opcua-ack-123",
            "acknowledged_at": opcua_worker.utc_now()
        }

        fake_client = FakeClient(ack_payload)
        ack, elapsed_ms, ack_ts = await opcua_worker.send_opcua_request(
            fake_client, 2, message, timeout_s=1.0
        )

        assert ack["acknowledged"] is True
        assert ack["message_id"] == message_id
        assert ack["ack_id"] == "opcua-ack-123"
        assert elapsed_ms >= 0

    asyncio.run(_run())


def test_opcua_rejects_wrong_application_ack_id():
    async def _run():
        message_id = "opcua-test-mismatch-002"
        message = {"message_id": message_id}

        ack_payload = {
            "acknowledged": True,
            "message_id": "mismatched-id",
            "status": "RECEIVED_AND_STORED",
            "ack_id": "opcua-ack-456",
        }

        fake_client = FakeClient(ack_payload)

        with pytest.raises(RuntimeError, match="ACK message_id does not match"):
            await opcua_worker.send_opcua_request(
                fake_client, 2, message, timeout_s=1.0
            )

    asyncio.run(_run())


def test_opcua_rejects_negative_ack():
    async def _run():
        message_id = "opcua-test-nack-003"
        message = {"message_id": message_id}

        ack_payload = {
            "acknowledged": False,
            "error": "Database write error"
        }

        fake_client = FakeClient(ack_payload)

        with pytest.raises(RuntimeError, match="Receiver did not acknowledge"):
            await opcua_worker.send_opcua_request(
                fake_client, 2, message, timeout_s=1.0
            )

    asyncio.run(_run())


def test_opcua_timeout():
    async def _run():
        message_id = "opcua-test-timeout-004"
        message = {"message_id": message_id}

        fake_client = FakeClient({"acknowledged": True, "message_id": message_id}, delay=0.5)

        with pytest.raises(asyncio.TimeoutError):
            await opcua_worker.send_opcua_request(
                fake_client, 2, message, timeout_s=0.1
            )

    asyncio.run(_run())
