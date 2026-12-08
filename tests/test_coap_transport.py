import asyncio
import json
import pytest

import coap_delivery_worker as coap_worker


class FakeCoAPCode:
    def __init__(self, successful=True, code_str="2.04"):
        self._successful = successful
        self._code_str = code_str

    def is_successful(self):
        return self._successful

    def __str__(self):
        return self._code_str


class FakeCoAPResponse:
    def __init__(self, payload_dict, successful=True, code_str="2.04"):
        self.code = FakeCoAPCode(successful, code_str)
        self.payload = json.dumps(payload_dict).encode("utf-8")


class FakeCoAPRequestResponseFuture:
    def __init__(self, response):
        self._response = response

    @property
    async def response(self):
        return self._response


class FakeCoAPContext:
    def __init__(self, response=None, delay=0.0):
        self.response_obj = response
        self.delay = delay

    def request(self, req, **kwargs):
        async def delayed_resp():
            if self.delay > 0:
                await asyncio.sleep(self.delay)
            return self.response_obj

        class FutureWrapper:
            @property
            def response(self_inner):
                return delayed_resp()

        return FutureWrapper()


def test_coap_accepts_valid_application_ack():
    async def _run():
        message_id = "coap-test-valid-001"
        message = {"message_id": message_id}

        ack_payload = {
            "acknowledged": True,
            "message_id": message_id,
            "status": "RECEIVED_AND_STORED",
            "ack_id": "coap-ack-123",
            "acknowledged_at": coap_worker.utc_now()
        }

        fake_context = FakeCoAPContext(FakeCoAPResponse(ack_payload))
        ack, elapsed_ms, ack_ts = await coap_worker.send_coap_request(
            fake_context, "coap://127.0.0.1:15683/deliver", message, timeout_s=1.0
        )

        assert ack["acknowledged"] is True
        assert ack["message_id"] == message_id
        assert ack["ack_id"] == "coap-ack-123"
        assert elapsed_ms >= 0

    asyncio.run(_run())


def test_coap_rejects_wrong_application_ack_id():
    async def _run():
        message_id = "coap-test-mismatch-002"
        message = {"message_id": message_id}

        ack_payload = {
            "acknowledged": True,
            "message_id": "different-message-id",
            "status": "RECEIVED_AND_STORED",
            "ack_id": "coap-ack-456",
        }

        fake_context = FakeCoAPContext(FakeCoAPResponse(ack_payload))

        with pytest.raises(RuntimeError, match="ACK message_id mismatch"):
            await coap_worker.send_coap_request(
                fake_context, "coap://127.0.0.1:15683/deliver", message, timeout_s=1.0
            )

    asyncio.run(_run())


def test_coap_rejects_unsuccessful_status_code():
    async def _run():
        message_id = "coap-test-err-003"
        message = {"message_id": message_id}

        ack_payload = {"error": "Internal Error"}
        fake_context = FakeCoAPContext(FakeCoAPResponse(ack_payload, successful=False, code_str="5.00"))

        with pytest.raises(RuntimeError, match="CoAP error code: 5.00"):
            await coap_worker.send_coap_request(
                fake_context, "coap://127.0.0.1:15683/deliver", message, timeout_s=1.0
            )

    asyncio.run(_run())


def test_coap_timeout():
    async def _run():
        message_id = "coap-test-timeout-004"
        message = {"message_id": message_id}

        fake_context = FakeCoAPContext(FakeCoAPResponse({"ok": True}), delay=0.5)

        with pytest.raises(asyncio.TimeoutError):
            await coap_worker.send_coap_request(
                fake_context, "coap://127.0.0.1:15683/deliver", message, timeout_s=0.1
            )

    asyncio.run(_run())
