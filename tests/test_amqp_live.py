import json
import threading
import time
from pathlib import Path
import pika
import pytest

import amqp_delivery_worker as worker
from target_application import amqp_receiver

def run_receiver_thread():
    credentials = pika.PlainCredentials(amqp_receiver.HOST, "guest")
    credentials = pika.PlainCredentials("guest", "guest")
    parameters = pika.ConnectionParameters(
        host=amqp_receiver.HOST,
        port=amqp_receiver.PORT,
        virtual_host="/",
        credentials=credentials,
        heartbeat=60
    )
    conn = pika.BlockingConnection(parameters)
    ch = conn.channel()
    ch.queue_declare(queue=amqp_receiver.DELIVERY_QUEUE, durable=False)
    ch.queue_declare(queue=amqp_receiver.ACK_QUEUE, durable=False)
    ch.basic_consume(
        queue=amqp_receiver.DELIVERY_QUEUE,
        on_message_callback=amqp_receiver.on_message,
        auto_ack=False
    )
    try:
        ch.start_consuming()
    except Exception:
        pass
    finally:
        try:
            conn.close()
        except Exception:
            pass

def test_amqp_live_roundtrip():
    # Start receiver in background daemon thread
    t = threading.Thread(target=run_receiver_thread, daemon=True)
    t.start()
    time.sleep(0.5)

    # Establish publisher connection
    credentials = pika.PlainCredentials("guest", "guest")
    parameters = pika.ConnectionParameters(
        host=worker.AMQP_HOST,
        port=worker.AMQP_PORT,
        virtual_host="/",
        credentials=credentials,
        heartbeat=60
    )
    conn = pika.BlockingConnection(parameters)
    pub_ch = conn.channel()
    pub_ch.queue_declare(queue=worker.DELIVERY_QUEUE, durable=False)
    pub_ch.queue_declare(queue=worker.ACK_QUEUE, durable=False)
    pub_ch.confirm_delivery()

    # Setup ACK listener in background
    ack_conn = pika.BlockingConnection(parameters)
    ack_ch = ack_conn.channel()
    ack_ch.queue_declare(queue=worker.ACK_QUEUE, durable=False)
    ack_ch.basic_consume(queue=worker.ACK_QUEUE, on_message_callback=worker.on_ack_received, auto_ack=False)
    ack_t = threading.Thread(target=ack_ch.start_consuming, daemon=True)
    ack_t.start()

    test_msg_id = f"amqp_live_{int(time.time()*1000)}"
    message = {
        "message_id": test_msg_id,
        "canonical_message": {"domain": "air_quality", "field": "ch4", "value": 15.96},
        "qos": {"priority": 1, "deadline_ms": 250, "reliability": 0.999}
    }

    try:
        ack, elapsed_ms, ack_ts = worker.send_amqp(pub_ch, message, timeout_seconds=5)
        print(f"Live AMQP Roundtrip Success: {ack['message_id']} acknowledged in {elapsed_ms:.2f}ms")
        assert ack["acknowledged"] is True
        assert ack["message_id"] == test_msg_id
        assert ack["status"] == "RECEIVED_AND_STORED"
        assert elapsed_ms < 500.0
    finally:
        try:
            ack_ch.stop_consuming()
            ack_conn.close()
            conn.close()
        except Exception:
            pass
