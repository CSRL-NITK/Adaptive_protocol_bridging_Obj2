
import argparse
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from kafka_adapter import process_kafka_record
from qos_module import QoSError, load_policies
from state_observer import observe_state


BOOTSTRAP_SERVERS = ["192.168.0.21:9092"]
TOPIC = "city.telemetry.semantic"
MAX_MESSAGES = 15
POLL_TIMEOUT_MS = 2000

BASE_DIR = Path(__file__).resolve().parent
LOG_DIR = BASE_DIR / "logs"
POLICY_FILE = BASE_DIR / "qos_policies.json"
DEFAULT_OFFLINE_INPUT = LOG_DIR / "qos_processed.jsonl"

LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)


def write_jsonl(path, record):
    """Append a JSON-serializable record to a JSON Lines file."""
    with path.open("a", encoding="utf-8") as file:
        file.write(
            json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n"
        )


def process_one(raw, policies, record_id):
    """Run one record through the existing Objective 2 pipeline."""
    result = process_kafka_record(
        raw_message=raw,
        policies=policies,
        record_id=record_id,
    )
    enriched = result["enriched_message"]
    qos = enriched["qos"]

    return {
        "record_id": record_id,
        "source_record": raw,
        "qos_enriched_message": enriched,
    }, qos


def run_offline(input_path, max_messages):
    """Replay captured source records without connecting to Kafka."""
    policies = load_policies(str(POLICY_FILE))
    input_path = input_path.resolve()

    if not input_path.is_file():
        raise FileNotFoundError(f"Offline input not found: {input_path}")

    if input_path in {
        (LOG_DIR / "offline_processed.jsonl").resolve(),
        (LOG_DIR / "offline_rejected.jsonl").resolve(),
    }:
        raise ValueError("Offline input must not be an output file.")

    processed_path = LOG_DIR / "offline_processed.jsonl"
    rejected_path = LOG_DIR / "offline_rejected.jsonl"
    processed = 0
    rejected = 0
    seen = 0

    with input_path.open(encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue

            if seen >= max_messages:
                break
            seen += 1

            record_id = f"offline:{input_path.name}:{line_number}"

            try:
                saved = json.loads(line)

                if not isinstance(saved, dict):
                    raise QoSError("Input line must contain a JSON object.")

                # Previous Objective 2 logs wrap the source in original_record.
                raw = saved.get("original_record", saved)

                if not isinstance(raw, dict):
                    raise QoSError("Source observation must be a JSON object.")

                output, qos = process_one(raw, policies, record_id)
                write_jsonl(processed_path, output)
                processed += 1

                logging.info(
                    "OFFLINE_PROCESSED id=%s domain=%s field=%s "
                    "category=%s priority=%s deadline_ms=%s",
                    record_id,
                    raw.get("domain"),
                    raw.get("field_name", raw.get("field")),
                    qos.get("message_category"),
                    qos.get("priority"),
                    qos.get("deadline_ms"),
                )

            except (
                UnicodeDecodeError,
                json.JSONDecodeError,
                QoSError,
                KeyError,
                TypeError,
                ValueError,
            ) as exc:
                write_jsonl(
                    rejected_path,
                    {
                        "record_id": record_id,
                        "line_number": line_number,
                        "error": str(exc),
                    },
                )
                rejected += 1
                logging.warning(
                    "OFFLINE_REJECTED line=%d reason=%s",
                    line_number,
                    exc,
                )

    logging.info(
        "Offline replay finished: processed=%d rejected=%d",
        processed,
        rejected,
    )
    logging.info("Processed output: %s", processed_path)
    logging.info("Rejected output: %s", rejected_path)


def run_kafka(max_messages):
    """Consume from Kafka only when explicitly requested."""
    policies = load_policies(str(POLICY_FILE))

    consumer = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="objective2-qos-consumer-test",
        enable_auto_commit=False,
        auto_offset_reset="latest",
        consumer_timeout_ms=0,
        value_deserializer=None,
        request_timeout_ms=10000,
    )

    processed_path = LOG_DIR / "kafka_processed.jsonl"
    rejected_path = LOG_DIR / "kafka_rejected.jsonl"
    processed = 0
    rejected = 0

    try:
        topics = consumer.topics()
        if TOPIC not in topics:
            raise RuntimeError(
                f"Required topic {TOPIC!r} is unavailable. "
                f"Available topics: {sorted(topics)}. "
                "No records consumed."
            )

        consumer.subscribe([TOPIC])
        logging.info("Subscribed to %s", TOPIC)

        while processed + rejected < max_messages:
            batches = consumer.poll(
                timeout_ms=POLL_TIMEOUT_MS,
                max_records=10,
            )

            for partition, messages in batches.items():
                for message in messages:
                    received_at = datetime.now(timezone.utc)
                    processing_started = time.perf_counter()
                    record_id = (
                        f"{message.topic}:{message.partition}:{message.offset}"
                    )

                    try:
                        raw = json.loads(message.value.decode("utf-8"))
                        source_timestamp = (
                            (raw.get("canonical_message") or {}).get("timestamp")
                            if isinstance(raw.get("canonical_message"), dict)
                            else raw.get("timestamp")
                        )
                        output, qos = process_one(raw, policies, record_id)
                        qos_enrichment_finished = time.perf_counter()
                        write_jsonl(processed_path, output)

                        # Observe the QoS-enriched message and the local gateway host.
                        # No delivery acknowledgement is supplied because this consumer
                        # has not yet sent the message through a delivery adapter.
                        state_observer_started = time.perf_counter()
                        enriched = output["qos_enriched_message"]
                        state = observe_state(
                            message=enriched,
                            delivery_history=None,
                            gateway_host_ip="192.168.0.21",
                            enable_icmp_probe=False,
                        )
                        state_observer_finished = time.perf_counter()
                        state_path = LOG_DIR / "state_observations.jsonl"
                        write_jsonl(state_path, {
                            "record_id": record_id,
                            "state": state,
                        })

                        processing_finished = time.perf_counter()
                        timing_path = LOG_DIR / "kafka_timing.jsonl"
                        write_jsonl(timing_path, {
                            "record_id": record_id,
                            "topic": message.topic,
                            "partition": message.partition,
                            "offset": message.offset,
                            "kafka_record_timestamp_ms": message.timestamp,
                            "consumer_received_at_utc": received_at.isoformat(),
                            "source_timestamp": source_timestamp,
                            "processing_duration_ms": round(
                                (processing_finished - processing_started) * 1000, 3
                            ),
                            "qos_enrichment_duration_ms": round(
                                (qos_enrichment_finished - processing_started) * 1000, 3
                            ),
                            "state_observer_duration_ms": round(
                                (state_observer_finished - state_observer_started) * 1000, 3
                            ),
                            "delivery_measurement_status": state["delivery_state"]["status"],
                        })

                        processed += 1

                        logging.info(
                            "STATE_OBSERVED id=%s message=%s host=%s network=%s delivery=%s",
                            record_id,
                            state["message_state"].get("status"),
                            state["gateway_state"].get("status"),
                            state["network_state"].get("status"),
                            state["delivery_state"].get("status"),
                        )

                        logging.info(
                            "KAFKA_PROCESSED id=%s category=%s priority=%s",
                            record_id,
                            qos.get("message_category"),
                            qos.get("priority"),
                        )

                    except (
                        UnicodeDecodeError,
                        json.JSONDecodeError,
                        QoSError,
                        KeyError,
                        TypeError,
                        ValueError,
                    ) as exc:
                        write_jsonl(
                            rejected_path,
                            {"record_id": record_id, "error": str(exc)},
                        )
                        rejected += 1
                        logging.warning(
                            "KAFKA_REJECTED id=%s reason=%s",
                            record_id,
                            exc,
                        )

                    if processed + rejected >= max_messages:
                        break
                if processed + rejected >= max_messages:
                    break

        logging.info(
            "Kafka run finished: processed=%d rejected=%d",
            processed,
            rejected,
        )

    except KafkaError:
        logging.exception("Kafka consumer error")
        raise
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(
        description="Objective 2 QoS consumer"
    )
    parser.add_argument(
        "--mode",
        choices=("offline", "kafka"),
        default="offline",
        help="offline replay is the default; Kafka requires explicit selection",
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_OFFLINE_INPUT,
        help="JSONL input used in offline mode",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=MAX_MESSAGES,
        help="Maximum records to process",
    )
    args = parser.parse_args()

    if args.max_messages < 1:
        parser.error("--max-messages must be at least 1")

    if args.mode == "offline":
        run_offline(args.input, args.max_messages)
    else:
        run_kafka(args.max_messages)


if __name__ == "__main__":
    main()
