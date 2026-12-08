"""Adapt existing Objective 1 Kafka records to the Objective 2 QoS schema."""

import copy
import hashlib
import json

from qos_module import QoSError, enrich_message


def adapt_kafka_message(raw_message, record_id=None):
    """Return a QoS-compatible message and preserve the original record."""

    if not isinstance(raw_message, dict):
        raise QoSError("Kafka payload must decode to a JSON object.")

    adapted = copy.deepcopy(raw_message)

    # Map fields emitted by the current Objective 1 Kafka topic.
    if "station_id" not in adapted and isinstance(adapted.get("source_id"), str):
        adapted["station_id"] = adapted["source_id"]

    if "raw_field_name" not in adapted:
        field_name = adapted.get("field_name", adapted.get("field"))
        if isinstance(field_name, str):
            adapted["raw_field_name"] = field_name

    if "canonical_property_uri" not in adapted:
        uri = adapted.get("canonical_uri") or adapted.get("concept_uri")
        if isinstance(uri, str):
            adapted["canonical_property_uri"] = uri

    if "unit_label" not in adapted and isinstance(adapted.get("unit"), str):
        adapted["unit_label"] = adapted["unit"]

    # Use existing observation_id from Objective 1 if present; otherwise use Kafka offset
    if not adapted.get("observation_id"):
        if record_id is not None:
            adapted["observation_id"] = record_id
        else:
            # Deterministic fallback for offline tests; not a unique Kafka offset.
            encoded = json.dumps(
                raw_message, sort_keys=True, separators=(",", ":"),
                ensure_ascii=False, allow_nan=False, default=str
            ).encode("utf-8")
            digest = hashlib.sha256(encoded).hexdigest()
            adapted["observation_id"] = f"urn:enviromap:obs:sha256:{digest}"

    return adapted


def process_kafka_record(raw_message, policies, record_id=None,
                         application_metadata=None):
    """Adapt and enrich a record; retain the unmodified source payload."""
    adapted = adapt_kafka_message(raw_message, record_id=record_id)
    enriched = enrich_message(
        adapted, policies, application_metadata=application_metadata
    )
    return {
        "source_record": copy.deepcopy(raw_message),
        "adapted_message": adapted,
        "enriched_message": enriched,
    }
