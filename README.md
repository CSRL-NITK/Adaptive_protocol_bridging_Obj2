# Objective 2 QoS Module — Phase 1

Standalone Python starter; standard library only.

## Run
```bash
python3 qos_module.py
python3 -m unittest -v
```

## Components
- `qos_policies.json`: developer-defined example policies.
- `qos_module.py`: validation, classification, policy validation/lookup, payload measurement and enrichment.
- `test_qos_module.py`: unit tests.

## Important
All numeric policy values are illustrative and must be reviewed for your application before live use. Allowed protocols are candidates, not proof that endpoints are reachable. Reliability is a target, not a guarantee. Payload size measures compact UTF-8 JSON bytes, not transport wire size.

Classification precedence: explicit application metadata category; explicit message category; explicit alarm event type; otherwise routine-observation default. Change this default to quarantine if your application cannot safely treat unlabelled observations as routine. The module does not infer an alarm from the sensor value. Unknown categories without policies are rejected.

This starter does not connect to Kafka, send telemetry, control actuators, monitor networks, train DDQN or control SDN.
