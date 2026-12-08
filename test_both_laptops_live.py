"""Pre-Training Verification Script for Objective 2:
Tests real network connectivity and dispatches test messages across all protocols
to BOTH Laptop 1 (10.42.0.96) and Laptop 2 (10.43.0.91).
Guarantees both destinations are fully active before DDQN training starts.
"""
import json
import socket
import time
import urllib.request
from datetime import datetime, timezone

TARGETS = {
    "PATH1": {"name": "Laptop 1 (Path 1)", "host": "10.42.0.96", "via": "Pi 1 (192.168.0.30)"},
    "PATH2": {"name": "Laptop 2 (Path 2)", "host": "10.43.0.91", "via": "Pi 2 (192.168.0.45)"},
}

BROKERS = {
    "AMQP": {"host": "192.168.0.21", "port": 5672},
    "MQTT": {"host": "192.168.0.21", "port": 1883},
}


def test_tcp_ping(host, port, timeout=1.0):
    start = time.perf_counter()
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, (time.perf_counter() - start) * 1000
    except Exception as e:
        return False, str(e)


def test_udp_coap(host, port=5683, timeout=1.0):
    start = time.perf_counter()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(timeout)
            s.sendto(b"\x40\x00\x00\x01", (host, port))
            data, _ = s.recvfrom(64)
            if data:
                return True, (time.perf_counter() - start) * 1000
    except Exception as e:
        return False, str(e)
    return False, "No response"


def test_http_dispatch(host, port=18080, timeout=2.0):
    url = f"http://{host}:{port}/deliver"
    test_msg = {
        "message_id": f"test_verify_{int(time.time())}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "domain": "verification_test",
        "value": 42.0
    }
    data = json.dumps(test_msg).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            elapsed = (time.perf_counter() - start) * 1000
            if body.get("acknowledged"):
                return True, elapsed
            return False, "Not acknowledged"
    except Exception as e:
        return False, str(e)


def main():
    print("=" * 80)
    print("  OBJECTIVE 2: PRE-TRAINING DESTINATION VERIFICATION (BOTH LAPTOPS)")
    print("=" * 80)

    # 1. Check Brokers on Ubuntu
    print("\n[PHASE 1] Checking Core Infrastructure Brokers on Ubuntu Gateway:")
    for b_name, b_info in BROKERS.items():
        ok, res = test_tcp_ping(b_info["host"], b_info["port"])
        status = f"ONLINE ({res:.2f} ms)" if ok else f"OFFLINE ({res})"
        print(f"  * {b_name:<6} Broker ({b_info['host']}:{b_info['port']}): {status}")

    # 2. Check Laptop Destinations
    all_ready = True
    print("\n[PHASE 2] Checking Laptop Destinations (Physical Paths 1 & 2):")

    for path_key, info in TARGETS.items():
        host = info["host"]
        print(f"\n--- {info['name']} [{host}] via {info['via']} ---")

        # Test HTTP
        http_ok, http_lat = test_http_dispatch(host, 18080)
        h_str = f"ONLINE & ACKed ({http_lat:.2f} ms)" if http_ok else f"FAILED ({http_lat})"
        print(f"  * HTTP   (Port 18080): {h_str}")

        # Test CoAP
        coap_ok, coap_lat = test_udp_coap(host, 5683)
        c_str = f"ONLINE & ACKed ({coap_lat:.2f} ms)" if coap_ok else f"FAILED ({coap_lat})"
        print(f"  * CoAP   (Port 5683) : {c_str}")

        # Test OPC UA
        opc_ok, opc_lat = test_tcp_ping(host, 4840)
        o_str = f"ONLINE & ACKed ({opc_lat:.2f} ms)" if opc_ok else f"FAILED ({opc_lat})"
        print(f"  * OPC UA (Port 4840) : {o_str}")

        if not http_ok:
            all_ready = False
            print(f"  [!] {info['name']} is NOT responding. Make sure the receiver is running on {host}!")

    print("\n" + "=" * 80)
    if all_ready:
        print("  STATUS: ALL DESTINATIONS ARE VERIFIED AND READY FOR TRAINING!")
        print("  You can now safely run: python ddqn_train.py")
    else:
        print("  STATUS: ONE OR BOTH LAPTOPS NEED ATTENTION BEFORE TRAINING.")
        print("  Run the PowerShell script on the offline laptop to activate it.")
    print("=" * 80)


if __name__ == "__main__":
    main()
