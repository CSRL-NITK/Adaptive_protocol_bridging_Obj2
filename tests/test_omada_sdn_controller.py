"""
Mocked Unit Tests for TP-Link Omada SDN Controller Client (omada_sdn_controller.py).
Validates config/env loading, OpenAPI v1 OAuth2 + token refresh (-44112), Web API v2
Csrf-Token auth, dynamic device/port/client/policy discovery, staleness bounds, and
apply_and_verify_path read-back verification without any hardcoded latencies or mocks in prod.
"""

import json
import os
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from omada_sdn_controller import OmadaSDNController, load_sdn_config


def _base_config():
    return {
        "sdn": {
            "enabled": True,
            "read_only": False,
            "provider": "omada",
            "controller_url": "https://192.168.0.10:8043",
            "auth_mode": "auto",
            "omadac_id": "",
            "site_name": "Default",
            "client_id": "cid_test",
            "client_secret": "csec_test",
            "username": "",
            "password": "",
            "verify_tls": False,
            "timeout_seconds": 2.0,
            "telemetry_cache_ttl_seconds": 2.0,
            "max_telemetry_age_seconds": 15.0,
            "mutually_exclusive_policies": True,
        },
        "paths": {
            "PATH1": {
                "destination_host": "10.42.0.96",
                "omada_client_ip": "10.42.0.96",
                "omada_policy_routing_id": "rule_p1",
                "omada_policy_routing_name": "Obj2_Path1",
            },
            "PATH2": {
                "destination_host": "10.43.0.91",
                "omada_client_ip": "10.43.0.91",
                "omada_policy_routing_id": "rule_p2",
                "omada_policy_routing_name": "Obj2_Path2",
            },
        },
    }


class TestOmadaSDNController(unittest.TestCase):

    def test_1_load_sdn_config_env_overrides(self):
        cfg_file = Path(__file__).resolve().parent / "_tmp_sdn_cfg.json"
        cfg_file.write_text(json.dumps({"sdn": {"controller_url": ""}, "paths": {}}), encoding="utf-8")
        try:
            with patch.dict(
                os.environ,
                {
                    "OMADA_URL": "https://192.168.0.50:8043/",
                    "OMADA_CLIENT_ID": "env_cid",
                    "OMADA_CLIENT_SECRET": "env_csec",
                    "OMADA_SITE": "LabSite",
                    "OMADA_AUTH_MODE": "openapi",
                    "OMADA_VERIFY_TLS": "true",
                },
                clear=False,
            ):
                cfg = load_sdn_config(str(cfg_file))
                self.assertEqual(cfg["sdn"]["controller_url"], "https://192.168.0.50:8043")
                self.assertEqual(cfg["sdn"]["client_id"], "env_cid")
                self.assertEqual(cfg["sdn"]["client_secret"], "env_csec")
                self.assertEqual(cfg["sdn"]["site_name"], "LabSite")
                self.assertEqual(cfg["sdn"]["auth_mode"], "openapi")
                self.assertTrue(cfg["sdn"]["verify_tls"])
        finally:
            if cfg_file.exists():
                cfg_file.unlink()

    def test_2_not_configured_gating_never_fabricates_telemetry(self):
        cfg = _base_config()
        cfg["sdn"]["controller_url"] = ""
        cfg["sdn"]["client_id"] = ""
        cfg["sdn"]["client_secret"] = ""

        ctrl = OmadaSDNController(config=cfg)
        self.assertFalse(ctrl.is_configured)
        self.assertFalse(ctrl.authenticate())
        self.assertFalse(ctrl.can_verify_path_change("PATH1"))

        telemetry = ctrl.refresh_telemetry(force=True)
        self.assertEqual(telemetry["PATH1"].status, "NOT_CONFIGURED")
        self.assertTrue(telemetry["PATH1"].is_stale)
        self.assertFalse(telemetry["PATH1"].verified)

        decision = ctrl.apply_and_verify_path("PATH2")
        self.assertFalse(decision.executed)
        self.assertFalse(decision.verified)
        self.assertEqual(decision.action_taken, "CONTROLLER_UNAVAILABLE")

    def test_3_openapi_discovery_token_refresh_and_policy_switch(self):
        ctrl = OmadaSDNController(config=_base_config())
        rule_state = {
            "rule_p1": True,
            "rule_p2": False,
        }
        calls = []
        expire_once = {"triggered": False}

        def fake_http(method, path_or_url, payload=None, headers=None):
            calls.append((method, path_or_url, headers))
            if path_or_url == "/api/info":
                return {"errorCode": 0, "result": {"omadacId": "omada_01"}}
            if path_or_url.startswith("/openapi/authorize/token"):
                return {
                    "errorCode": 0,
                    "result": {"accessToken": "tok_abc", "refreshToken": "ref_abc", "expiresIn": 7200},
                }
            if "/sites?" in path_or_url:
                return {"errorCode": 0, "result": {"data": [{"siteId": "site_01", "name": "Default"}]}}
            if "/devices" in path_or_url:
                if not expire_once["triggered"]:
                    expire_once["triggered"] = True
                    return {"errorCode": -44112, "msg": "Access token expired"}
                return {
                    "errorCode": 0,
                    "result": {
                        "data": [
                            {"type": "switch", "mac": "AA-BB-CC-00-00-01", "name": "CoreSwitch", "status": 14, "cpuUtil": 22},
                        ]
                    },
                }
            if "/switches/AA-BB-CC-00-00-01/ports" in path_or_url:
                return {
                    "errorCode": 0,
                    "result": [
                        {
                            "port": 1,
                            "portStatus": 1,
                            "linkSpeed": 2,  # 100 Mbps
                            "txRate": 85000, # 85 Mbps -> 85% utilization (>0.70 congestion)
                            "rxRate": 0,
                            "txPkts": 1000,
                            "rxPkts": 1000,
                            "txDrop": 20,    # 1% packet drop rate
                        },
                        {
                            "port": 2,
                            "portStatus": 1,
                            "linkSpeed": 3,  # 1000 Mbps
                            "txRate": 50000, # 50 Mbps -> 5% utilization
                            "rxRate": 0,
                            "txPkts": 1000,
                            "rxPkts": 1000,
                            "txDrop": 0,
                        },
                    ],
                }
            if "/clients" in path_or_url:
                return {
                    "errorCode": 0,
                    "result": {
                        "data": [
                            {"ip": "10.42.0.96", "mac": "11-11-11-11-11-01", "switchMac": "AA-BB-CC-00-00-01", "port": 1, "active": True},
                            {"ip": "10.43.0.91", "mac": "11-11-11-11-11-02", "switchMac": "AA-BB-CC-00-00-01", "port": 2, "active": True},
                        ]
                    },
                }
            if method == "GET" and "policy-routings" in path_or_url:
                return {
                    "errorCode": 0,
                    "result": [
                        {"id": "rule_p1", "name": "Obj2_Path1", "status": rule_state["rule_p1"]},
                        {"id": "rule_p2", "name": "Obj2_Path2", "status": rule_state["rule_p2"]},
                    ],
                }
            if method == "PUT" and "policy-routings/rule_p2" in path_or_url:
                rule_state["rule_p2"] = bool(payload.get("status"))
                return {"errorCode": 0, "result": {}}
            if method == "PUT" and "policy-routings/rule_p1" in path_or_url:
                rule_state["rule_p1"] = bool(payload.get("status"))
                return {"errorCode": 0, "result": {}}
            raise AssertionError(f"Unexpected call: {method} {path_or_url}")

        ctrl._http_json = fake_http

        # Initial telemetry discovery + automatic re-auth on -44112
        tel = ctrl.refresh_telemetry(force=True)
        self.assertTrue(ctrl.is_connected)
        self.assertEqual(tel["PATH1"].status, "MEASURED")
        self.assertTrue(tel["PATH1"].verified)  # rule_p1 initially enabled
        self.assertFalse(tel["PATH2"].verified) # rule_p2 initially disabled
        self.assertAlmostEqual(tel["PATH1"].utilization_ratio, 0.85, places=3)
        self.assertGreater(tel["PATH1"].congestion_cost, 0.0)
        self.assertAlmostEqual(tel["PATH2"].utilization_ratio, 0.05, places=3)
        self.assertEqual(tel["PATH2"].congestion_cost, 0.0)

        # Reroute to PATH2 -> PUT enables rule_p2, disables rule_p1, read-back verifies
        decision = ctrl.apply_and_verify_path("PATH2", force_verify=True)
        self.assertTrue(decision.executed)
        self.assertTrue(decision.verified)
        self.assertEqual(decision.action_taken, "ENABLED_POLICY_ROUTING")
        self.assertTrue(rule_state["rule_p2"])
        self.assertFalse(rule_state["rule_p1"])
        self.assertEqual(ctrl.active_path_id, "PATH2")

        # Put request failure to read-back -> FAILED_UNVERIFIED
        rule_state["rule_p1"] = True
        def fake_http_unverified_write(method, path_or_url, payload=None, headers=None):
            if method == "PUT" and "rule_p1" in path_or_url:
                rule_state["rule_p1"] = False  # Simulate controller failing to persist enable
                return {"errorCode": 0, "result": {}}
            return fake_http(method, path_or_url, payload=payload, headers=headers)

        ctrl._http_json = fake_http_unverified_write
        rule_state["rule_p1"] = False
        ctrl._policy_rules_cache = [{"id": "rule_p1", "name": "Obj2_Path1", "status": False}]
        bad_dec = ctrl.apply_and_verify_path("PATH1", force_verify=True)
        self.assertFalse(bad_dec.verified)
        self.assertEqual(bad_dec.action_taken, "FAILED_UNVERIFIED")

    def test_4_web_v2_csrf_auth_and_staleness(self):
        cfg = _base_config()
        cfg["sdn"]["auth_mode"] = "web_v2"
        cfg["sdn"]["client_id"] = ""
        cfg["sdn"]["client_secret"] = ""
        cfg["sdn"]["username"] = "admin"
        cfg["sdn"]["password"] = "secret"
        cfg["sdn"]["max_telemetry_age_seconds"] = 5.0
        # Test topology-verified physical paths (no policy routing rule required)
        cfg["paths"]["PATH1"].pop("omada_policy_routing_id", None)
        cfg["paths"]["PATH1"].pop("omada_policy_routing_name", None)
        cfg["paths"]["PATH2"].pop("omada_policy_routing_id", None)
        cfg["paths"]["PATH2"].pop("omada_policy_routing_name", None)

        ctrl = OmadaSDNController(config=cfg)

        def fake_web_http(method, path_or_url, payload=None, headers=None):
            if path_or_url == "/api/info":
                return {"errorCode": 0, "result": {"omadacId": "cid_web"}}
            if path_or_url == "/cid_web/api/v2/login":
                return {"errorCode": 0, "result": {"token": "csrf_xyz"}}
            self.assertEqual((headers or {}).get("Csrf-Token"), "csrf_xyz")
            if "/sites?" in path_or_url or "/sites?" in path_or_url.replace("currentPage", "page"):
                return {"errorCode": 0, "result": {"data": [{"siteId": "s_default", "name": "Default"}]}}
            if "/devices" in path_or_url:
                return {"errorCode": 0, "result": []}
            if "/clients" in path_or_url:
                return {
                    "errorCode": 0,
                    "result": [{"ip": "10.43.0.91", "active": True, "activity": 15}],
                }
            if "/routing/policy" in path_or_url:
                return {"errorCode": 0, "result": []}
            raise AssertionError(f"Unexpected Web v2 call: {method} {path_or_url}")

        ctrl._http_json = fake_web_http
        tel = ctrl.refresh_telemetry(force=True)
        self.assertTrue(ctrl.is_connected)
        self.assertTrue(tel["PATH2"].verified)
        self.assertAlmostEqual(tel["PATH2"].utilization_ratio, 0.15, places=3)

        # Force staleness beyond max_telemetry_age_seconds=5.0
        ctrl._telemetry_cache["PATH2"].observed_at_epoch = time.time() - 30.0
        stale_tel = ctrl.get_path_telemetry("PATH2")
        self.assertTrue(stale_tel.is_stale)
        self.assertFalse(stale_tel.verified)
        self.assertEqual(stale_tel.status, "STALE")

    def test_5_read_only_mode_blocks_any_controller_mutation(self):
        cfg = _base_config()
        cfg["sdn"]["read_only"] = True
        ctrl = OmadaSDNController(config=cfg)
        self.assertTrue(ctrl.read_only)

        put_called = []

        def fake_ro_http(method, path_or_url, payload=None, headers=None):
            if method.upper() in ("PUT", "DELETE", "PATCH"):
                put_called.append((method, path_or_url))
                raise AssertionError(f"Mutation {method} {path_or_url} forbidden in read_only mode!")
            if path_or_url == "/api/info":
                return {"errorCode": 0, "result": {"omadacId": "omada_01"}}
            if path_or_url.startswith("/openapi/authorize/token"):
                return {"errorCode": 0, "result": {"accessToken": "tok", "expiresIn": 7200}}
            if "/sites?" in path_or_url:
                return {"errorCode": 0, "result": {"data": [{"siteId": "site_01", "name": "Default"}]}}
            if "/devices" in path_or_url:
                return {"errorCode": 0, "result": []}
            if "/clients" in path_or_url:
                return {"errorCode": 0, "result": [{"ip": "192.168.0.45", "active": True, "activity": 10}]}
            if "policy-routings" in path_or_url:
                return {"errorCode": 0, "result": [{"id": "rule_p2", "name": "Obj2_Path2", "status": True}]}
            return {"errorCode": 0, "result": []}

        # Even if client matches via gateway_ip fallback cleanly, zero PUT calls occur
        cfg["paths"]["PATH2"]["gateway_ip"] = "192.168.0.45"
        ctrl = OmadaSDNController(config=cfg)
        ctrl._http_json = fake_ro_http

        decision = ctrl.apply_and_verify_path("PATH2", force_verify=True)
        self.assertEqual(put_called, [])
        self.assertTrue(decision.verified)
        self.assertEqual(decision.action_taken, "VERIFIED_ACTIVE_PATH")
        with self.assertRaises(RuntimeError):
            ctrl._update_policy_rule_status({"id": "rule_p2"}, enable=False)
        # Transport-level lock rejects any mutating HTTP method on a real instance
        real_ro_ctrl = OmadaSDNController(config=cfg)
        with self.assertRaises(RuntimeError):
            real_ro_ctrl._http_json("PUT", "/sites/s1/routing/policy-routings/r1", payload={"status": True})

    def test_6_nested_port_status_dict_handled_cleanly(self):
        cfg = _base_config()
        cfg["sdn"]["read_only"] = True
        cfg["paths"]["PATH1"]["gateway_ip"] = "192.168.0.30"
        cfg["paths"]["PATH1"].pop("omada_policy_routing_id", None)
        cfg["paths"]["PATH1"].pop("omada_policy_routing_name", None)
        ctrl = OmadaSDNController(config=cfg)

        def fake_nested_http(method, path_or_url, payload=None, headers=None):
            if path_or_url == "/api/info":
                return {"errorCode": 0, "result": {"omadacId": "omada_01"}}
            if path_or_url.startswith("/openapi/authorize/token"):
                return {"errorCode": 0, "result": {"accessToken": "tok", "expiresIn": 7200}}
            if "/sites?" in path_or_url:
                return {"errorCode": 0, "result": {"data": [{"siteId": "site_01", "name": "Default"}]}}
            if "/devices" in path_or_url:
                return {"errorCode": 0, "result": [{"type": "switch", "mac": "SW-01", "name": "LabSw", "status": 14}]}
            if "/switches/SW-01/ports" in path_or_url:
                return {
                    "errorCode": 0,
                    "result": [
                        {
                            "port": 3,
                            "portStatus": {"linkStatus": 1, "linkSpeed": 3, "txRate": 120000, "rxRate": 0},
                        }
                    ],
                }
            if "/clients" in path_or_url:
                return {"errorCode": 0, "result": [{"ip": "192.168.0.30", "switchMac": "SW-01", "port": 3, "active": True}]}
            return {"errorCode": 0, "result": []}

        ctrl._http_json = fake_nested_http
        tel = ctrl.refresh_telemetry(force=True)
        self.assertEqual(tel["PATH1"].status, "MEASURED")
        self.assertTrue(tel["PATH1"].verified)
        self.assertTrue(tel["PATH1"].link_up)
        self.assertAlmostEqual(tel["PATH1"].utilization_ratio, 0.12, places=3)

    def test_7_openapi_static_route_pagination_status1_and_rtt_cost(self):
        cfg = _base_config()
        cfg["sdn"]["mutually_exclusive_policies"] = False
        cfg["paths"]["PATH1"] = {
            "gateway_ip": "192.168.0.30",
            "destination_host": "10.42.0.96",
            "omada_client_ip": "10.42.0.96",
            "omada_client_mac": "2C-CF-67-57-57-17",
            "omada_uplink_device_mac": "78-20-51-41-2A-74",
            "omada_uplink_port": 1,
            "omada_policy_routing_id": "sr_p1",
            "omada_policy_routing_name": "Obj2_Path1",
        }
        cfg["paths"]["PATH2"] = {
            "gateway_ip": "192.168.0.45",
            "destination_host": "10.43.0.91",
            "omada_client_ip": "10.43.0.91",
            "omada_client_mac": "2C-CF-67-57-57-26",
            "omada_uplink_device_mac": "F0-09-0D-17-89-D3",
            "omada_uplink_port": 8,
            "omada_policy_routing_id": "sr_p2",
            "omada_policy_routing_name": "Obj2_Path2",
        }
        ctrl = OmadaSDNController(config=cfg)
        static_state = {"sr_p1": True, "sr_p2": False}
        put_calls = []

        def fake_static_http(method, path_or_url, payload=None, headers=None):
            if path_or_url == "/api/info":
                return {"errorCode": 0, "result": {"omadacId": "omada_01"}}
            if path_or_url.startswith("/openapi/authorize/token"):
                return {"errorCode": 0, "result": {"accessToken": "tok", "expiresIn": 7200}}
            if "/sites?" in path_or_url:
                return {"errorCode": 0, "result": {"data": [{"siteId": "site_01", "name": "CSRL"}]}}
            if "/devices?" in path_or_url:
                return {
                    "errorCode": 0,
                    "result": {
                        "data": [
                            {"type": "switch", "mac": "78-20-51-41-2A-74", "name": "Sw1", "status": 1, "cpuUtil": 2},
                            {"type": "switch", "mac": "F0-09-0D-17-89-D3", "name": "Sw2", "status": 1, "cpuUtil": 1},
                        ]
                    },
                }
            if "/switches/" in path_or_url and "/ports" in path_or_url:
                return {"errorCode": 0, "result": [{"port": 1, "portStatus": {"linkStatus": 1, "linkSpeed": 3, "tx": 0, "rx": 0}}]}
            if "/clients?" in path_or_url and "page=1" in path_or_url:
                filler = [{"ip": f"192.168.1.{i}", "mac": f"00-00-00-00-00-{i:02X}", "active": True} for i in range(1, 101)]
                return {"errorCode": 0, "result": {"totalRows": 102, "data": filler}}
            if "/clients?" in path_or_url and "page=2" in path_or_url:
                return {
                    "errorCode": 0,
                    "result": {
                        "totalRows": 102,
                        "data": [
                            {"ip": "192.168.0.30", "mac": "2C-CF-67-57-57-17", "switchMac": "78-20-51-41-2A-74", "port": 1, "active": True},
                            {"ip": "192.168.0.45", "mac": "2C-CF-67-57-57-26", "switchMac": "F0-09-0D-17-89-D3", "port": 8, "active": True},
                        ],
                    },
                }
            if method == "GET" and "routing/policy-routings" in path_or_url:
                return {"errorCode": 0, "result": {"totalRows": 0, "data": []}}
            if method == "GET" and "routing/static-routings?" in path_or_url:
                return {
                    "errorCode": 0,
                    "result": {
                        "totalRows": 2,
                        "data": [
                            {"id": "sr_p1", "name": "Obj2_Path1", "status": static_state["sr_p1"], "destinations": ["10.42.0.0/24"], "routeType": 0, "nextHopIp": "192.168.0.30", "metric": 0},
                            {"id": "sr_p2", "name": "Obj2_Path2", "status": static_state["sr_p2"], "destinations": ["10.43.0.0/24"], "routeType": 0, "nextHopIp": "192.168.0.45", "metric": 0},
                        ],
                    },
                }
            if method == "PUT" and "routing/static-routings/" in path_or_url:
                rid = path_or_url.rsplit("/", 1)[-1]
                put_calls.append((rid, payload))
                static_state[rid] = bool(payload.get("status"))
                return {"errorCode": 0, "msg": "Success."}
            raise AssertionError(f"Unexpected call: {method} {path_or_url}")

        ctrl._http_json = fake_static_http
        tel = ctrl.refresh_telemetry(force=True)
        self.assertEqual(tel["PATH1"].status, "MEASURED")
        self.assertEqual(tel["PATH2"].status, "MEASURED")
        self.assertTrue(tel["PATH1"].link_up)
        self.assertTrue(tel["PATH2"].link_up)
        # PATH2 rule is currently disabled, yet writable controller can still switch & verify it
        self.assertTrue(ctrl.can_verify_path_change("PATH2"))

        ctrl.update_path_rtts({"PATH1": 150.0, "PATH2": 10.0})
        self.assertGreater(ctrl.get_path_telemetry("PATH1").congestion_cost, 0.0)

        dec = ctrl.apply_and_verify_path("PATH2", force_verify=True)
        self.assertTrue(dec.executed)
        self.assertTrue(dec.verified)
        self.assertEqual(dec.action_taken, "ENABLED_POLICY_ROUTING")
        self.assertEqual(put_calls[-1][0], "sr_p2")
        self.assertNotIn("id", put_calls[-1][1])


if __name__ == "__main__":
    unittest.main()
