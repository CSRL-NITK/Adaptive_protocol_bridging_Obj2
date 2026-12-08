"""
TP-Link Omada SDN Controller Client for Objective 2 Multi-Path Selection.

Supports:
  1. Official Omada OpenAPI v1 (OAuth2 client_credentials + refresh_token)
  2. Omada Controller Web API v2 (/api/info -> /{omadacId}/api/v2/login + Csrf-Token)

Zero hardcoding & zero synthetic fallback:
  - Connection settings & credentials come from sdn_config.json and environment
    variables (OMADA_URL, OMADA_CLIENT_ID, OMADA_CLIENT_SECRET, OMADA_USERNAME,
    OMADA_PASSWORD, OMADA_OMADAC_ID, OMADA_SITE, OMADA_AUTH_MODE).
  - Sites, devices (gateway/switch/AP), port stats, client attachments, and
    policy-routing rules are dynamically discovered from the live controller.
  - Stale or unreachable controller telemetry is marked STALE / UNVERIFIED /
    NOT_CONFIGURED rather than fabricated.
"""

from __future__ import annotations

import copy
import http.cookiejar
import json
import os
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from sdn_controller_base import BaseSDNController, SDNControlDecision, SDNPathTelemetry


DEFAULT_SDN_CONFIG_PATH = Path(__file__).resolve().parent / "sdn_config.json"


def _parse_bool_env(val: Optional[str], default: bool) -> bool:
    if val is None or not str(val).strip():
        return default
    return str(val).strip().lower() in ("1", "true", "yes", "on")


def load_sdn_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load SDN path & Omada controller settings with environment overrides."""
    path = Path(config_path or os.environ.get("SDN_CONFIG_PATH") or DEFAULT_SDN_CONFIG_PATH)
    if path.exists():
        raw = json.loads(path.read_text(encoding="utf-8"))
    else:
        raw = {"sdn": {}, "paths": {}}

    cfg = copy.deepcopy(raw)
    sdn = cfg.setdefault("sdn", {})
    cfg.setdefault("paths", {})

    env_map = {
        "controller_url": "OMADA_URL",
        "auth_mode": "OMADA_AUTH_MODE",
        "omadac_id": "OMADA_OMADAC_ID",
        "site_name": "OMADA_SITE",
        "client_id": "OMADA_CLIENT_ID",
        "client_secret": "OMADA_CLIENT_SECRET",
        "username": "OMADA_USERNAME",
        "password": "OMADA_PASSWORD",
    }
    for key, env_name in env_map.items():
        env_val = os.environ.get(env_name)
        if env_val is not None and str(env_val).strip():
            sdn[key] = str(env_val).strip()

    if "OMADA_VERIFY_TLS" in os.environ:
        sdn["verify_tls"] = _parse_bool_env(os.environ.get("OMADA_VERIFY_TLS"), False)
    if "OMADA_ENABLED" in os.environ:
        sdn["enabled"] = _parse_bool_env(os.environ.get("OMADA_ENABLED"), True)
    if "OMADA_READ_ONLY" in os.environ:
        sdn["read_only"] = _parse_bool_env(os.environ.get("OMADA_READ_ONLY"), True)

    url = str(sdn.get("controller_url") or "").strip().rstrip("/")
    sdn["controller_url"] = url
    return cfg


def _extract_list_payload(body: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Normalize paged or direct list responses across Omada v5.x/v6.x schemas."""
    result = body.get("result")
    if isinstance(result, list):
        return [item for item in result if isinstance(item, dict)]
    if isinstance(result, dict):
        for key in ("data", "list", "items", "rules", "ports"):
            if isinstance(result.get(key), list):
                return [item for item in result[key] if isinstance(item, dict)]
    data = body.get("data")
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    return []


def _as_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, (bool, dict, list)):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _as_int(val: Any) -> Optional[int]:
    if val is None or isinstance(val, (bool, dict, list)):
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def _compute_congestion_cost(
    utilization: Optional[float],
    drop_rate: Optional[float],
    rtt_ms: Optional[float],
) -> float:
    """Compute bounded link congestion penalty from measured metrics only."""
    cost = 0.0
    if utilization is not None and utilization > 0.70:
        cost += min(3.0, (utilization - 0.70) / 0.30 * 3.0)
    if drop_rate is not None and drop_rate > 0.0:
        cost += min(5.0, drop_rate * 25.0)
    if rtt_ms is not None and rtt_ms > 50.0:
        cost += min(3.0, (rtt_ms - 50.0) / 100.0)
    return round(cost, 4)


class OmadaSDNController(BaseSDNController):
    """
    Real TP-Link Omada SDN controller client supporting OpenAPI v1 and Web API v2.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        config_path: Optional[str] = None,
    ):
        self.config = copy.deepcopy(config) if config is not None else load_sdn_config(config_path)
        self.sdn_cfg = self.config.get("sdn", {})
        self.path_configs: Dict[str, Dict[str, Any]] = self.config.get("paths", {})

        self.enabled: bool = bool(self.sdn_cfg.get("enabled", True))
        self.read_only: bool = bool(self.sdn_cfg.get("read_only", True))
        self.controller_url: str = str(self.sdn_cfg.get("controller_url") or "").strip().rstrip("/")
        self.auth_mode: str = str(self.sdn_cfg.get("auth_mode") or "auto").strip().lower()
        self.omadac_id: str = str(self.sdn_cfg.get("omadac_id") or "").strip()
        self.site_name: str = str(self.sdn_cfg.get("site_name") or "Default").strip()
        self.client_id: str = str(self.sdn_cfg.get("client_id") or "").strip()
        self.client_secret: str = str(self.sdn_cfg.get("client_secret") or "").strip()
        self.username: str = str(self.sdn_cfg.get("username") or "").strip()
        self.password: str = str(self.sdn_cfg.get("password") or "").strip()
        self.verify_tls: bool = bool(self.sdn_cfg.get("verify_tls", False))
        self.timeout_s: float = float(self.sdn_cfg.get("timeout_seconds", 3.0))
        self.cache_ttl_s: float = float(self.sdn_cfg.get("telemetry_cache_ttl_seconds", 2.0))
        self.max_age_s: float = float(self.sdn_cfg.get("max_telemetry_age_seconds", 15.0))
        self.mutually_exclusive_policies: bool = bool(
            self.sdn_cfg.get("mutually_exclusive_policies", False)
        )

        self._lock = threading.RLock()
        self._connected: bool = False
        self._resolved_mode: Optional[str] = None
        self._site_id: Optional[str] = None
        self._access_token: Optional[str] = None
        self._refresh_token: Optional[str] = None
        self._token_expires_epoch: float = 0.0
        self._csrf_token: Optional[str] = None
        self._last_error: Optional[str] = None
        self._active_path: Optional[str] = None
        self._last_refresh_epoch: float = 0.0
        self._telemetry_cache: Dict[str, SDNPathTelemetry] = {}
        self._policy_rules_cache: List[Dict[str, Any]] = []
        self._port_byte_history: Dict[str, Tuple[float, float]] = {}
        self._latest_path_rtts: Dict[str, Optional[float]] = {}

        # Cookie-enabled URL opener
        self._cookie_jar = http.cookiejar.CookieJar()
        handlers: List[Any] = [urllib.request.HTTPCookieProcessor(self._cookie_jar)]
        if not self.verify_tls:
            ssl_ctx = ssl.create_default_context()
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl.CERT_NONE
            handlers.append(urllib.request.HTTPSHandler(context=ssl_ctx))
        else:
            handlers.append(urllib.request.HTTPSHandler())
        self._opener = urllib.request.build_opener(*handlers)

        # Track initial unverified path telemetry placeholders
        for path_id in self.path_configs:
            self._telemetry_cache[path_id] = SDNPathTelemetry(
                path_id=path_id,
                controller_reachable=False,
                verified=False,
                status="NOT_CONFIGURED" if not self.is_configured else "UNVERIFIED",
                is_stale=True,
            )

    @property
    def is_configured(self) -> bool:
        if not self.enabled or not self.controller_url:
            return False
        has_openapi = bool(self.client_id and self.client_secret)
        has_web = bool(self.username and self.password)
        return has_openapi or has_web

    @property
    def is_connected(self) -> bool:
        with self._lock:
            return self._connected

    @property
    def active_path_id(self) -> Optional[str]:
        with self._lock:
            return self._active_path

    @property
    def last_error(self) -> Optional[str]:
        with self._lock:
            return self._last_error

    def get_configured_paths(self) -> List[str]:
        return list(self.path_configs.keys())

    def get_path_configs(self) -> Dict[str, Dict[str, Any]]:
        return copy.deepcopy(self.path_configs)

    # ------------------------------------------------------------------
    # HTTP Helpers
    # ------------------------------------------------------------------
    def _http_json(
        self,
        method: str,
        path_or_url: str,
        payload: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        method_up = method.upper()
        if self.read_only and method_up != "GET":
            is_auth_call = method_up == "POST" and (
                path_or_url.endswith("/api/v2/login")
                or "/openapi/authorize/token" in path_or_url
            )
            if not is_auth_call:
                raise RuntimeError(
                    f"Blocked non-read-only Omada API call ({method_up} {path_or_url}) while read_only=True"
                )
        url = (
            path_or_url
            if path_or_url.startswith(("http://", "https://"))
            else f"{self.controller_url}{path_or_url}"
        )
        req_headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if headers:
            req_headers.update(headers)

        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(url, data=data, headers=req_headers, method=method.upper())
        try:
            with self._opener.open(req, timeout=self.timeout_s) as resp:
                raw_text = resp.read().decode("utf-8")
                return json.loads(raw_text) if raw_text else {}
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace")
            except Exception:
                pass
            raise RuntimeError(f"HTTP {exc.code} on {method} {url}: {err_body[:300]}") from exc
        except Exception as exc:
            raise RuntimeError(f"Omada request error on {method} {url}: {exc}") from exc

    def _auth_headers(self) -> Dict[str, str]:
        if self._resolved_mode == "openapi":
            return {"Authorization": f"AccessToken={self._access_token}"}
        if self._resolved_mode == "web_v2" and self._csrf_token:
            return {"Csrf-Token": self._csrf_token}
        return {}

    def _determine_mode(self) -> Optional[str]:
        if self.auth_mode in ("openapi", "web_v2"):
            return self.auth_mode
        if self.client_id and self.client_secret:
            return "openapi"
        if self.username and self.password:
            return "web_v2"
        return None

    def _discover_omadac_id(self) -> str:
        if self.omadac_id:
            return self.omadac_id
        info = self._http_json("GET", "/api/info")
        if info.get("errorCode", -1) != 0:
            raise RuntimeError(f"Omada /api/info failed: {info.get('msg')}")
        res = info.get("result") or {}
        cid = str(res.get("omadacId") or "").strip()
        if not cid:
            raise RuntimeError("Omada /api/info response missing omadacId")
        self.omadac_id = cid
        return cid

    def authenticate(self, force: bool = False) -> bool:
        """Authenticate against Omada OpenAPI v1 or Web API v2 and resolve siteId."""
        with self._lock:
            if not self.is_configured:
                self._connected = False
                self._last_error = "Omada SDN controller not configured (missing URL or credentials)"
                return False

            if (
                not force
                and self._connected
                and self._site_id
                and (
                    self._resolved_mode == "web_v2"
                    or time.time() < (self._token_expires_epoch - 60.0)
                )
            ):
                return True

            mode = self._determine_mode()
            if not mode:
                self._connected = False
                self._last_error = "No valid Omada authentication credentials configured"
                return False

            try:
                omadac_id = self._discover_omadac_id()
                if mode == "openapi":
                    if not (self.client_id and self.client_secret):
                        raise RuntimeError("OpenAPI mode requires client_id and client_secret")
                    token_resp = self._http_json(
                        "POST",
                        "/openapi/authorize/token?grant_type=client_credentials",
                        payload={
                            "omadacId": omadac_id,
                            "client_id": self.client_id,
                            "client_secret": self.client_secret,
                        },
                    )
                    if token_resp.get("errorCode", -1) != 0:
                        raise RuntimeError(f"Omada OpenAPI auth error: {token_resp}")
                    res = token_resp.get("result") or {}
                    self._access_token = res.get("accessToken")
                    self._refresh_token = res.get("refreshToken")
                    expires_in = float(res.get("expiresIn", 7200))
                    self._token_expires_epoch = time.time() + expires_in
                    if not self._access_token:
                        raise RuntimeError("Omada OpenAPI did not return accessToken")
                    self._resolved_mode = "openapi"
                else:
                    if not (self.username and self.password):
                        raise RuntimeError("Web v2 mode requires username and password")
                    login_resp = self._http_json(
                        "POST",
                        f"/{omadac_id}/api/v2/login",
                        payload={"username": self.username, "password": self.password},
                    )
                    if login_resp.get("errorCode", -1) != 0:
                        raise RuntimeError(f"Omada login failed: {login_resp}")
                    self._csrf_token = (login_resp.get("result") or {}).get("token")
                    if not self._csrf_token:
                        raise RuntimeError("Omada login response missing Csrf-Token")
                    self._resolved_mode = "web_v2"

                self._site_id = self._resolve_site_id()
                self._connected = True
                self._last_error = None
                return True

            except Exception as exc:
                self._connected = False
                self._last_error = str(exc)
                return False

    def _api_call(
        self,
        method: str,
        openapi_rel_path: str,
        webv2_rel_path: Optional[str] = None,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Execute an authenticated Omada call with automatic token refresh on expiry."""
        if not self.authenticate():
            raise RuntimeError(self._last_error or "Omada authentication failed")

        for attempt in range(2):
            if self._resolved_mode == "openapi":
                rel = f"/openapi/v1/{self.omadac_id}{openapi_rel_path}"
            else:
                suffix = webv2_rel_path or openapi_rel_path
                rel = f"/{self.omadac_id}/api/v2{suffix}"

            resp = self._http_json(method, rel, payload=payload, headers=self._auth_headers())
            err_code = resp.get("errorCode", 0)
            # Token / session expired codes (-44112, -44113, -1600, -30109)
            if err_code in (-44112, -44113, -1600, -30109) and attempt == 0:
                self._connected = False
                if not self.authenticate(force=True):
                    raise RuntimeError(self._last_error or "Re-authentication failed")
                continue
            if err_code != 0:
                raise RuntimeError(f"Omada API errorCode={err_code}: {resp.get('msg')} ({rel})")
            return resp

        raise RuntimeError("Omada API request failed after token refresh retry")

    def _resolve_site_id(self) -> str:
        resp = self._api_call_raw_sites()
        sites = _extract_list_payload(resp)
        if not sites:
            raise RuntimeError("No sites returned by Omada Controller")
        target_lower = self.site_name.lower()
        for site in sites:
            sid = str(site.get("siteId") or site.get("id") or "").strip()
            sname = str(site.get("name") or "").strip().lower()
            if sname == target_lower or sid.lower() == target_lower:
                return sid
        first = sites[0]
        return str(first.get("siteId") or first.get("id") or self.site_name)

    def _api_call_raw_sites(self) -> Dict[str, Any]:
        if self._resolved_mode == "openapi":
            rel = f"/openapi/v1/{self.omadac_id}/sites?pageSize=100&page=1"
        else:
            rel = f"/{self.omadac_id}/api/v2/sites?currentPage=1&currentPageSize=100"
        resp = self._http_json("GET", rel, headers=self._auth_headers())
        if resp.get("errorCode", 0) != 0:
            raise RuntimeError(f"Failed listing Omada sites: {resp}")
        return resp

    # ------------------------------------------------------------------
    # Live Discovery & Telemetry Polling
    # ------------------------------------------------------------------
    def _fetch_devices(self) -> List[Dict[str, Any]]:
        site = urllib.parse.quote(self._site_id or "", safe="")
        resp = self._api_call(
            "GET",
            f"/sites/{site}/devices?pageSize=100&page=1",
            f"/sites/{site}/devices?currentPage=1&currentPageSize=100",
        )
        return _extract_list_payload(resp)

    def _fetch_clients(self) -> List[Dict[str, Any]]:
        site = urllib.parse.quote(self._site_id or "", safe="")
        all_clients: List[Dict[str, Any]] = []
        page_size = 100
        for page in range(1, 21):
            resp = self._api_call(
                "GET",
                f"/sites/{site}/clients?pageSize={page_size}&page={page}",
                f"/sites/{site}/clients?currentPage={page}&currentPageSize={page_size}&filters.active=true",
            )
            batch = _extract_list_payload(resp)
            if not batch:
                break
            all_clients.extend(batch)
            result = resp.get("result") if isinstance(resp.get("result"), dict) else {}
            total_rows = _as_int(result.get("totalRows"))
            if total_rows is not None and len(all_clients) >= total_rows:
                break
            if len(batch) < page_size:
                break
        return all_clients

    def _fetch_device_ports(self, dev_type: str, mac: str) -> List[Dict[str, Any]]:
        site = urllib.parse.quote(self._site_id or "", safe="")
        mac_q = urllib.parse.quote(mac, safe="")
        kind = "gateways" if dev_type == "gateway" else "switches"
        try:
            resp = self._api_call(
                "GET",
                f"/sites/{site}/{kind}/{mac_q}/ports",
                f"/sites/{site}/{kind}/{mac_q}/ports",
            )
            return _extract_list_payload(resp)
        except Exception:
            return []

    def _fetch_policy_routings(self) -> List[Dict[str, Any]]:
        site = urllib.parse.quote(self._site_id or "", safe="")
        combined: List[Dict[str, Any]] = []
        if self._resolved_mode == "openapi":
            openapi_sources = [
                ("policy", f"/sites/{site}/routing/policy-routings?page=1&pageSize=100"),
                ("static", f"/sites/{site}/routing/static-routings?page=1&pageSize=100"),
            ]
            for kind, openapi_p in openapi_sources:
                try:
                    resp = self._api_call("GET", openapi_p, openapi_p)
                    items = _extract_list_payload(resp)
                    for item in items:
                        tagged = dict(item)
                        tagged.setdefault("_omada_route_kind", kind)
                        combined.append(tagged)
                except Exception:
                    continue
            return combined

        candidates = [
            ("policy", f"/sites/{site}/routing/policy-routings", f"/sites/{site}/setting/gateway/routing/policy"),
            ("policy", f"/sites/{site}/setting/routing/policy-routings", f"/sites/{site}/setting/routing/policy"),
        ]
        for kind, openapi_p, web_p in candidates:
            try:
                resp = self._api_call("GET", openapi_p, web_p)
                items = _extract_list_payload(resp)
                for item in items:
                    tagged = dict(item)
                    tagged.setdefault("_omada_route_kind", kind)
                    combined.append(tagged)
                if items:
                    break
            except Exception:
                continue
        return combined

    def update_path_rtts(self, path_rtts: Dict[str, Optional[float]]) -> None:
        """Store latest measured path RTTs so Omada congestion cost includes real delay."""
        with self._lock:
            for pid, rtt in (path_rtts or {}).items():
                self._latest_path_rtts[str(pid).upper()] = (
                    float(rtt) if isinstance(rtt, (int, float)) else None
                )
                entry = self._telemetry_cache.get(str(pid).upper())
                if entry is not None:
                    entry.rtt_ms = self._latest_path_rtts[str(pid).upper()]
                    entry.congestion_cost = _compute_congestion_cost(
                        entry.utilization_ratio,
                        entry.packet_drop_rate,
                        entry.rtt_ms,
                    )

    def _estimate_port_utilization(
        self,
        port_key: str,
        port_entry: Dict[str, Any],
        now_epoch: float,
    ) -> Tuple[Optional[float], Optional[float]]:
        """Derive link utilization ratio and drop rate from switch/gateway port stats."""
        p_stat_raw = port_entry.get("portStatus")
        nested_stat = p_stat_raw if isinstance(p_stat_raw, dict) else {}

        def _pick(*keys: str) -> Optional[float]:
            for source in (port_entry, nested_stat):
                for key in keys:
                    num = _as_float(source.get(key))
                    if num is not None:
                        return num
            return None

        link_speed_raw = _pick("linkSpeed", "maxSpeed", "speed")
        # Omada linkSpeed enum often maps: 0=auto, 1=10M, 2=100M, 3=1000M, 4=2.5G, 5=10G
        speed_map = {1: 10.0, 2: 100.0, 3: 1000.0, 4: 2500.0, 5: 10000.0}
        cap_mbps: Optional[float] = None
        if link_speed_raw is not None:
            cap_mbps = speed_map.get(int(link_speed_raw), link_speed_raw if link_speed_raw > 5 else None)

        tx_kbps = _pick("txRate", "txKbps")
        rx_kbps = _pick("rxRate", "rxKbps")
        util: Optional[float] = None

        if cap_mbps and cap_mbps > 0 and (tx_kbps is not None or rx_kbps is not None):
            total_mbps = ((tx_kbps or 0.0) + (rx_kbps or 0.0)) / 1000.0
            util = min(1.0, max(0.0, total_mbps / cap_mbps))
        else:
            tx_bytes = _pick("txBytes", "tx")
            rx_bytes = _pick("rxBytes", "rx")
            if cap_mbps and cap_mbps > 0 and tx_bytes is not None and rx_bytes is not None:
                total_bytes = tx_bytes + rx_bytes
                prev = self._port_byte_history.get(port_key)
                self._port_byte_history[port_key] = (now_epoch, total_bytes)
                if prev is not None and now_epoch > prev[0] and total_bytes >= prev[1]:
                    bps = ((total_bytes - prev[1]) * 8.0) / (now_epoch - prev[0])
                    util = min(1.0, max(0.0, bps / (cap_mbps * 1_000_000.0)))

        tx_pkts = _pick("txPkts", "txPackets")
        rx_pkts = _pick("rxPkts", "rxPackets")
        drops = (
            (_pick("txDrop", "txDropped") or 0.0)
            + (_pick("rxDrop", "rxDropped") or 0.0)
            + (_pick("txErr") or 0.0)
            + (_pick("rxErr") or 0.0)
        )
        drop_rate: Optional[float] = None
        if tx_pkts is not None or rx_pkts is not None:
            total_pkts = (tx_pkts or 0.0) + (rx_pkts or 0.0)
            if total_pkts > 0:
                drop_rate = min(1.0, max(0.0, drops / total_pkts))

        return util, drop_rate

    def refresh_telemetry(self, force: bool = False) -> Dict[str, SDNPathTelemetry]:
        """Query Omada Controller for live device, port, client, and policy-routing state."""
        with self._lock:
            now = time.time()
            if (
                not force
                and self._telemetry_cache
                and self._last_refresh_epoch > 0.0
                and (now - self._last_refresh_epoch) <= self.cache_ttl_s
            ):
                return copy.deepcopy(self._telemetry_cache)

            if not self.is_configured:
                for path_id in self.path_configs:
                    self._telemetry_cache[path_id] = SDNPathTelemetry(
                        path_id=path_id,
                        controller_reachable=False,
                        verified=False,
                        status="NOT_CONFIGURED",
                        is_stale=True,
                        details={"reason": "Omada URL or credentials not set"},
                    )
                return copy.deepcopy(self._telemetry_cache)

            if not self.authenticate():
                for path_id in self.path_configs:
                    prev = self._telemetry_cache.get(path_id)
                    age = (now - prev.observed_at_epoch) if (prev and prev.observed_at_epoch > 0) else 0.0
                    self._telemetry_cache[path_id] = SDNPathTelemetry(
                        path_id=path_id,
                        controller_reachable=False,
                        verified=False,
                        status="UNREACHABLE",
                        observed_at_epoch=prev.observed_at_epoch if prev else 0.0,
                        telemetry_age_s=age,
                        is_stale=True,
                        details={"error": self._last_error},
                    )
                return copy.deepcopy(self._telemetry_cache)

            try:
                devices = self._fetch_devices()
                clients = self._fetch_clients()
                policies = self._fetch_policy_routings()
                self._policy_rules_cache = policies

                dev_by_mac = {
                    str(d.get("mac") or "").upper(): d
                    for d in devices
                    if d.get("mac")
                }

                # Index switch/gateway ports on demand for switches & gateways
                ports_by_mac: Dict[str, List[Dict[str, Any]]] = {}
                for dev in devices:
                    dtype = str(dev.get("type") or "").lower()
                    mac = str(dev.get("mac") or "").upper()
                    if mac and dtype in ("switch", "gateway"):
                        ports_by_mac[mac] = self._fetch_device_ports(dtype, str(dev.get("mac")))

                for path_id, pcfg in self.path_configs.items():
                    candidate_ips = [
                        str(pcfg.get(k) or "").strip()
                        for k in ("omada_client_ip", "destination_host", "gateway_ip")
                        if str(pcfg.get(k) or "").strip()
                    ]
                    target_mac = str(pcfg.get("omada_client_mac") or "").strip().upper()
                    ap_mac = str(pcfg.get("omada_ap_mac") or "").strip().upper()
                    uplink_mac = str(pcfg.get("omada_uplink_device_mac") or "").strip().upper()
                    uplink_port = pcfg.get("omada_uplink_port")
                    policy_id_cfg = str(pcfg.get("omada_policy_routing_id") or "").strip()
                    policy_name_cfg = str(pcfg.get("omada_policy_routing_name") or "").strip()

                    # Match Omada client (by MAC first, then candidate IPs: client_ip -> dest -> gateway_ip)
                    matched_client: Optional[Dict[str, Any]] = None
                    for c in clients:
                        c_mac = str(c.get("mac") or "").strip().upper()
                        if target_mac and c_mac == target_mac:
                            matched_client = c
                            break
                    if matched_client is None:
                        for ip_cand in candidate_ips:
                            for c in clients:
                                if str(c.get("ip") or "").strip() == ip_cand:
                                    matched_client = c
                                    break
                            if matched_client is not None:
                                break

                    # Match device (switch/AP/gateway)
                    dev_mac = uplink_mac or ap_mac
                    if not dev_mac and matched_client:
                        dev_mac = str(
                            matched_client.get("switchMac")
                            or matched_client.get("apMac")
                            or matched_client.get("gatewayMac")
                            or ""
                        ).upper()
                    matched_dev = dev_by_mac.get(dev_mac) if dev_mac else None

                    # Match port stats
                    port_num = uplink_port if uplink_port is not None else (
                        matched_client.get("port") if matched_client else None
                    )
                    matched_port_entry: Optional[Dict[str, Any]] = None
                    if dev_mac and dev_mac in ports_by_mac and port_num is not None:
                        for pe in ports_by_mac[dev_mac]:
                            if str(pe.get("port")) == str(port_num):
                                matched_port_entry = pe
                                break

                    # Match Policy Routing Rule
                    matched_rule: Optional[Dict[str, Any]] = None
                    for rule in policies:
                        rid = str(rule.get("id") or rule.get("policyRoutingId") or "").strip()
                        rname = str(rule.get("name") or "").strip()
                        if policy_id_cfg and rid == policy_id_cfg:
                            matched_rule = rule
                            break
                        if policy_name_cfg and rname.lower() == policy_name_cfg.lower():
                            matched_rule = rule
                            break

                    # Derive link state, utilization, drop rate honestly
                    util: Optional[float] = None
                    drop_rate: Optional[float] = None
                    link_up: Optional[bool] = None

                    if matched_port_entry is not None:
                        util, drop_rate = self._estimate_port_utilization(
                            f"{dev_mac}:{port_num}", matched_port_entry, now
                        )
                        p_stat = matched_port_entry.get("portStatus")
                        if isinstance(p_stat, dict):
                            nested_link = p_stat.get("linkStatus", p_stat.get("status", p_stat.get("linkUp")))
                            if isinstance(nested_link, bool):
                                link_up = nested_link
                            else:
                                n_int = _as_int(nested_link)
                                if n_int is not None:
                                    link_up = n_int == 1
                        elif isinstance(p_stat, bool):
                            link_up = p_stat
                        elif p_stat is not None:
                            p_int = _as_int(p_stat)
                            if p_int is not None:
                                link_up = p_int == 1

                        if link_up is None and matched_port_entry.get("linkStatus") is not None:
                            ls = matched_port_entry.get("linkStatus")
                            if isinstance(ls, bool):
                                link_up = ls
                            else:
                                ls_int = _as_int(ls)
                                link_up = (ls_int == 1) if ls_int is not None else bool(ls)

                    if util is None and matched_dev is not None:
                        cpu_val = _as_float(matched_dev.get("cpuUtil"))
                        if cpu_val is not None:
                            util = min(1.0, max(0.0, cpu_val / 100.0))
                        # Omada connected status code is 1 (OpenAPI v1) or 14 (Web API v2)
                        if link_up is None and matched_dev.get("status") is not None:
                            dev_stat = matched_dev.get("status")
                            dev_stat_int = _as_int(dev_stat)
                            if dev_stat_int is not None:
                                link_up = dev_stat_int in (1, 14)
                            elif isinstance(dev_stat, str):
                                link_up = dev_stat.strip().lower() in ("connected", "online", "up")

                    if matched_client is not None:
                        if link_up is None:
                            link_up = bool(matched_client.get("active", True))
                        client_act = _as_float(matched_client.get("activity"))
                        if util is None and client_act is not None:
                            util = min(1.0, max(0.0, client_act / 100.0))

                    rule_enabled: Optional[bool] = None
                    rule_id: Optional[str] = None
                    if matched_rule is not None:
                        rule_id = str(matched_rule.get("id") or matched_rule.get("policyRoutingId") or "")
                        if "status" in matched_rule:
                            rule_enabled = bool(matched_rule.get("status"))
                        elif "enable" in matched_rule:
                            rule_enabled = bool(matched_rule.get("enable"))

                    # Path is controller-verified only when Omada confirms an active client/device
                    # OR an enabled policy rule for that path
                    policy_required = bool(policy_id_cfg or policy_name_cfg)
                    if policy_required:
                        verified = bool(matched_rule is not None and rule_enabled is True)
                    else:
                        verified = bool(
                            (matched_client is not None and (link_up is not False))
                            or (matched_dev is not None and (link_up is True))
                        )

                    measured_rtt = self._latest_path_rtts.get(path_id.upper())
                    congestion = _compute_congestion_cost(util, drop_rate, measured_rtt)
                    status = "MEASURED" if (verified or matched_client or matched_dev or matched_rule) else "UNVERIFIED"

                    self._telemetry_cache[path_id] = SDNPathTelemetry(
                        path_id=path_id,
                        controller_reachable=True,
                        verified=verified,
                        status=status,
                        link_up=link_up,
                        utilization_ratio=round(util, 4) if util is not None else None,
                        packet_drop_rate=round(drop_rate, 4) if drop_rate is not None else None,
                        rtt_ms=round(measured_rtt, 3) if measured_rtt is not None else None,
                        policy_routing_id=rule_id,
                        policy_routing_enabled=rule_enabled,
                        attached_device_name=str(matched_dev.get("name")) if matched_dev else None,
                        attached_port=int(port_num) if isinstance(port_num, int) else None,
                        congestion_cost=congestion,
                        observed_at_epoch=now,
                        telemetry_age_s=0.0,
                        is_stale=False,
                        details={
                            "client_found": matched_client is not None,
                            "device_found": matched_dev is not None,
                            "policy_rule_found": matched_rule is not None,
                            "site_id": self._site_id,
                            "auth_mode": self._resolved_mode,
                        },
                    )

                self._last_refresh_epoch = now
                self._last_error = None
            except Exception as exc:
                self._last_error = str(exc)
                for path_id in self.path_configs:
                    prev = self._telemetry_cache.get(path_id)
                    age = (now - prev.observed_at_epoch) if (prev and prev.observed_at_epoch > 0) else 0.0
                    self._telemetry_cache[path_id] = SDNPathTelemetry(
                        path_id=path_id,
                        controller_reachable=False,
                        verified=False,
                        status="UNREACHABLE",
                        observed_at_epoch=prev.observed_at_epoch if prev else 0.0,
                        telemetry_age_s=age,
                        is_stale=True,
                        details={"error": str(exc)},
                    )

            return copy.deepcopy(self._telemetry_cache)

    def get_path_telemetry(self, path_id: str) -> SDNPathTelemetry:
        with self._lock:
            now = time.time()
            entry = self._telemetry_cache.get(path_id)
            if entry is None:
                return SDNPathTelemetry(
                    path_id=path_id,
                    controller_reachable=False,
                    verified=False,
                    status="UNVERIFIED",
                    is_stale=True,
                )
            out = copy.deepcopy(entry)
            if out.observed_at_epoch > 0:
                out.telemetry_age_s = max(0.0, now - out.observed_at_epoch)
                if out.telemetry_age_s > self.max_age_s:
                    out.is_stale = True
                    out.verified = False
                    out.status = "STALE"
            else:
                out.is_stale = True
                out.verified = False
            return out

    def can_verify_path_change(self, path_id: str) -> bool:
        if not self.is_configured:
            return False
        tel = self.get_path_telemetry(path_id)
        if tel.is_stale or not tel.controller_reachable:
            # Attempt quick live refresh
            self.refresh_telemetry(force=True)
            tel = self.get_path_telemetry(path_id)
        if not (tel.controller_reachable and not tel.is_stale):
            return False
        if tel.verified:
            return True
        return bool(
            not self.read_only
            and (tel.details or {}).get("policy_rule_found")
            and tel.link_up is not False
        )

    def _update_policy_rule_status(self, rule: Dict[str, Any], enable: bool) -> Dict[str, Any]:
        if self.read_only:
            raise RuntimeError(
                "Omada controller is in strict read_only mode; controller modifications are blocked."
            )
        site = urllib.parse.quote(self._site_id or "", safe="")
        rid = urllib.parse.quote(str(rule.get("id") or rule.get("policyRoutingId") or ""), safe="")
        route_kind = str(
            rule.get("_omada_route_kind")
            or ("static" if ("destinations" in rule or "nextHopIp" in rule or "routeType" in rule) else "policy")
        ).lower()
        payload = {k: copy.deepcopy(v) for k, v in rule.items() if k != "_omada_route_kind"}
        payload["status"] = bool(enable)
        if "enable" in payload:
            payload["enable"] = bool(enable)

        if route_kind == "static":
            payload.pop("id", None)
            openapi_p = f"/sites/{site}/routing/static-routings/{rid}"
            web_p = f"/sites/{site}/setting/gateway/routing/static/{rid}"
        else:
            openapi_p = f"/sites/{site}/routing/policy-routings/{rid}"
            web_p = f"/sites/{site}/setting/gateway/routing/policy/{rid}"
        return self._api_call("PUT", openapi_p, web_p, payload=payload)

    def apply_and_verify_path(
        self,
        path_id: str,
        force_verify: bool = False,
    ) -> SDNControlDecision:
        """
        Execute SDN path switch/selection via Omada Controller when policy routing
        is configured, and verify the path state via read-back from Omada.
        """
        start = time.perf_counter()
        if path_id not in self.path_configs:
            return SDNControlDecision(
                requested_path_id=path_id,
                executed=False,
                verified=False,
                control_latency_ms=0.0,
                action_taken="UNKNOWN_PATH",
                reason=f"Unknown SDN path '{path_id}'",
            )

        if not self.is_configured:
            return SDNControlDecision(
                requested_path_id=path_id,
                executed=False,
                verified=False,
                control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                action_taken="CONTROLLER_UNAVAILABLE",
                reason="Omada SDN controller not configured",
                telemetry=self.get_path_telemetry(path_id),
            )

        with self._lock:
            # Fast path when path is already active, fresh, and caller does not force re-verify
            cached = self.get_path_telemetry(path_id)
            if (
                not force_verify
                and self._active_path == path_id
                and cached.controller_reachable
                and cached.verified
                and not cached.is_stale
            ):
                return SDNControlDecision(
                    requested_path_id=path_id,
                    executed=True,
                    verified=True,
                    control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                    action_taken="NOOP_ALREADY_ACTIVE",
                    reason=f"SDN path {path_id} already active and fresh on Omada controller",
                    policy_rule_id=cached.policy_routing_id,
                    telemetry=cached,
                )

            # Refresh telemetry & policies
            self.refresh_telemetry(force=True)
            tel = self.get_path_telemetry(path_id)
            if not tel.controller_reachable:
                return SDNControlDecision(
                    requested_path_id=path_id,
                    executed=False,
                    verified=False,
                    control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                    action_taken="CONTROLLER_UNAVAILABLE",
                    reason=self._last_error or "Omada controller unreachable",
                    telemetry=tel,
                )

            pcfg = self.path_configs[path_id]
            policy_id_cfg = str(pcfg.get("omada_policy_routing_id") or "").strip()
            policy_name_cfg = str(pcfg.get("omada_policy_routing_name") or "").strip()

            # If explicit Omada Policy Routing rule is mapped and write mode is enabled, enforce & verify it
            if (policy_id_cfg or policy_name_cfg) and not self.read_only:
                target_rule: Optional[Dict[str, Any]] = None
                other_rules: List[Dict[str, Any]] = []
                for rule in self._policy_rules_cache:
                    rid = str(rule.get("id") or rule.get("policyRoutingId") or "").strip()
                    rname = str(rule.get("name") or "").strip()
                    if (policy_id_cfg and rid == policy_id_cfg) or (
                        policy_name_cfg and rname.lower() == policy_name_cfg.lower()
                    ):
                        target_rule = rule
                    else:
                        other_rules.append(rule)

                if target_rule is None:
                    return SDNControlDecision(
                        requested_path_id=path_id,
                        executed=False,
                        verified=False,
                        control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                        action_taken="FAILED_UNVERIFIED",
                        reason=f"Configured Omada policy routing rule not found for {path_id}",
                        telemetry=tel,
                    )

                try:
                    currently_enabled = bool(target_rule.get("status", target_rule.get("enable", False)))
                    if force_verify or not currently_enabled:
                        self._update_policy_rule_status(target_rule, enable=True)
                    if self.mutually_exclusive_policies:
                        for other_id, other_cfg in self.path_configs.items():
                            if other_id == path_id:
                                continue
                            o_rid = str(other_cfg.get("omada_policy_routing_id") or "").strip()
                            o_name = str(other_cfg.get("omada_policy_routing_name") or "").strip()
                            for r in other_rules:
                                rr_id = str(r.get("id") or r.get("policyRoutingId") or "").strip()
                                rr_name = str(r.get("name") or "").strip()
                                if (o_rid and rr_id == o_rid) or (o_name and rr_name.lower() == o_name.lower()):
                                    if bool(r.get("status", r.get("enable", False))):
                                        self._update_policy_rule_status(r, enable=False)

                    # Read-back verification
                    self.refresh_telemetry(force=True)
                    verified_tel = self.get_path_telemetry(path_id)
                    if verified_tel.verified and verified_tel.policy_routing_enabled is True:
                        self._active_path = path_id
                        return SDNControlDecision(
                            requested_path_id=path_id,
                            executed=True,
                            verified=True,
                            control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                            action_taken="ENABLED_POLICY_ROUTING",
                            reason=f"Omada policy routing enabled & verified for {path_id}",
                            policy_rule_id=verified_tel.policy_routing_id,
                            telemetry=verified_tel,
                        )
                    return SDNControlDecision(
                        requested_path_id=path_id,
                        executed=True,
                        verified=False,
                        control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                        action_taken="FAILED_UNVERIFIED",
                        reason=f"Policy routing write did not verify active on Omada for {path_id}",
                        policy_rule_id=verified_tel.policy_routing_id,
                        telemetry=verified_tel,
                    )
                except Exception as exc:
                    return SDNControlDecision(
                        requested_path_id=path_id,
                        executed=False,
                        verified=False,
                        control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                        action_taken="FAILED_UNVERIFIED",
                        reason=f"Failed updating Omada policy routing: {exc}",
                        telemetry=tel,
                    )

            # Topology-verified physical paths (no policy rewrite needed; verify Omada link & client)
            if tel.verified and tel.link_up is not False:
                self._active_path = path_id
                return SDNControlDecision(
                    requested_path_id=path_id,
                    executed=True,
                    verified=True,
                    control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                    action_taken="VERIFIED_ACTIVE_PATH",
                    reason=f"Omada verified physical link/client active on {path_id}",
                    telemetry=tel,
                )

            return SDNControlDecision(
                requested_path_id=path_id,
                executed=False,
                verified=False,
                control_latency_ms=round((time.perf_counter() - start) * 1000.0, 3),
                action_taken="FAILED_UNVERIFIED",
                reason=f"Omada could not verify {path_id} (status={tel.status}, link_up={tel.link_up})",
                telemetry=tel,
            )
