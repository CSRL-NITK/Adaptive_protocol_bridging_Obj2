"""
Evaluation Script for Objective 2: DDQN Adaptive Protocol Bridging, Omada SDN
Multi-Path Control, Bounded Recovery, and Matched Baselines / Ablations.

Runs deterministic evaluation (epsilon = 0.0) for DDQN checkpoints or runs the
matched deterministic Rule-Based baseline (--controller-mode rule_based), while
recording separated decision/SDN/transport latencies and RQ1-RQ3 metrics.
"""

import argparse
import json
import math
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import torch

# Ensure local modules are importable
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

from ddqn_agent import DDQNAgent
from ddqn_env import Objective2DeliveryEnv
from protocol_registry import RECOVERY_ACTION_NAMES
from rule_based_fallback import RuleBasedFallbackController


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _stats(values: List[float]) -> Dict[str, float]:
    if not values:
        return {"mean": 0.0, "p95": 0.0}
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(0.95 * len(ordered)) - 1))
    return {
        "mean": round(sum(ordered) / len(ordered), 3),
        "p95": round(ordered[idx], 3),
    }


def parse_args():
    parser = argparse.ArgumentParser(
        description="Evaluate Objective 2 DDQN Policy or Matched Rule-Based Baseline"
    )
    parser.add_argument(
        "--checkpoint",
        type=str,
        default="checkpoints/ddqn_model_final.pth",
        help="Path to trained model checkpoint (required when --controller-mode ddqn)",
    )
    parser.add_argument(
        "--episodes",
        "--max-episodes",
        type=int,
        default=20,
        dest="episodes",
        help="Total evaluation episodes to execute (default: 20)",
    )
    parser.add_argument(
        "--kafka-bootstrap",
        type=str,
        default="192.168.0.21:9092",
        help="Kafka bootstrap server. Use 'none' for offline/synthetic mode.",
    )
    parser.add_argument(
        "--kafka-topic",
        type=str,
        default="city.telemetry.semantic",
        help="Kafka ingress topic (default: city.telemetry.semantic)",
    )
    parser.add_argument(
        "--kafka-offset-reset",
        type=str,
        default="latest",
        choices=["latest", "earliest"],
        help="Kafka auto offset reset (default: latest)",
    )
    parser.add_argument(
        "--kafka-group-id",
        type=str,
        default=None,
        help="Kafka consumer group ID (default: auto-generated per run)",
    )
    parser.add_argument(
        "--sdn-config",
        type=str,
        default=None,
        help="Optional path to sdn_config.json",
    )
    parser.add_argument(
        "--action-mode",
        type=str,
        default="recovery15",
        choices=["recovery15", "multipath10"],
        help="Action space mode matching trained checkpoint (default: recovery15)",
    )
    parser.add_argument(
        "--controller-mode",
        type=str,
        default="ddqn",
        choices=["ddqn", "rule_based"],
        help="Evaluate 'ddqn' checkpoint or matched 'rule_based' baseline",
    )
    parser.add_argument(
        "--disable-sdn",
        action="store_true",
        help="Ablation: disable Omada SDN controller integration",
    )
    parser.add_argument(
        "--disable-receipt-features",
        action="store_true",
        help="RQ2 ablation: zero out receipt & uncertainty features",
    )
    parser.add_argument(
        "--disable-feasibility-mask",
        action="store_true",
        help="RQ3 ablation: disable action feasibility masking",
    )
    parser.add_argument(
        "--legacy-24-features",
        action="store_true",
        help="Evaluate legacy 24-feature checkpoint",
    )
    parser.add_argument(
        "--allow-synthetic",
        action="store_true",
        help="Explicitly allow synthetic telemetry fallback when Kafka has no records",
    )
    parser.add_argument(
        "--hidden-dim",
        type=int,
        default=128,
        help="Hidden dimension of Dueling Q-Network (default: 128)",
    )
    parser.add_argument(
        "--log-dir",
        type=str,
        default="logs",
        help="Directory to write structured evaluation JSONL logs (default: logs)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducibility (default: 42)",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    # Set seeds
    random.seed(args.seed)
    torch.manual_seed(args.seed)

    kafka_bootstrap = (
        None if args.kafka_bootstrap.lower() in ("none", "", "null") else args.kafka_bootstrap
    )
    if kafka_bootstrap is None and not args.allow_synthetic:
        print(
            "[ERROR] Real-data evaluation requires a live --kafka-bootstrap server "
            "(pass --allow-synthetic explicitly only for offline synthetic debugging)."
        )
        sys.exit(1)

    checkpoint_file = Path(args.checkpoint)
    if args.controller_mode == "ddqn" and not checkpoint_file.exists():
        print(f"[ERROR] Checkpoint file does not exist: {checkpoint_file}")
        sys.exit(1)

    log_dir = Path(args.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    eval_log_path = log_dir / f"eval_{args.controller_mode}_{args.action_mode}.jsonl"

    # 1. Initialize Environment
    env = Objective2DeliveryEnv(
        sdn_config_path=args.sdn_config,
        kafka_bootstrap=kafka_bootstrap,
        kafka_topic=args.kafka_topic,
        kafka_group_id=args.kafka_group_id,
        kafka_auto_offset_reset=args.kafka_offset_reset,
        action_mode=args.action_mode,
        include_sdn_recovery_features=not args.legacy_24_features,
        disable_receipt_features=args.disable_receipt_features,
        disable_feasibility_mask=args.disable_feasibility_mask,
        disable_sdn=args.disable_sdn,
        allow_synthetic_fallback=args.allow_synthetic,
        strict_live=not args.allow_synthetic,
    )

    sdn_status = (
        "DISABLED (--disable-sdn)"
        if args.disable_sdn or env.sdn_controller is None
        else (
            f"CONFIGURED ({getattr(env.sdn_controller, 'controller_url', 'custom')})"
            if getattr(env.sdn_controller, "is_configured", False)
            else "NOT CONFIGURED (set OMADA_URL & credentials in env or sdn_config.json)"
        )
    )

    p1 = env.path_hosts.get("PATH1", {})
    p2 = env.path_hosts.get("PATH2", {})

    print("=" * 95)
    print("OBJECTIVE 2: EVALUATION (PURE EXPLOITATION / MATCHED BASELINE)")
    print("=" * 95)
    print(f"Timestamp        : {utc_now()}")
    print(f"Controller Mode  : {args.controller_mode}")
    print(f"Model Checkpoint : {checkpoint_file if args.controller_mode == 'ddqn' else 'N/A (rule_based)'}")
    print(f"Kafka Bootstrap  : {kafka_bootstrap}")
    print(f"Kafka Topic      : {args.kafka_topic if kafka_bootstrap else 'N/A'}")
    print(f"Omada SDN Status : {sdn_status}")
    print(f"Eval Episodes    : {args.episodes}")
    print(f"Action Space     : {args.action_mode} ({env.action_dim} actions) | State Dim: {env.state_dim}")
    print(
        f"Ablation Flags   : sdn_off={args.disable_sdn}, no_receipt={args.disable_receipt_features}, "
        f"no_mask={args.disable_feasibility_mask}, legacy24={args.legacy_24_features}"
    )
    print(f"Physical Paths   : PATH1 -> {p1.get('host')}:{p1.get('port')}")
    print(f"                   PATH2 -> {p2.get('host')}:{p2.get('port')}")
    print("=" * 95)
    print(f"[Env] State Dim: {env.state_dim} | Action Dim: {env.action_dim}")

    # 2. Initialize Policy Controller
    fallback_controller = RuleBasedFallbackController(feasibility_filter=env.feasibility_filter)
    agent: Optional[DDQNAgent] = None
    if args.controller_mode == "ddqn":
        agent = DDQNAgent(
            state_dim=env.state_dim,
            action_dim=env.action_dim,
            hidden_dim=args.hidden_dim,
            dueling=True,
            epsilon_start=0.0,
            epsilon_min=0.0,
            epsilon_decay=1.0,
        )
        agent.load_checkpoint(str(checkpoint_file))
        agent.epsilon = 0.0
        agent.online_net.eval()
        print(f"[Agent] Loaded weights successfully from {checkpoint_file}. Epsilon set to 0.0.\n")

    # Tracking metrics
    success_count = 0
    on_time_count = 0
    duplicate_count = 0
    sdn_verified_steps = 0
    fallback_invocations = 0
    cumulative_rewards: List[float] = []
    decision_latencies: List[float] = []
    sdn_latencies: List[float] = []
    transport_latencies: List[float] = []
    e2e_latencies: List[float] = []
    path_distribution: Dict[str, int] = {}
    protocol_distribution: Dict[str, int] = {}
    action_kind_distribution: Dict[str, int] = {}

    print("-" * 116)
    print(
        f"{'Ep':>4} | {'Domain':<11} | {'Action Chosen':<18} | {'Path':<6} | {'Status':<8} | "
        f"{'Dec(ms)':>7} | {'SDN(ms)':>7} | {'Tx(ms)':>7} | {'Reward':>8} | {'Steps':>5}"
    )
    print("-" * 116)

    for episode in range(1, args.episodes + 1):
        obs, info = env.reset(seed=args.seed + episode)
        fallback_controller.reset_episode()
        done = False
        ep_reward = 0.0
        ep_steps = 0
        ep_dec_ms: List[float] = []
        ep_sdn_ms = 0.0
        ep_tx_ms = 0.0
        ep_duplicates = 0
        ep_sdn_verified = False
        last_step_info: Dict[str, Any] = {}
        action = 0

        domain = info.get("domain", "default")
        qos = info.get("qos", {})
        deadline_ms = float(qos.get("deadline_ms", 2000))

        while not done:
            mask = info.get("action_mask")
            t_dec0 = time.perf_counter()
            if args.controller_mode == "rule_based" or agent is None:
                action = fallback_controller.select_action(
                    obs=obs,
                    action_mask=mask or [1] * env.action_dim,
                    env_state=env.current_state_dict,
                    attempt_count=env.attempt_count,
                    last_path_id=env.last_path_id,
                    receipt_status=env.last_receipt_status,
                )
            else:
                try:
                    action = agent.select_action(obs, action_mask=mask, deterministic=True)
                except Exception as exc:
                    print(f"[Fallback] DDQN inference failed on ep {episode}: {exc}; using rule-based fallback")
                    action = fallback_controller.select_action(
                        obs=obs,
                        action_mask=mask or [1] * env.action_dim,
                        env_state=env.current_state_dict,
                        attempt_count=env.attempt_count,
                        last_path_id=env.last_path_id,
                        receipt_status=env.last_receipt_status,
                    )
                    fallback_invocations += 1
            dec_ms = (time.perf_counter() - t_dec0) * 1000.0
            ep_dec_ms.append(dec_ms)
            decision_latencies.append(dec_ms)

            next_obs, reward, terminated, truncated, step_info = env.step(action)
            done = terminated or truncated

            ep_steps += 1
            ep_reward += reward
            last_step_info = step_info

            action_kind = step_info.get("action_kind", "OPTION")
            action_kind_distribution[action_kind] = action_kind_distribution.get(action_kind, 0) + 1

            proto = step_info.get("protocol") or action_kind
            path = step_info.get("path_id", "NONE")
            path_distribution[path] = path_distribution.get(path, 0) + 1
            protocol_distribution[proto] = protocol_distribution.get(proto, 0) + 1

            sdn_ms = float(step_info.get("sdn_control_time_ms", 0.0) or 0.0)
            tx_ms = float(step_info.get("transport_delivery_ms", 0.0) or 0.0)
            ep_sdn_ms += sdn_ms
            ep_tx_ms += tx_ms
            if sdn_ms > 0:
                sdn_latencies.append(sdn_ms)
            if tx_ms > 0:
                transport_latencies.append(tx_ms)
            if step_info.get("sdn_verified"):
                sdn_verified_steps += 1
                ep_sdn_verified = True
            if step_info.get("duplicate_effect"):
                duplicate_count += 1
                ep_duplicates += 1

            obs = next_obs
            info = step_info

        is_success = bool(last_step_info.get("success", False))
        e2e_ms = float(last_step_info.get("end_to_end_latency_ms", 0.0) or 0.0)
        on_time = is_success and (e2e_ms <= deadline_ms)
        if is_success:
            success_count += 1
            e2e_latencies.append(e2e_ms)
        if on_time:
            on_time_count += 1
        cumulative_rewards.append(ep_reward)

        default_label = (
            RECOVERY_ACTION_NAMES[action]
            if args.action_mode == "recovery15" and action < len(RECOVERY_ACTION_NAMES)
            else f"A_{action}"
        )
        action_label = last_step_info.get("action_label", default_label)
        chosen_path = last_step_info.get("path_id", "-")
        status_str = "SUCCESS" if is_success else "FAILED"
        mean_dec = sum(ep_dec_ms) / len(ep_dec_ms) if ep_dec_ms else 0.0
        tx_str = f"{ep_tx_ms:.1f}" if ep_tx_ms > 0 else "0.0"

        print(
            f"{episode:>4} | {domain:<11} | {action_label:<18} | {chosen_path:<6} | {status_str:<8} | "
            f"{mean_dec:>7.2f} | {ep_sdn_ms:>7.1f} | {tx_str:>7} | {ep_reward:>8.2f} | {ep_steps:>5}"
        )

        record = {
            "episode": episode,
            "timestamp": utc_now(),
            "controller_mode": args.controller_mode,
            "action_mode": args.action_mode,
            "domain": domain,
            "message_id": last_step_info.get("result", {}).get("message_id"),
            "action": action,
            "action_label": action_label,
            "action_kind": last_step_info.get("action_kind"),
            "protocol": last_step_info.get("protocol"),
            "path_id": chosen_path,
            "success": is_success,
            "on_time_success": on_time,
            "deadline_ms": deadline_ms,
            "decision_time_ms": round(mean_dec, 3),
            "sdn_control_time_ms": round(ep_sdn_ms, 3),
            "transport_delivery_ms": round(ep_tx_ms, 3),
            "end_to_end_latency_ms": round(e2e_ms, 3),
            "sdn_verified": ep_sdn_verified,
            "duplicates": ep_duplicates,
            "reward": round(ep_reward, 3),
            "steps": ep_steps,
        }
        with open(eval_log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")

    # Evaluation Summary
    eval_success_rate = (success_count / args.episodes) * 100.0
    on_time_rate = (on_time_count / args.episodes) * 100.0
    mean_reward = sum(cumulative_rewards) / len(cumulative_rewards) if cumulative_rewards else 0.0
    dec_s = _stats(decision_latencies)
    sdn_s = _stats(sdn_latencies)
    tx_s = _stats(transport_latencies)
    e2e_s = _stats(e2e_latencies)

    print("=" * 95)
    print("EVALUATION RUN COMPLETE")
    print("=" * 95)
    print(f"Controller Mode    : {args.controller_mode}")
    print(f"Total Episodes     : {args.episodes}")
    print(f"Success Rate       : {eval_success_rate:.1f}% ({success_count}/{args.episodes})")
    print(f"On-Time Rate       : {on_time_rate:.1f}% ({on_time_count}/{args.episodes})")
    print(f"Duplicates         : {duplicate_count} ({(duplicate_count / args.episodes) * 100.0:.1f}%)")
    print(f"Decision Latency   : mean={dec_s['mean']}ms | p95={dec_s['p95']}ms")
    print(f"SDN Control Latency: mean={sdn_s['mean']}ms | p95={sdn_s['p95']}ms")
    print(f"Transport Latency  : mean={tx_s['mean']}ms | p95={tx_s['p95']}ms")
    print(f"End-to-End Latency : mean={e2e_s['mean']}ms | p95={e2e_s['p95']}ms")
    print(f"Mean Reward        : {mean_reward:.3f}")
    print(f"SDN Verified Steps : {sdn_verified_steps} | Fallbacks: {fallback_invocations}")
    print(f"Action Kinds       : {action_kind_distribution}")
    print(f"Path Selection     : {path_distribution}")
    print(f"Protocol Selection : {protocol_distribution}")
    print(f"Eval Metrics Log   : {eval_log_path}")
    print("=" * 95)


if __name__ == "__main__":
    main()
