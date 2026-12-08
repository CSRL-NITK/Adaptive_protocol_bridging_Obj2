"""
Production DDQN Training Pipeline for Objective 2: Adaptive Protocol Bridging,
Omada SDN Multi-Path Selection, and Bounded Recovery under QoS Guarantees.

Supports:
  - 40-feature evidence-aware state encoder & 15-action recovery space (default)
  - Legacy 24-feature / 10-action mode for backward compatibility (--legacy-24-features --action-mode multipath10)
  - TP-Link Omada SDN Controller telemetry and verified path switching (--sdn-config)
  - Matched rule-based baseline & runtime safety fallback (--controller-mode rule_based)
  - RQ2 / RQ3 / SDN ablations (--disable-receipt-features, --disable-feasibility-mask, --disable-sdn)
"""

import argparse
import json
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
from replay_buffer import ReplayBuffer
from rule_based_fallback import RuleBasedFallbackController


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _mean(values: List[float]) -> float:
    return round(sum(values) / len(values), 3) if values else 0.0


def parse_args():
    parser = argparse.ArgumentParser(
        description="DDQN Multi-Path & Bounded Recovery Training for Adaptive IoT Protocol Bridging"
    )
    parser.add_argument(
        "--kafka-bootstrap",
        type=str,
        default="192.168.0.21:9092",
        help="Kafka bootstrap server (e.g. 192.168.0.21:9092). Use 'none' for offline/synthetic mode.",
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
        help="Kafka auto offset reset: 'latest' for live traffic, 'earliest' for replay (default: latest)",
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
        help="Optional path to sdn_config.json (overrides default repo sdn_config.json)",
    )
    parser.add_argument(
        "--action-mode",
        type=str,
        default="recovery15",
        choices=["recovery15", "multipath10"],
        help="Action space: 'recovery15' (15 recovery+SDN actions) or 'multipath10' (default: recovery15)",
    )
    parser.add_argument(
        "--controller-mode",
        type=str,
        default="ddqn",
        choices=["ddqn", "rule_based"],
        help="Decision controller: 'ddqn' (with rule-based safety fallback) or 'rule_based' baseline",
    )
    parser.add_argument(
        "--disable-sdn",
        action="store_true",
        help="Ablation: disable Omada SDN controller telemetry and SDN reroute actions",
    )
    parser.add_argument(
        "--disable-receipt-features",
        action="store_true",
        help="RQ2 ablation: zero out receipt & uncertainty evidence features (indices 31..39)",
    )
    parser.add_argument(
        "--disable-feasibility-mask",
        action="store_true",
        help="RQ3 ablation: expose unmasked action space to the policy",
    )
    parser.add_argument(
        "--legacy-24-features",
        action="store_true",
        help="Use legacy 24-feature observation vector instead of 40-feature representation",
    )
    parser.add_argument(
        "--allow-synthetic",
        action="store_true",
        help="Explicitly allow synthetic telemetry generation when Kafka yields no records",
    )
    parser.add_argument(
        "--max-episodes",
        "--episodes",
        type=int,
        default=100,
        dest="max_episodes",
        help="Total number of delivery episodes to run (default: 100)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=32,
        help="Mini-batch size for DDQN replay updates (default: 32)",
    )
    parser.add_argument(
        "--warmup-steps",
        type=int,
        default=20,
        help="Warmup experience steps before starting gradient descent (default: 20)",
    )
    parser.add_argument(
        "--hidden-dim",
        type=int,
        default=128,
        help="Hidden dimension of Dueling Q-Network (default: 128)",
    )
    parser.add_argument(
        "--lr",
        type=float,
        default=5e-4,
        help="Adam learning rate (default: 5e-4)",
    )
    parser.add_argument(
        "--gamma",
        type=float,
        default=0.95,
        help="Discount factor gamma (default: 0.95)",
    )
    parser.add_argument(
        "--epsilon-start",
        type=float,
        default=1.0,
        help="Initial exploration rate (default: 1.0)",
    )
    parser.add_argument(
        "--epsilon-min",
        "--epsilon-end",
        type=float,
        default=0.05,
        dest="epsilon_min",
        help="Minimum exploration rate (default: 0.05)",
    )
    parser.add_argument(
        "--epsilon-decay",
        type=float,
        default=0.985,
        help="Per-update exploration decay multiplier (default: 0.985)",
    )
    parser.add_argument(
        "--checkpoint",
        type=str,
        default=None,
        help="Path to an existing checkpoint to load before starting",
    )
    parser.add_argument(
        "--eval-mode",
        action="store_true",
        help="Run in evaluation mode (epsilon=0.0, deterministic actions)",
    )
    parser.add_argument(
        "--checkpoint-dir",
        type=str,
        default="checkpoints",
        help="Directory to save model checkpoints (default: checkpoints)",
    )
    parser.add_argument(
        "--save-interval",
        type=int,
        default=25,
        help="Save checkpoint every N episodes (default: 25)",
    )
    parser.add_argument(
        "--log-dir",
        type=str,
        default="logs",
        help="Directory to save JSONL training metrics (default: logs)",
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

    # Set random seeds
    random.seed(args.seed)
    torch.manual_seed(args.seed)

    kafka_bootstrap = (
        None if args.kafka_bootstrap.lower() in ("none", "", "null") else args.kafka_bootstrap
    )
    if kafka_bootstrap is None and not args.allow_synthetic:
        print(
            "[ERROR] Real-data training requires a live --kafka-bootstrap server "
            "(pass --allow-synthetic explicitly only for offline synthetic debugging)."
        )
        sys.exit(1)

    # Create output directories
    log_dir = Path(args.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    metrics_filename = (
        "ddqn_training_metrics.jsonl"
        if args.controller_mode == "ddqn"
        else "rule_based_training_metrics.jsonl"
    )
    metrics_path = log_dir / metrics_filename

    checkpoint_dir = Path(args.checkpoint_dir)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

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

    print("=" * 95)
    print("OBJECTIVE 2: DDQN ADAPTIVE PROTOCOL BRIDGING, OMADA SDN & BOUNDED RECOVERY")
    print("=" * 95)
    print(f"Timestamp        : {utc_now()}")
    print(f"Controller Mode  : {args.controller_mode}")
    print(f"Kafka Bootstrap  : {kafka_bootstrap}")
    print(f"Kafka Topic      : {args.kafka_topic if kafka_bootstrap else 'N/A (Offline/Synthetic)'}")
    print(f"Omada SDN Status : {sdn_status}")
    print(f"Total Episodes   : {args.max_episodes}")
    print(f"Action Space     : {args.action_mode} ({env.action_dim} actions) | State Dim: {env.state_dim}")
    print(
        f"Ablation Flags   : sdn_off={args.disable_sdn}, no_receipt={args.disable_receipt_features}, "
        f"no_mask={args.disable_feasibility_mask}, legacy24={args.legacy_24_features}"
    )
    print(f"Batch Size       : {args.batch_size} (warmup: {args.warmup_steps})")
    print(f"Learning Rate    : {args.lr} | Gamma: {args.gamma}")
    print(f"Epsilon Decay    : {args.epsilon_start} -> {args.epsilon_min} (x{args.epsilon_decay})")
    p1 = env.path_hosts.get("PATH1", {})
    p2 = env.path_hosts.get("PATH2", {})
    print(f"Physical Paths   : PATH1 -> {p1.get('host')}:{p1.get('port')}")
    print(f"                   PATH2 -> {p2.get('host')}:{p2.get('port')}")
    print("=" * 95)
    print(f"[Env] State Dim: {env.state_dim} | Action Dim: {env.action_dim}")

    # 2. Initialize Controllers & Replay Buffer
    fallback_controller = RuleBasedFallbackController(feasibility_filter=env.feasibility_filter)
    agent: Optional[DDQNAgent] = None
    if args.controller_mode == "ddqn":
        agent = DDQNAgent(
            state_dim=env.state_dim,
            action_dim=env.action_dim,
            hidden_dim=args.hidden_dim,
            dueling=True,
            lr=args.lr,
            gamma=args.gamma,
            epsilon_start=args.epsilon_start,
            epsilon_min=args.epsilon_min,
            epsilon_decay=args.epsilon_decay,
            batch_size=args.batch_size,
        )

        if args.checkpoint:
            agent.load_checkpoint(args.checkpoint)
            print(f"[Agent] Loaded checkpoint: {args.checkpoint}")

        if args.eval_mode:
            agent.epsilon = 0.0
            agent.epsilon_min = 0.0
            agent.online_net.eval()
            print("[Agent] Eval mode active: epsilon set to 0.0 (deterministic)")

    replay_buffer = ReplayBuffer(capacity=50000, expected_state_dim=env.state_dim)

    # Tracking statistics
    cumulative_rewards: List[float] = []
    success_count = 0
    on_time_count = 0
    total_steps = 0
    duplicate_count = 0
    sdn_verified_steps = 0
    fallback_invocations = 0
    path_distribution: Dict[str, int] = {"PATH1": 0, "PATH2": 0}
    protocol_distribution: Dict[str, int] = {}
    domain_distribution: Dict[str, int] = {}
    action_kind_distribution: Dict[str, int] = {}

    decision_latencies_ms: List[float] = []
    sdn_control_latencies_ms: List[float] = []
    transport_latencies_ms: List[float] = []
    end_to_end_latencies_ms: List[float] = []

    print("\nStarting training loop..." if not args.eval_mode else "\nStarting evaluation loop...")
    print("-" * 122)
    print(
        f"{'Ep':>4} | {'Domain':<11} | {'Action':<18} | {'Path':<6} | {'Status':<8} | "
        f"{'Dec(ms)':>7} | {'SDN(ms)':>7} | {'Tx(ms)':>7} | {'Reward':>8} | {'Loss':>7} | {'Eps':>5}"
    )
    print("-" * 122)

    for episode in range(1, args.max_episodes + 1):
        obs, info = env.reset(seed=args.seed + episode)
        fallback_controller.reset_episode()
        done = False
        ep_reward = 0.0
        ep_steps = 0
        ep_losses: List[float] = []
        ep_decision_ms: List[float] = []
        ep_sdn_ms = 0.0
        ep_transport_ms = 0.0
        ep_duplicates = 0
        ep_sdn_verified = False
        ep_fallback_used = False
        last_step_info: Dict[str, Any] = {}
        action = 0

        domain = info.get("domain", "default")
        qos = info.get("qos", {})
        deadline_ms = float(qos.get("deadline_ms", 2000))
        domain_distribution[domain] = domain_distribution.get(domain, 0) + 1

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
                    action = agent.select_action(
                        obs,
                        action_mask=mask,
                        deterministic=args.eval_mode,
                    )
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
                    ep_fallback_used = True
            decision_time_ms = (time.perf_counter() - t_dec0) * 1000.0
            ep_decision_ms.append(decision_time_ms)
            decision_latencies_ms.append(decision_time_ms)

            next_obs, reward, terminated, truncated, step_info = env.step(action)
            done = terminated or truncated

            total_steps += 1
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
            ep_transport_ms += tx_ms
            if sdn_ms > 0:
                sdn_control_latencies_ms.append(sdn_ms)
            if tx_ms > 0:
                transport_latencies_ms.append(tx_ms)
            if step_info.get("sdn_verified"):
                sdn_verified_steps += 1
                ep_sdn_verified = True
            if step_info.get("duplicate_effect"):
                duplicate_count += 1
                ep_duplicates += 1

            if agent is not None and not args.eval_mode:
                next_mask = step_info.get("action_mask")
                replay_buffer.push(
                    state=obs,
                    action=action,
                    reward=reward,
                    next_state=next_obs,
                    done=done,
                    action_mask=mask,
                    next_action_mask=next_mask,
                )

                if len(replay_buffer) >= args.warmup_steps:
                    loss = agent.update(replay_buffer)
                    if loss is not None:
                        ep_losses.append(loss)

            obs = next_obs
            info = step_info

        is_success = bool(last_step_info.get("success", False))
        e2e_ms = float(last_step_info.get("end_to_end_latency_ms", 0.0) or 0.0)
        on_time = is_success and (e2e_ms <= deadline_ms)
        if is_success:
            success_count += 1
            end_to_end_latencies_ms.append(e2e_ms)
        if on_time:
            on_time_count += 1
        cumulative_rewards.append(ep_reward)

        avg_loss = round(sum(ep_losses) / len(ep_losses), 4) if ep_losses else 0.0
        default_label = (
            RECOVERY_ACTION_NAMES[action]
            if args.action_mode == "recovery15" and action < len(RECOVERY_ACTION_NAMES)
            else f"A_{action}"
        )
        action_label = last_step_info.get("action_label", default_label)
        chosen_path = last_step_info.get("path_id", "-")
        status_str = "SUCCESS" if is_success else "FAILED"
        mean_dec = sum(ep_decision_ms) / len(ep_decision_ms) if ep_decision_ms else 0.0
        tx_str = f"{ep_transport_ms:.1f}" if ep_transport_ms > 0 else "0.0"
        eps_val = agent.epsilon if agent is not None else 0.0

        print(
            f"{episode:>4} | {domain:<11} | {action_label:<18} | {chosen_path:<6} | {status_str:<8} | "
            f"{mean_dec:>7.2f} | {ep_sdn_ms:>7.1f} | {tx_str:>7} | {ep_reward:>8.2f} | {avg_loss:>7.4f} | {eps_val:>5.3f}"
        )

        metric_record = {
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
            "latency_ms": last_step_info.get("latency_ms"),
            "decision_time_ms": round(mean_dec, 3),
            "sdn_control_time_ms": round(ep_sdn_ms, 3),
            "transport_delivery_ms": round(ep_transport_ms, 3),
            "end_to_end_latency_ms": round(e2e_ms, 3),
            "sdn_verified": ep_sdn_verified,
            "duplicates": ep_duplicates,
            "fallback_used": ep_fallback_used,
            "reward": round(ep_reward, 3),
            "steps": ep_steps,
            "loss": avg_loss,
            "epsilon": round(eps_val, 4),
            "buffer_size": len(replay_buffer),
        }
        with open(metrics_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(metric_record) + "\n")

        if agent is not None and not args.eval_mode and episode % args.save_interval == 0:
            ckpt_file = checkpoint_dir / f"ddqn_model_ep{episode}.pth"
            agent.save_checkpoint(str(ckpt_file))
            print(f"  --> Checkpoint saved: {ckpt_file}")

    final_ckpt = checkpoint_dir / "ddqn_model_final.pth"
    if agent is not None and not args.eval_mode:
        agent.save_checkpoint(str(final_ckpt))

    success_rate = (success_count / args.max_episodes) * 100.0
    on_time_rate = (on_time_count / args.max_episodes) * 100.0
    mean_reward = sum(cumulative_rewards) / len(cumulative_rewards) if cumulative_rewards else 0.0

    print("=" * 95)
    print("TRAINING RUN COMPLETE")
    print("=" * 95)
    print(f"Controller Mode    : {args.controller_mode}")
    print(f"Total Episodes     : {args.max_episodes} (Steps: {total_steps})")
    print(f"Success Rate       : {success_rate:.1f}% ({success_count}/{args.max_episodes})")
    print(f"On-Time Rate       : {on_time_rate:.1f}% ({on_time_count}/{args.max_episodes})")
    print(f"Mean Reward        : {mean_reward:.3f}")
    print(f"Duplicates         : {duplicate_count} | Fallback Invocations: {fallback_invocations}")
    print(
        "Mean Latencies     : "
        f"decision={_mean(decision_latencies_ms):.3f}ms | "
        f"sdn={_mean(sdn_control_latencies_ms):.3f}ms | "
        f"transport={_mean(transport_latencies_ms):.3f}ms | "
        f"e2e={_mean(end_to_end_latencies_ms):.3f}ms"
    )
    print(f"SDN Verified Steps : {sdn_verified_steps}")
    print(f"Final Epsilon      : {agent.epsilon:.4f}" if agent is not None else "Final Epsilon      : N/A (rule_based)")
    print(f"Action Kind Breakdown : {action_kind_distribution}")
    print(f"Path Breakdown        : {path_distribution}")
    print(f"Protocol Breakdown    : {protocol_distribution}")
    print(f"Domain Breakdown      : {domain_distribution}")
    print(f"Metrics Log           : {metrics_path}")
    print(f"Final Checkpoint      : {final_ckpt if agent is not None else 'N/A'}")
    print("=" * 95)


if __name__ == "__main__":
    main()
