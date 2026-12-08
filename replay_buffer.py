"""
Experience Replay Buffer for Objective 2 DDQN Reinforcement Learning
Stores transitions (s_t, a_t, r_t, s_{t+1}, done, action_mask) with FIFO circular eviction
and uniform random mini-batch sampling to break temporal correlation from Kafka streams.
"""

import os
import json
import random
from dataclasses import dataclass, asdict
from typing import List, Dict, Any, Optional, Tuple
from collections import deque


@dataclass
class Transition:
    state: List[float]               # 24-dimensional state vector s_t (Phase 2a)
    action: int                      # Protocol/path action index a_t (0-9)
    reward: float                    # Scalar reward R_t
    next_state: List[float]          # 24-dimensional next state vector s_{t+1}
    done: bool                       # Episode termination flag
    action_mask: Optional[List[int]] = None       # Binary mask at s_t (or legacy next_mask)
    next_action_mask: Optional[List[int]] = None  # Binary feasibility mask at s_{t+1}


class ReplayBuffer:
    """
    Fixed-capacity circular replay buffer for Double Deep Q-Networks.
    Supports action feasibility masks for safe RL exploration.
    """

    def __init__(self, capacity: int = 50000, expected_state_dim: Optional[int] = None):
        if capacity <= 0:
            raise ValueError(f"Capacity must be positive, got {capacity}")
        self.capacity = capacity
        self.expected_state_dim = expected_state_dim
        self.buffer: deque[Transition] = deque(maxlen=capacity)

    def push(
        self,
        state: List[float],
        action: int,
        reward: float,
        next_state: List[float],
        done: bool,
        action_mask: Optional[List[int]] = None,
        next_action_mask: Optional[List[int]] = None,
    ) -> None:
        """
        Appends a transition to the circular buffer.
        Evicts the oldest experience if buffer has reached capacity.
        """
        if self.expected_state_dim is not None:
            if len(state) != self.expected_state_dim or len(next_state) != self.expected_state_dim:
                raise ValueError(
                    f"State vectors must have {self.expected_state_dim} dimensions. "
                    f"Got state={len(state)}, next_state={len(next_state)}"
                )
        else:
            allowed_dims = (22, 24, 38, 40)
            if (
                len(state) not in allowed_dims
                or len(next_state) not in allowed_dims
                or len(state) != len(next_state)
            ):
                raise ValueError(
                    f"State vectors must match and have dimension in {allowed_dims}. "
                    f"Got state={len(state)}, next_state={len(next_state)}"
                )

        transition = Transition(
            state=list(state),
            action=int(action),
            reward=float(reward),
            next_state=list(next_state),
            done=bool(done),
            action_mask=list(action_mask) if action_mask is not None else None,
            next_action_mask=list(next_action_mask) if next_action_mask is not None else None,
        )
        self.buffer.append(transition)

    def sample(self, batch_size: int) -> Dict[str, Any]:
        """
        Randomly samples a mini-batch of transitions.
        Returns a dictionary of lists ready for conversion into tensors.
        """
        if len(self.buffer) < batch_size:
            raise ValueError(
                f"Cannot sample {batch_size} items from buffer containing only {len(self.buffer)} items."
            )

        batch = random.sample(self.buffer, batch_size)

        states = [t.state for t in batch]
        actions = [t.action for t in batch]
        rewards = [t.reward for t in batch]
        next_states = [t.next_state for t in batch]
        dones = [t.done for t in batch]
        action_masks = [t.action_mask for t in batch]
        next_action_masks = [
            t.next_action_mask if t.next_action_mask is not None else t.action_mask
            for t in batch
        ]

        return {
            "states": states,
            "actions": actions,
            "rewards": rewards,
            "next_states": next_states,
            "dones": dones,
            "action_masks": action_masks,
            "next_action_masks": next_action_masks,
        }

    def can_sample(self, batch_size: int) -> bool:
        """Checks if the buffer has enough transitions for a training batch."""
        return len(self.buffer) >= batch_size

    def __len__(self) -> int:
        """Returns the current number of experiences stored in the buffer."""
        return len(self.buffer)

    def clear(self) -> None:
        """Empties the buffer."""
        self.buffer.clear()

    def get_statistics(self) -> Dict[str, Any]:
        """Computes summary statistics of the experiences in the buffer."""
        if not self.buffer:
            return {
                "size": 0,
                "capacity": self.capacity,
                "full_pct": 0.0,
                "mean_reward": 0.0,
                "done_count": 0,
                "action_counts": {}
            }

        rewards = [t.reward for t in self.buffer]
        actions = [t.action for t in self.buffer]
        action_counts = {}
        for a in actions:
            action_counts[a] = action_counts.get(a, 0) + 1

        return {
            "size": len(self.buffer),
            "capacity": self.capacity,
            "full_pct": round((len(self.buffer) / self.capacity) * 100, 2),
            "mean_reward": round(sum(rewards) / len(rewards), 4),
            "min_reward": round(min(rewards), 4),
            "max_reward": round(max(rewards), 4),
            "done_count": sum(1 for t in self.buffer if t.done),
            "action_counts": action_counts
        }

    def save_to_jsonl(self, filepath: str) -> int:
        """
        Saves all stored transitions to a JSONL file for offline auditing or replay.
        """
        os.makedirs(os.path.dirname(os.path.abspath(filepath)), exist_ok=True)
        count = 0
        with open(filepath, "w", encoding="utf-8") as f:
            for t in self.buffer:
                f.write(json.dumps(asdict(t)) + "\n")
                count += 1
        return count

    def load_from_jsonl(self, filepath: str) -> int:
        """
        Loads transitions from a JSONL file into the buffer up to remaining capacity.
        """
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"File not found: {filepath}")

        count = 0
        with open(filepath, "r", encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                d = json.loads(line)
                self.push(
                    state=d["state"],
                    action=d["action"],
                    reward=d["reward"],
                    next_state=d["next_state"],
                    done=d["done"],
                    action_mask=d.get("action_mask"),
                    next_action_mask=d.get("next_action_mask"),
                )
                count += 1
        return count

