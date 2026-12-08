"""
Double Deep Q-Network (DDQN) Agent for Objective 2: Adaptive Protocol Bridging,
SDN Multi-Path Control, and Bounded Recovery Decisions.
"""

import os
import random
from typing import List, Optional
import torch
import torch.nn as nn
import torch.optim as optim

from ddqn_network import create_q_network
from replay_buffer import ReplayBuffer


class DDQNAgent:
    """
    Bounded Autonomous DDQN Agent:
      - Online Q-Network (theta) and Polyak-smoothed Target Q-Network (theta^-)
      - Decoupled action selection & target evaluation (van Hasselt et al., 2016)
      - Action-masked epsilon-greedy exploration
      - Smooth L1 (Huber) loss with gradient norm clipping
    """

    def __init__(
        self,
        state_dim: int = 40,
        action_dim: int = 15,
        hidden_dim: int = 128,
        dueling: bool = True,
        lr: float = 5e-4,
        gamma: float = 0.95,
        tau: float = 0.005,
        epsilon_start: float = 1.0,
        epsilon_min: float = 0.05,
        epsilon_decay: float = 0.995,
        batch_size: int = 64,
        device: Optional[str] = None,
    ):
        self.state_dim = state_dim
        self.action_dim = action_dim
        self.hidden_dim = hidden_dim
        self.dueling = dueling
        self.gamma = gamma
        self.tau = tau
        self.epsilon = epsilon_start
        self.epsilon_min = epsilon_min
        self.epsilon_decay = epsilon_decay
        self.batch_size = batch_size

        if device is None:
            self.device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
        else:
            self.device = torch.device(device)

        self.online_net = create_q_network(
            state_dim=state_dim,
            action_dim=action_dim,
            hidden_dim=hidden_dim,
            dueling=dueling,
        ).to(self.device)

        self.target_net = create_q_network(
            state_dim=state_dim,
            action_dim=action_dim,
            hidden_dim=hidden_dim,
            dueling=dueling,
        ).to(self.device)

        self.hard_update_target()
        self.target_net.eval()

        self.optimizer = optim.Adam(self.online_net.parameters(), lr=lr)
        self.criterion = nn.SmoothL1Loss()

        self.total_steps = 0
        self.training_steps = 0

    def select_action(
        self,
        state: List[float],
        action_mask: Optional[List[int]] = None,
        deterministic: bool = False,
    ) -> int:
        """Select action using masked epsilon-greedy or greedy Q evaluation."""
        self.total_steps += 1

        if action_mask is not None:
            feasible_actions = [idx for idx, val in enumerate(action_mask) if val == 1]
            if not feasible_actions:
                feasible_actions = list(range(self.action_dim))
        else:
            feasible_actions = list(range(self.action_dim))

        if not deterministic and (random.random() < self.epsilon):
            return random.choice(feasible_actions)

        self.online_net.eval()
        with torch.no_grad():
            s_tensor = torch.tensor(state, dtype=torch.float32, device=self.device).unsqueeze(0)
            if action_mask is not None:
                mask_tensor = torch.tensor(action_mask, dtype=torch.float32, device=self.device).unsqueeze(0)
            else:
                mask_tensor = None

            q_values = self.online_net(s_tensor, action_mask=mask_tensor)
            action = int(torch.argmax(q_values, dim=-1).item())

        return action

    def update(self, replay_buffer: ReplayBuffer) -> Optional[float]:
        """Perform one Double DQN gradient step over a mini-batch from replay_buffer."""
        if not replay_buffer.can_sample(self.batch_size):
            return None

        self.online_net.train()
        batch = replay_buffer.sample(self.batch_size)

        states = torch.tensor(batch["states"], dtype=torch.float32, device=self.device)
        actions = torch.tensor(batch["actions"], dtype=torch.int64, device=self.device).unsqueeze(1)
        rewards = torch.tensor(batch["rewards"], dtype=torch.float32, device=self.device).unsqueeze(1)
        next_states = torch.tensor(batch["next_states"], dtype=torch.float32, device=self.device)
        dones = torch.tensor(batch["dones"], dtype=torch.float32, device=self.device).unsqueeze(1)

        mask_list = batch.get("next_action_masks", batch["action_masks"])
        has_masks = all(m is not None for m in mask_list)
        if has_masks:
            next_masks = torch.tensor(mask_list, dtype=torch.float32, device=self.device)
        else:
            next_masks = None

        current_q_all = self.online_net(states)
        current_q = current_q_all.gather(1, actions)

        with torch.no_grad():
            next_q_online = self.online_net(next_states, action_mask=next_masks)
            next_actions = torch.argmax(next_q_online, dim=1, keepdim=True)

            next_q_target_all = self.target_net(next_states)
            next_q_target = next_q_target_all.gather(1, next_actions)
            target_q = rewards + (1.0 - dones) * self.gamma * next_q_target

        loss = self.criterion(current_q, target_q)

        self.optimizer.zero_grad()
        loss.backward()
        nn.utils.clip_grad_norm_(self.online_net.parameters(), max_norm=10.0)
        self.optimizer.step()

        self.soft_update_target()
        self.decay_epsilon()

        self.training_steps += 1
        return float(loss.item())

    def soft_update_target(self) -> None:
        for target_param, online_param in zip(self.target_net.parameters(), self.online_net.parameters()):
            target_param.data.copy_(
                self.tau * online_param.data + (1.0 - self.tau) * target_param.data
            )

    def hard_update_target(self) -> None:
        self.target_net.load_state_dict(self.online_net.state_dict())

    def decay_epsilon(self) -> None:
        self.epsilon = max(self.epsilon_min, self.epsilon * self.epsilon_decay)

    def save_checkpoint(self, filepath: str) -> None:
        os.makedirs(os.path.dirname(os.path.abspath(filepath)), exist_ok=True)
        checkpoint = {
            "state_dim": self.state_dim,
            "action_dim": self.action_dim,
            "hidden_dim": self.hidden_dim,
            "dueling": self.dueling,
            "online_net_state_dict": self.online_net.state_dict(),
            "target_net_state_dict": self.target_net.state_dict(),
            "optimizer_state_dict": self.optimizer.state_dict(),
            "epsilon": self.epsilon,
            "total_steps": self.total_steps,
            "training_steps": self.training_steps,
        }
        torch.save(checkpoint, filepath)

    def load_checkpoint(self, filepath: str) -> None:
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Checkpoint not found: {filepath}")
        checkpoint = torch.load(filepath, map_location=self.device)
        ckpt_sdim = checkpoint.get("state_dim")
        ckpt_adim = checkpoint.get("action_dim")
        if ckpt_sdim is not None and int(ckpt_sdim) != self.state_dim:
            raise ValueError(
                f"Checkpoint state_dim={ckpt_sdim} does not match agent state_dim={self.state_dim}"
            )
        if ckpt_adim is not None and int(ckpt_adim) != self.action_dim:
            raise ValueError(
                f"Checkpoint action_dim={ckpt_adim} does not match agent action_dim={self.action_dim}"
            )
        self.online_net.load_state_dict(checkpoint["online_net_state_dict"])
        self.target_net.load_state_dict(checkpoint["target_net_state_dict"])
        self.optimizer.load_state_dict(checkpoint["optimizer_state_dict"])
        self.epsilon = checkpoint.get("epsilon", self.epsilon_min)
        self.total_steps = checkpoint.get("total_steps", 0)
        self.training_steps = checkpoint.get("training_steps", 0)
