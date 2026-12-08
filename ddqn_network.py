"""
Deep Q-Network Architectures for Objective 2: Adaptive Protocol Bridging & SDN Recovery
Implements:
  1. DuelingQNetwork: Decouples State-Value V(s) from Advantage A(s, a).
  2. StandardQNetwork: Standard MLP baseline.
  3. Action Masking: Enforces physical & safety constraints (-1e9 for infeasible actions).

Default dimensions (Phase 2b Expanded Recovery + Omada SDN):
  state_dim  = 40 (24 base/path-RTT + 7 Omada SDN + 9 receipt/uncertainty features)
  action_dim = 15 (10 protocol×path options + WAIT + RETRY + REROUTE_P1/P2 + STOP)
"""

from typing import Optional
import torch
import torch.nn as nn


class DuelingQNetwork(nn.Module):
    """
    Dueling Deep Q-Network (Wang et al., 2016):
      Q(s, a) = V(s) + (A(s, a) - mean_a(A(s, a)))
    """

    def __init__(self, state_dim: int = 40, action_dim: int = 15, hidden_dim: int = 128):
        super().__init__()
        self.state_dim = state_dim
        self.action_dim = action_dim
        self.hidden_dim = hidden_dim

        self.feature_network = nn.Sequential(
            nn.Linear(state_dim, hidden_dim),
            nn.LayerNorm(hidden_dim),
            nn.ReLU(),
            nn.Linear(hidden_dim, hidden_dim),
            nn.LayerNorm(hidden_dim),
            nn.ReLU(),
        )

        self.value_stream = nn.Sequential(
            nn.Linear(hidden_dim, 64),
            nn.ReLU(),
            nn.Linear(64, 1),
        )

        self.advantage_stream = nn.Sequential(
            nn.Linear(hidden_dim, 64),
            nn.ReLU(),
            nn.Linear(64, action_dim),
        )

    def forward(
        self,
        state: torch.Tensor,
        action_mask: Optional[torch.Tensor] = None,
    ) -> torch.Tensor:
        features = self.feature_network(state)
        value = self.value_stream(features)
        advantages = self.advantage_stream(features)
        q_values = value + (advantages - advantages.mean(dim=-1, keepdim=True))

        if action_mask is not None:
            inf_mask = action_mask == 0
            q_values = q_values.masked_fill(inf_mask, -1e9)

        return q_values


class StandardQNetwork(nn.Module):
    """Standard Deep Q-Network MLP baseline."""

    def __init__(self, state_dim: int = 40, action_dim: int = 15, hidden_dim: int = 128):
        super().__init__()
        self.state_dim = state_dim
        self.action_dim = action_dim
        self.hidden_dim = hidden_dim

        self.network = nn.Sequential(
            nn.Linear(state_dim, hidden_dim),
            nn.LayerNorm(hidden_dim),
            nn.ReLU(),
            nn.Linear(hidden_dim, hidden_dim),
            nn.LayerNorm(hidden_dim),
            nn.ReLU(),
            nn.Linear(hidden_dim, action_dim),
        )

    def forward(
        self,
        state: torch.Tensor,
        action_mask: Optional[torch.Tensor] = None,
    ) -> torch.Tensor:
        q_values = self.network(state)
        if action_mask is not None:
            inf_mask = action_mask == 0
            q_values = q_values.masked_fill(inf_mask, -1e9)
        return q_values


def create_q_network(
    state_dim: int = 40,
    action_dim: int = 15,
    hidden_dim: int = 128,
    dueling: bool = True,
) -> nn.Module:
    """Factory function returning configured Q-network."""
    if dueling:
        return DuelingQNetwork(state_dim=state_dim, action_dim=action_dim, hidden_dim=hidden_dim)
    return StandardQNetwork(state_dim=state_dim, action_dim=action_dim, hidden_dim=hidden_dim)
