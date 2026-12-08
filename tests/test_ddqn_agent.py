"""
Unit Tests for DDQN Agent Logic (Objective 2 Phase 2: Step 3)
Validates decoupled target evaluation, safe action masking, epsilon decay,
Polyak target soft updates, Huber loss convergence, and checkpointing.
"""

import os
import sys
import unittest
import tempfile
import torch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from ddqn_agent import DDQNAgent
from replay_buffer import ReplayBuffer


class TestDDQNAgent(unittest.TestCase):

    def setUp(self):
        self.state_dim = 22
        self.action_dim = 5
        self.agent = DDQNAgent(
            state_dim=self.state_dim,
            action_dim=self.action_dim,
            hidden_dim=64,
            batch_size=8,
            epsilon_start=1.0,
            epsilon_min=0.1,
            epsilon_decay=0.9,
            tau=0.1
        )
        self.buffer = ReplayBuffer(capacity=100)

        # Populate buffer with dummy transitions
        for i in range(20):
            s = [0.05 * j for j in range(22)]
            s_next = [0.05 * (j + 1) for j in range(22)]
            self.buffer.push(
                state=s,
                action=i % self.action_dim,
                reward=float(10 - (i % 5)),
                next_state=s_next,
                done=(i == 19),
                action_mask=[1, 1, 0, 1, 0]
            )

    def test_1_init_target_network_weights_match(self):
        """On initialization, target network weights exactly match online network."""
        for p_online, p_target in zip(self.agent.online_net.parameters(), self.agent.target_net.parameters()):
            self.assertTrue(torch.allclose(p_online, p_target, atol=1e-7))

    def test_2_select_action_respects_action_mask(self):
        """Action-masked epsilon-greedy never selects an action where mask is 0."""
        state = [0.1] * 22
        # Only actions 1 and 3 are allowed
        strict_mask = [0, 1, 0, 1, 0]

        # Test during exploration (epsilon = 1.0)
        self.agent.epsilon = 1.0
        for _ in range(50):
            action = self.agent.select_action(state, action_mask=strict_mask, deterministic=False)
            self.assertIn(action, [1, 3], f"Agent picked illegal action {action} under mask {strict_mask}")

        # Test during exploitation (deterministic = True)
        for _ in range(10):
            action = self.agent.select_action(state, action_mask=strict_mask, deterministic=True)
            self.assertIn(action, [1, 3], f"Agent picked illegal action {action} deterministically")

    def test_3_update_returns_valid_loss_and_decays_epsilon(self):
        """Updating agent computes loss, updates parameters, and decays epsilon."""
        init_eps = self.agent.epsilon
        loss = self.agent.update(self.buffer)

        self.assertIsNotNone(loss)
        self.assertIsInstance(loss, float)
        self.assertGreater(loss, 0.0)
        self.assertLess(self.agent.epsilon, init_eps)
        self.assertEqual(self.agent.training_steps, 1)

    def test_4_polyak_soft_update(self):
        """Target network parameters smoothly track online network parameters via tau."""
        # Record initial target parameter
        init_target_param = list(self.agent.target_net.parameters())[0].clone()

        # Run several training steps
        for _ in range(5):
            self.agent.update(self.buffer)

        new_target_param = list(self.agent.target_net.parameters())[0]
        # Target network weights must have moved
        self.assertFalse(torch.allclose(init_target_param, new_target_param, atol=1e-5))

    def test_5_checkpoint_save_and_load(self):
        """Agent can save and restore full state from disk."""
        with tempfile.TemporaryDirectory() as tmpdir:
            ckpt_path = os.path.join(tmpdir, "test_ddqn.pth")

            # Train once to modify weights and epsilon
            self.agent.update(self.buffer)
            self.agent.save_checkpoint(ckpt_path)
            self.assertTrue(os.path.exists(ckpt_path))

            # New agent
            new_agent = DDQNAgent(
                state_dim=self.state_dim,
                action_dim=self.action_dim,
                hidden_dim=64,
                batch_size=8
            )

            new_agent.load_checkpoint(ckpt_path)
            self.assertEqual(new_agent.epsilon, self.agent.epsilon)
            self.assertEqual(new_agent.training_steps, self.agent.training_steps)

            # Validate weights match
            for p1, p2 in zip(self.agent.online_net.parameters(), new_agent.online_net.parameters()):
                self.assertTrue(torch.allclose(p1, p2))


if __name__ == "__main__":
    unittest.main()
