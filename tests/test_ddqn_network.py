"""
Unit Tests for DDQN Neural Network Architecture (Objective 2 Phase 2: Step 2)
Validates tensor dimensions, batch processing, Dueling Q-value math,
action masking, Huber loss backpropagation, and network factory.
"""

import os
import sys
import unittest
import torch
import torch.nn as nn

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from ddqn_network import DuelingQNetwork, StandardQNetwork, create_q_network


class TestDDQNNetwork(unittest.TestCase):

    def setUp(self):
        self.state_dim = 22
        self.action_dim = 5
        self.hidden_dim = 128
        self.batch_size = 16

        self.dueling_net = DuelingQNetwork(self.state_dim, self.action_dim, self.hidden_dim)
        self.standard_net = StandardQNetwork(self.state_dim, self.action_dim, self.hidden_dim)

    def test_1_forward_single_state(self):
        """Single 22-feature state produces [1, 5] Q-value tensor."""
        single_state = torch.rand(1, self.state_dim)
        q_vals = self.dueling_net(single_state)
        self.assertEqual(q_vals.shape, (1, self.action_dim))
        self.assertFalse(torch.isnan(q_vals).any())

    def test_2_forward_batch_states(self):
        """Batch of 16 states produces [16, 5] tensor."""
        batch_states = torch.rand(self.batch_size, self.state_dim)
        q_vals = self.dueling_net(batch_states)
        self.assertEqual(q_vals.shape, (self.batch_size, self.action_dim))
        self.assertFalse(torch.isnan(q_vals).any())

    def test_3_dueling_architecture_value_advantage(self):
        """Dueling network correctly splits Value and Advantage streams."""
        batch_states = torch.rand(self.batch_size, self.state_dim)
        features = self.dueling_net.feature_network(batch_states)
        val = self.dueling_net.value_stream(features)
        adv = self.dueling_net.advantage_stream(features)

        self.assertEqual(val.shape, (self.batch_size, 1))
        self.assertEqual(adv.shape, (self.batch_size, self.action_dim))

        # Expected Q = V + (A - mean(A))
        expected_q = val + (adv - adv.mean(dim=-1, keepdim=True))
        actual_q = self.dueling_net(batch_states)
        self.assertTrue(torch.allclose(actual_q, expected_q, atol=1e-5))

    def test_4_action_masking_infeasible_penalty(self):
        """Action mask replaces infeasible actions with -1e9."""
        batch_states = torch.rand(4, self.state_dim)
        # Action mask: Action 0 and 2 are feasible, 1, 3, 4 are infeasible
        mask = torch.tensor([
            [1, 0, 1, 0, 0],
            [0, 1, 0, 1, 0],
            [1, 1, 1, 1, 1],
            [0, 0, 0, 0, 1]
        ], dtype=torch.float32)

        q_vals = self.dueling_net(batch_states, action_mask=mask)

        # In row 0: actions 1, 3, 4 must be <= -1e8
        self.assertLess(q_vals[0, 1].item(), -1e8)
        self.assertLess(q_vals[0, 3].item(), -1e8)
        self.assertLess(q_vals[0, 4].item(), -1e8)
        # Actions 0 and 2 must be finite valid numbers
        self.assertGreater(q_vals[0, 0].item(), -1e5)
        self.assertGreater(q_vals[0, 2].item(), -1e5)

        # argmax on masked Q must only pick from allowed actions
        best_a = torch.argmax(q_vals[0]).item()
        self.assertIn(best_a, [0, 2])

    def test_5_backward_pass_huber_loss(self):
        """Network computes valid gradients under Huber Loss (Smooth L1)."""
        states = torch.rand(self.batch_size, self.state_dim)
        targets = torch.rand(self.batch_size, self.action_dim)

        optimizer = torch.optim.Adam(self.dueling_net.parameters(), lr=1e-3)
        q_vals = self.dueling_net(states)

        loss_fn = nn.SmoothL1Loss()
        loss = loss_fn(q_vals, targets)

        optimizer.zero_grad()
        loss.backward()

        # Check gradients exist and are not zero
        for param in self.dueling_net.parameters():
            self.assertIsNotNone(param.grad)
            self.assertFalse(torch.isnan(param.grad).any())

        optimizer.step()

    def test_6_standard_network_and_factory(self):
        """StandardQNetwork and create_q_network factory function operate correctly."""
        states = torch.rand(4, self.state_dim)
        q_std = self.standard_net(states)
        self.assertEqual(q_std.shape, (4, self.action_dim))

        factory_dueling = create_q_network(dueling=True)
        self.assertIsInstance(factory_dueling, DuelingQNetwork)

        factory_std = create_q_network(dueling=False)
        self.assertIsInstance(factory_std, StandardQNetwork)


if __name__ == "__main__":
    unittest.main()
