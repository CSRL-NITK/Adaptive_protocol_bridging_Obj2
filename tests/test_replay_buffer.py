"""
Unit Tests for ReplayBuffer (Objective 2 Phase 2: Step 1)
Validates capacity limits, FIFO eviction, 22-feature state validation,
batch sampling, action masks, statistics, and JSONL persistence.
"""

import os
import sys
import unittest
import tempfile

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from replay_buffer import ReplayBuffer, Transition


class TestReplayBuffer(unittest.TestCase):

    def setUp(self):
        self.capacity = 10
        self.buffer = ReplayBuffer(capacity=self.capacity)
        # Helper to generate dummy 22-feature vector
        self.dummy_state = [round(i * 0.04, 2) for i in range(22)]
        self.dummy_next_state = [round((i + 1) * 0.04, 2) for i in range(22)]

    def test_1_init_and_empty(self):
        """Buffer starts empty with correct capacity."""
        self.assertEqual(len(self.buffer), 0)
        self.assertEqual(self.buffer.capacity, 10)
        self.assertFalse(self.buffer.can_sample(1))
        stats = self.buffer.get_statistics()
        self.assertEqual(stats["size"], 0)
        self.assertEqual(stats["mean_reward"], 0.0)

    def test_2_push_and_dimension_validation(self):
        """Pushes valid 22-feature transitions, rejects invalid dimensions."""
        # Valid push
        self.buffer.push(
            state=self.dummy_state,
            action=1,
            reward=10.5,
            next_state=self.dummy_next_state,
            done=False,
            action_mask=[1, 1, 0, 1, 0]
        )
        self.assertEqual(len(self.buffer), 1)

        # Invalid state length (< 22)
        with self.assertRaises(ValueError):
            self.buffer.push(
                state=[0.5] * 21,  # Only 21 features
                action=0,
                reward=1.0,
                next_state=self.dummy_next_state,
                done=False
            )

        # Invalid next_state length (> 22)
        with self.assertRaises(ValueError):
            self.buffer.push(
                state=self.dummy_state,
                action=0,
                reward=1.0,
                next_state=[0.5] * 23,  # 23 features
                done=False
            )

    def test_3_fifo_eviction(self):
        """Buffer strictly enforces capacity and evicts oldest items in FIFO order."""
        # Insert 15 items into a buffer of capacity 10
        for i in range(15):
            state = [float(i)] * 22
            next_state = [float(i + 1)] * 22
            self.buffer.push(state, action=i % 5, reward=float(i), next_state=next_state, done=(i == 14))

        self.assertEqual(len(self.buffer), 10)
        # First 5 items (i=0..4) should have been evicted; remaining items should be i=5..14
        batch = self.buffer.sample(10)
        expected_rewards = set(float(x) for x in range(5, 15))
        actual_rewards = set(batch["rewards"])
        self.assertEqual(actual_rewards, expected_rewards)

    def test_4_sampling_structure(self):
        """Sample returns correctly structured batches."""
        for i in range(8):
            self.buffer.push(
                state=self.dummy_state,
                action=i % 5,
                reward=float(i),
                next_state=self.dummy_next_state,
                done=(i % 2 == 0),
                action_mask=[1, 1, 1, 0, 0]
            )

        self.assertTrue(self.buffer.can_sample(5))
        self.assertFalse(self.buffer.can_sample(10))

        batch = self.buffer.sample(5)
        self.assertEqual(len(batch["states"]), 5)
        self.assertEqual(len(batch["actions"]), 5)
        self.assertEqual(len(batch["rewards"]), 5)
        self.assertEqual(len(batch["next_states"]), 5)
        self.assertEqual(len(batch["dones"]), 5)
        self.assertEqual(len(batch["action_masks"]), 5)

        # Validate dimensions inside sample
        for s in batch["states"]:
            self.assertEqual(len(s), 22)
        for ns in batch["next_states"]:
            self.assertEqual(len(ns), 22)
        for m in batch["action_masks"]:
            self.assertEqual(len(m), 5)

    def test_5_statistics_calculation(self):
        """get_statistics correctly tallies actions, rewards, and completion counts."""
        self.buffer.push(self.dummy_state, action=0, reward=10.0, next_state=self.dummy_next_state, done=False)
        self.buffer.push(self.dummy_state, action=1, reward=20.0, next_state=self.dummy_next_state, done=True)
        self.buffer.push(self.dummy_state, action=0, reward=30.0, next_state=self.dummy_next_state, done=False)

        stats = self.buffer.get_statistics()
        self.assertEqual(stats["size"], 3)
        self.assertEqual(stats["mean_reward"], 20.0)
        self.assertEqual(stats["min_reward"], 10.0)
        self.assertEqual(stats["max_reward"], 30.0)
        self.assertEqual(stats["done_count"], 1)
        self.assertEqual(stats["action_counts"][0], 2)
        self.assertEqual(stats["action_counts"][1], 1)

    def test_6_persistence_jsonl_roundtrip(self):
        """Buffer can be saved to and reloaded from JSONL without data loss."""
        with tempfile.TemporaryDirectory() as tmpdir:
            filepath = os.path.join(tmpdir, "test_buffer.jsonl")

            for i in range(4):
                self.buffer.push(
                    state=[float(i)] * 22,
                    action=i,
                    reward=float(i * 10),
                    next_state=[float(i + 1)] * 22,
                    done=(i == 3),
                    action_mask=[1, 1, 0, 0, 1]
                )

            saved_count = self.buffer.save_to_jsonl(filepath)
            self.assertEqual(saved_count, 4)
            self.assertTrue(os.path.exists(filepath))

            # New buffer loading the saved data
            new_buffer = ReplayBuffer(capacity=10)
            loaded_count = new_buffer.load_from_jsonl(filepath)
            self.assertEqual(loaded_count, 4)
            self.assertEqual(len(new_buffer), 4)

            # Check contents
            batch = new_buffer.sample(4)
            self.assertEqual(sorted(batch["actions"]), [0, 1, 2, 3])
            self.assertEqual(sorted(batch["rewards"]), [0.0, 10.0, 20.0, 30.0])


if __name__ == "__main__":
    unittest.main()

