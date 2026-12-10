"""Run from the project root:  python3 -m unittest common.test_config -v"""
import unittest

from common.config import ConfigError, load_config


class ConfigTest(unittest.TestCase):
    def test_defaults_match_assignment(self):
        cfg = load_config(argv=[])
        self.assertEqual(cfg.partitions, 4)
        self.assertEqual(cfg.producer_rate, 1000)
        self.assertEqual(cfg.duplicate_rate, 0.02)
        self.assertEqual(cfg.lsh_bands * cfg.lsh_rows_per_band, cfg.lsh_num_hashes)
        self.assertEqual(cfg.topics.raw, "taxi.raw")

    def test_override_changes_value_and_keeps_type(self):
        cfg = load_config(argv=["--set", "partitions=1",
                                "--set", "duplicate_rate=0.05",
                                "--set", "key_mode=none",
                                "--set", "reservoir_sizes=[10,20]",
                                "--set", "topics.raw=taxi.raw.test"])
        self.assertEqual(cfg.partitions, 1)
        self.assertIsInstance(cfg.partitions, int)
        self.assertEqual(cfg.duplicate_rate, 0.05)
        self.assertEqual(cfg.key_mode, "none")      # a string, not None
        self.assertEqual(cfg.reservoir_sizes, [10, 20])
        self.assertEqual(cfg.topics.raw, "taxi.raw.test")

    def test_int_given_for_float_key_becomes_float(self):
        self.assertIsInstance(load_config(argv=["--set", "duplicate_rate=1"]).duplicate_rate, float)

    def test_bad_overrides_are_rejected(self):
        for bad in ("partitons=1",            # unknown key (typo)
                    "partitions=four",        # wrong type
                    "partitions=1.5",         # float for an int key
                    "key_mode=random",        # fails validation
                    "lsh_bands=10",           # bands * rows != hashes
                    "topics=x"):              # cannot replace a section
            with self.assertRaises(ConfigError, msg=bad):
                load_config(argv=["--set", bad])


if __name__ == "__main__":
    unittest.main(verbosity=2)
