"""Load config.yaml and apply --set key=value overrides from the command line.

Each override is converted to the type of the value already in config.yaml, so
`--set partitions=1` gives an int and `--set duplicate_rate=0.05` a float.
Unknown keys are rejected so a typo cannot silently do nothing.

    from common.config import load_config
    cfg = load_config()                  # reads --config / --set from sys.argv
    cfg.partitions, cfg.topics.raw
"""
import argparse
import copy
import sys
from pathlib import Path

import yaml

DEFAULT_PATH = Path(__file__).resolve().parents[1] / "config.yaml"


class ConfigError(ValueError):
    pass


class Config:
    """Read-only view over a (nested) dict with attribute access."""

    def __init__(self, data):
        self._data = data

    def __getattr__(self, name):
        try:
            value = self._data[name]
        except KeyError:
            raise AttributeError(name) from None
        return Config(value) if isinstance(value, dict) else value

    def __getitem__(self, name):
        return self._data[name]

    def to_dict(self):
        return copy.deepcopy(self._data)


def _coerce(key, raw, current):
    """Convert the string `raw` to the type of `current` (the YAML default)."""
    if isinstance(current, str):
        return raw
    if isinstance(current, list):
        parsed = yaml.safe_load(raw)
        if not isinstance(parsed, list):  # also accept 100,1000,10000
            parsed = [yaml.safe_load(part) for part in raw.split(",") if part.strip()]
        kind = type(current[0]) if current else None
        if kind is not None and not all(type(x) is kind for x in parsed):
            raise ConfigError(f"{key}: expected a list of {kind.__name__}, got {raw!r}")
        return parsed
    parsed = yaml.safe_load(raw)
    if isinstance(current, bool):
        if isinstance(parsed, bool):
            return parsed
    elif isinstance(current, int):
        if type(parsed) is int:
            return parsed
        if isinstance(parsed, float) and parsed.is_integer():
            return int(parsed)
    elif isinstance(current, float):
        if type(parsed) in (int, float):
            return float(parsed)
    raise ConfigError(f"{key}: expected {type(current).__name__}, got {raw!r}")


def apply_overrides(data, overrides):
    """Return a copy of `data` with each 'a.b=value' string applied."""
    data = copy.deepcopy(data)
    for item in overrides:
        key, sep, raw = item.partition("=")
        key = key.strip()
        if not sep or not key:
            raise ConfigError(f"bad override {item!r}: use key=value")
        node = data
        parts = key.split(".")
        for part in parts[:-1]:
            if not isinstance(node.get(part), dict):
                raise ConfigError(f"unknown config key: {key}")
            node = node[part]
        if parts[-1] not in node or isinstance(node[parts[-1]], dict):
            raise ConfigError(f"unknown config key: {key}")
        node[parts[-1]] = _coerce(key, raw, node[parts[-1]])
    return data


def validate(data):
    """Check values that must agree with each other."""
    problems = []
    if data["key_mode"] not in ("pickup_zone", "none"):
        problems.append("key_mode must be 'pickup_zone' or 'none'")
    for key in ("duplicate_rate", "delayed_event_rate", "bloom_false_positive_target"):
        if not 0 <= data[key] <= 1:
            problems.append(f"{key} must be between 0 and 1")
    if not 0 <= data["jaccard_threshold"] <= 1:
        problems.append("jaccard_threshold must be between 0 and 1")
    for key in ("partitions", "consumers", "producer_rate", "window_minutes",
                "dgim_max_window", "bloom_expected_items", "lsh_num_hashes"):
        if data[key] < 1:
            problems.append(f"{key} must be at least 1")
    if data["num_events"] < 0:
        problems.append("num_events must be 0 (whole file) or more")
    if data["lsh_bands"] * data["lsh_rows_per_band"] != data["lsh_num_hashes"]:
        problems.append("lsh_bands * lsh_rows_per_band must equal lsh_num_hashes")
    if data["lsh_alt_bands"] * data["lsh_alt_rows"] != data["lsh_num_hashes"]:
        problems.append("lsh_alt_bands * lsh_alt_rows must equal lsh_num_hashes")
    if any(k > data["dgim_max_window"] for k in data["dgim_query_ks"]):
        problems.append("every dgim_query_ks value must be <= dgim_max_window")
    if data["allowed_lateness_seconds"] < 0:
        problems.append("allowed_lateness_seconds must be 0 or more")
    if data["report_interval_seconds"] < 1:
        problems.append("report_interval_seconds must be at least 1")
    if not 0 < data["sampling_budget_fraction"] <= 1:
        problems.append("sampling_budget_fraction must be above 0 and at most 1")
    if problems:
        raise ConfigError("; ".join(problems))


def load_config(path=None, overrides=(), argv=None):
    """Load the YAML file, apply overrides, validate.

    `overrides` are 'key=value' strings. If `argv` is given (or `path` and
    `overrides` are left empty) --config and --set are also read from it;
    command-line overrides are applied after `overrides`.
    """
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--config", default=None)
    parser.add_argument("--set", dest="overrides", action="append", default=[],
                        metavar="KEY=VALUE")
    args, _ = parser.parse_known_args(sys.argv[1:] if argv is None else argv)
    path = Path(path or args.config or DEFAULT_PATH)
    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f)
    data = apply_overrides(data, [*overrides, *args.overrides])
    validate(data)
    return Config(data)


if __name__ == "__main__":
    # Quick look: python3 -m common.config --set partitions=1 --set key_mode=none
    print(yaml.safe_dump(load_config().to_dict(), sort_keys=False))
