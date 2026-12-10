#!/usr/bin/env python3
"""Delete and recreate the four pipeline topics, and delete old consumer groups.

    python3 scripts/topics.py                      # partitions from config.yaml
    python3 scripts/topics.py --set partitions=1   # override on the command line

taxi.raw and taxi.clean get `partitions` partitions; taxi.metrics and taxi.lsh get 1.
Stop the stages first: a running consumer or producer can auto-recreate a topic.
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from confluent_kafka import KafkaError, KafkaException  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402

WAIT_SECONDS = 60


def code_of(exc):
    return exc.args[0].code()


def existing(admin, names):
    """Names from `names` that the broker currently lists (no auto-create: no topic arg)."""
    return [n for n in names if n in admin.list_topics(timeout=10).topics]


def delete_topics(admin, names):
    present = existing(admin, names)
    if not present:
        return
    for name, fut in admin.delete_topics(present, operation_timeout=30).items():
        try:
            fut.result()
        except KafkaException as e:
            if code_of(e) != KafkaError.UNKNOWN_TOPIC_OR_PART:
                raise
    # Deletion is asynchronous: the request returns before the topic is really gone.
    deadline = time.time() + WAIT_SECONDS
    while existing(admin, present):
        if time.time() > deadline:
            raise TimeoutError(f"topics still present after {WAIT_SECONDS}s: {existing(admin, present)}")
        time.sleep(0.5)
    print(f"deleted: {', '.join(present)}")


def delete_groups(admin):
    listing = admin.list_consumer_groups(request_timeout=10).result()
    ids = [g.group_id for g in listing.valid]
    if not ids:
        print("consumer groups: none to delete")
        return
    for gid, fut in admin.delete_consumer_groups(ids, request_timeout=10).items():
        try:
            fut.result()
            print(f"deleted consumer group: {gid}")
        except KafkaException as e:
            print(f"WARNING: could not delete group {gid}: {e.args[0].str()} "
                  f"(is a stage still running?)", file=sys.stderr)


def create_topics(admin, wanted):
    pending = dict(wanted)
    deadline = time.time() + WAIT_SECONDS
    while pending:
        new = [NewTopic(n, num_partitions=p, replication_factor=1) for n, p in pending.items()]
        for name, fut in admin.create_topics(new, operation_timeout=30).items():
            try:
                fut.result()
                del pending[name]
            except KafkaException as e:
                # A topic that is still being removed reports "already exists": retry briefly.
                if code_of(e) != KafkaError.TOPIC_ALREADY_EXISTS or time.time() > deadline:
                    raise
        if pending:
            time.sleep(1)


def wait_until_ready(admin, wanted):
    """Wait until every topic has all its partitions with a leader; return {topic: partitions}."""
    deadline = time.time() + WAIT_SECONDS
    while True:
        topics = admin.list_topics(timeout=10).topics
        counts = {n: len(topics[n].partitions) for n in wanted if n in topics}
        ready = all(
            n in topics and counts[n] == p and all(x.leader >= 0 for x in topics[n].partitions.values())
            for n, p in wanted.items()
        )
        if ready:
            return counts
        if time.time() > deadline:
            raise TimeoutError(f"topics not ready after {WAIT_SECONDS}s: {counts}")
        time.sleep(0.5)


def main():
    cfg = load_config()
    wanted = {
        cfg.topics.raw: cfg.partitions,
        cfg.topics.clean: cfg.partitions,
        cfg.topics.metrics: 1,
        cfg.topics.lsh: 1,
    }
    # log_level 0: librdkafka would print a line per failed connection; we report errors ourselves.
    admin = AdminClient({"bootstrap.servers": cfg.bootstrap_servers, "log_level": 0})
    try:
        admin.list_topics(timeout=10)
    except KafkaException:
        sys.exit(f"ERROR: cannot reach Kafka at {cfg.bootstrap_servers}. Start it with scripts/kafka_start.sh")

    delete_topics(admin, list(wanted))
    delete_groups(admin)
    create_topics(admin, wanted)
    counts = wait_until_ready(admin, wanted)
    print("topics ready:")
    for name in wanted:
        print(f"  {name:<14} {counts[name]} partition{'s' if counts[name] != 1 else ''}")


if __name__ == "__main__":
    try:
        main()
    except (ConfigError, KafkaException, TimeoutError) as e:
        sys.exit(f"ERROR: {e}")
