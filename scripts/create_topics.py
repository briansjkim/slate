"""Create the Kafka topics slate uses. Safe to run repeatedly.

Usage:
    uv run python scripts/create_topics.py

Topic auto-creation is off in docker-compose, so topics are created explicitly here.
"""

import sys

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from slate.config import KAFKA_BOOTSTRAP, RAW_EVENTS_PARTITIONS, RAW_EVENTS_TOPIC

TOPICS = [
    # Keyed by game_id, so each game stays in order within one partition.
    NewTopic(RAW_EVENTS_TOPIC, num_partitions=RAW_EVENTS_PARTITIONS, replication_factor=1),
]


def main() -> int:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    failed = False
    for name, future in admin.create_topics(TOPICS).items():
        try:
            future.result()
            print(f"created {name}")
        except KafkaException as e:
            if e.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"exists  {name}")
            else:
                print(f"FAILED  {name}: {e}", file=sys.stderr)
                failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
