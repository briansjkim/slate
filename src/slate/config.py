"""Shared settings. Environment variables override the local docker-compose defaults."""

import os

KAFKA_BOOTSTRAP = os.environ.get("SLATE_KAFKA_BOOTSTRAP", "localhost:9092")
RAW_EVENTS_TOPIC = "raw.events"
RAW_EVENTS_PARTITIONS = 6
