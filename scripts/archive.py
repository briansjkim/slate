"""Archive raw.events from Kafka to S3 (LocalStack locally) as newline-delimited JSON.

Usage:
    uv run python scripts/archive.py                       # run until Ctrl-C
    uv run python scripts/archive.py --exit-when-idle 10   # stop after 10s with no messages

Consumes in batches and, for each batch: writes one object per game per partition, then
commits the Kafka offsets. Committing only after the upload succeeds means a crash can
re-archive a batch (at-least-once) but never skip one. Readers dedupe by (partition, offset).
"""

import argparse
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition

from slate import s3
from slate.archive import RawMessage, build_objects, commit_offsets
from slate.config import ARCHIVE_BUCKET, ARCHIVER_GROUP_ID, KAFKA_BOOTSTRAP, RAW_EVENTS_TOPIC


def to_raw(m: Message) -> RawMessage:
    _, timestamp_ms = m.timestamp()
    return RawMessage(m.topic(), m.partition(), m.offset(), timestamp_ms, m.value())


class Archiver:
    def __init__(self, max_batch: int, max_wait_s: float) -> None:
        self.max_batch = max_batch
        self.max_wait_s = max_wait_s
        self.s3 = s3.client()
        self.consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "group.id": ARCHIVER_GROUP_ID,
                "client.id": "slate-archiver",
                # We commit ourselves, only after a batch is safely in S3.
                "enable.auto.commit": False,
                # A new consumer group starts from the beginning of the topic.
                "auto.offset.reset": "earliest",
            }
        )
        self.buffer: list[RawMessage] = []
        self.batch_started = 0.0
        self.archived = 0
        self.running = True

    def on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Flush before losing partitions, so the next owner doesn't re-archive this batch.
        self.flush()

    def flush(self) -> None:
        if not self.buffer:
            return
        objects = build_objects(self.buffer)
        for key, body in objects.items():
            self.s3.put_object(
                Bucket=ARCHIVE_BUCKET, Key=key, Body=body, ContentType="application/x-ndjson"
            )
        offsets = [
            TopicPartition(topic, partition, offset)
            for (topic, partition), offset in commit_offsets(self.buffer).items()
        ]
        self.consumer.commit(offsets=offsets, asynchronous=False)
        self.archived += len(self.buffer)
        print(f"archived {len(self.buffer)} messages in {len(objects)} objects")
        self.buffer = []

    def run(self, exit_when_idle_s: float | None) -> None:
        s3.ensure_bucket(self.s3, ARCHIVE_BUCKET)
        self.consumer.subscribe([RAW_EVENTS_TOPIC], on_revoke=self.on_revoke)
        last_message = time.monotonic()
        try:
            while self.running:
                for m in self.consumer.consume(num_messages=self.max_batch, timeout=0.5):
                    if m.error():
                        raise KafkaException(m.error())
                    if not self.buffer:
                        self.batch_started = time.monotonic()
                    self.buffer.append(to_raw(m))
                    last_message = time.monotonic()

                now = time.monotonic()
                if self.buffer and (
                    len(self.buffer) >= self.max_batch
                    or now - self.batch_started >= self.max_wait_s
                ):
                    self.flush()
                if exit_when_idle_s is not None and now - last_message >= exit_when_idle_s:
                    print(f"idle for {exit_when_idle_s:.0f}s, stopping")
                    break
            self.flush()  # anything left when stopping
        except BaseException:
            # Drop the unarchived batch: its offsets aren't committed, so Kafka redelivers it.
            # (Otherwise close() would trigger on_revoke and retry the failed flush.)
            self.buffer = []
            raise
        finally:
            self.consumer.close()
        print(f"total archived this run: {self.archived}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--max-batch", type=int, default=500, help="messages per batch")
    parser.add_argument("--max-wait", type=float, default=5.0, help="seconds before a flush")
    parser.add_argument(
        "--exit-when-idle", type=float, default=None, help="stop after this many idle seconds"
    )
    args = parser.parse_args()

    archiver = Archiver(args.max_batch, args.max_wait)

    def stop(*_) -> None:
        archiver.running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    archiver.run(args.exit_when_idle)
    return 0


if __name__ == "__main__":
    sys.exit(main())
