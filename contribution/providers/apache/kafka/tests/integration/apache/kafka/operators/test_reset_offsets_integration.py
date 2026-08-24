#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Integration tests -- these hit a real broker.

TEST-002: a test that creates a topic must delete it. Do NOT copy the teardown
style from the neighbouring operator and trigger tests: they create topics and
abandon them, and on a shared broker the leftovers accumulate until runs start
interfering with each other. Those tests only stay green because the leaked
topics happen to be idempotent against their own leftovers. That is luck.
"""
from __future__ import annotations

import time
from uuid import uuid4

import pytest
from confluent_kafka import OFFSET_INVALID, Consumer, ConsumerGroupTopicPartitions, Producer
from airflow.exceptions import AirflowException
from airflow.models.connection import Connection
from airflow.providers.apache.kafka.hooks.client import KafkaAdminClientHook
from airflow.providers.apache.kafka.operators.reset_offsets import (
    ResetConsumerGroupOffsetsOperator,
)

CONN_ID = "operator.reset.test.integration"
BOOTSTRAP = "broker:29092"
TARGET_TS = "1970-01-01T00:00:00+00:00"


@pytest.fixture(autouse=True)
def kafka_connection(create_connection_without_db):
    create_connection_without_db(
        Connection(
            conn_id=CONN_ID,
            uri=(
                "kafka://broker:29092?socket.timeout.ms=10000"
                "&bootstrap.servers=broker:29092"
                f"&group.id={CONN_ID}"
            ),
        )
    )


@pytest.fixture
def hook():
    return KafkaAdminClientHook(kafka_config_id=CONN_ID)


@pytest.fixture
def topic(hook):
    """Unique name plus guaranteed teardown.

    The uuid suffix is what makes concurrent runs safe; the `yield` is what
    makes cleanup run even when the test fails. A `delete_topic` at the end of
    the test body only cleans up on the happy path, which is precisely when
    cleanup matters least.
    """
    name = f"operator.reset.test.integration.{uuid4().hex[:8]}"
    hook.create_topic(topics=[(name, 3, 1)])
    admin = hook.get_conn
    for _ in range(40):
        meta = admin.list_topics(timeout=5)
        if name in meta.topics and meta.topics[name].error is None:
            break
        time.sleep(0.25)
    yield name
    hook.delete_topic(topics=[name])


def _committed(admin, group: str, topic: str) -> dict[int, int]:
    futures = admin.list_consumer_group_offsets(
        [ConsumerGroupTopicPartitions(group)], request_timeout=10
    )
    result = next(iter(futures.values())).result()
    return {
        tp.partition: tp.offset
        for tp in result.topic_partitions
        if tp.topic == topic and tp.offset != OFFSET_INVALID
    }


def _produce_and_commit(topic: str, group: str, n_messages: int = 30, commit: int = 18) -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    for i in range(n_messages):
        producer.produce(topic, f"m-{i}".encode(), partition=i % 3)
    producer.flush(10)

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    got = 0
    deadline = time.time() + 30
    try:
        while got < commit and time.time() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            consumer.commit(message=msg, asynchronous=False)
            got += 1
    finally:
        consumer.close()
    if got < commit:
        pytest.fail(f"committed {got} messages, wanted {commit}")


@pytest.mark.integration("kafka")
class TestResetConsumerGroupOffsetsOperatorIntegration:
    def test_dry_run_leaves_committed_offsets_unchanged_and_returns_diffs(self, hook, topic):
        group = f"operator.reset.test.group.{uuid4().hex[:8]}"
        _produce_and_commit(topic, group)
        admin = hook.get_conn
        before = _committed(admin, group, topic)
        assert before

        result = ResetConsumerGroupOffsetsOperator(
            task_id="preview",
            group_id=group,
            topics=[topic],
            to_timestamp=TARGET_TS,
            kafka_config_id=CONN_ID,
            dry_run=True,
        ).execute({})

        after = _committed(admin, group, topic)
        assert after == before
        assert len(result["diffs"]) == 1
        diff = result["diffs"][0]
        assert diff["mode"]["kind"] == "to_timestamp"
        assert diff["topic"] == topic
        assert diff["group"] == group

    def test_apply_moves_committed_offsets(self, hook, topic):
        group = f"operator.reset.test.group.{uuid4().hex[:8]}"
        _produce_and_commit(topic, group)
        admin = hook.get_conn
        before = _committed(admin, group, topic)
        assert before

        ResetConsumerGroupOffsetsOperator(
            task_id="apply",
            group_id=group,
            topics=[topic],
            to_timestamp=TARGET_TS,
            kafka_config_id=CONN_ID,
            dry_run=False,
        ).execute({})

        after = _committed(admin, group, topic)
        assert after != before
        # Epoch-zero timestamp resolves at or before every produced message.
        assert sum(after.values()) <= sum(before.values())

    def test_active_members_are_refused(self, hook, topic):
        group = f"operator.reset.test.group.{uuid4().hex[:8]}"
        producer = Producer({"bootstrap.servers": BOOTSTRAP})
        producer.produce(topic, b"keep-alive", partition=0)
        producer.flush(10)

        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": group,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        consumer.subscribe([topic])
        try:
            deadline = time.time() + 20
            while time.time() < deadline:
                msg = consumer.poll(1.0)
                if msg is not None and not msg.error():
                    break
            else:
                pytest.fail("consumer never joined the group")

            with pytest.raises(AirflowException, match="active member"):
                ResetConsumerGroupOffsetsOperator(
                    task_id="refuse",
                    group_id=group,
                    topics=[topic],
                    to_timestamp=TARGET_TS,
                    kafka_config_id=CONN_ID,
                    dry_run=True,
                ).execute({})
        finally:
            consumer.close()
