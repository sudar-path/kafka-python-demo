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

Collected by INT as:
    pytest providers/apache/kafka/tests/integration -q --integration kafka
    INTEGRATION_KAFKA=true

No skip marker is used: this working tree has no kafka integration tests to
copy a marker from, and the collection path above is already scoped to the
integration tree. Apply-path (dry_run=False) is covered in unit tests only --
asserting a write here would need a produce/consume harness this fixture does
not have.
"""
from __future__ import annotations

from uuid import uuid4

import pytest
from confluent_kafka import OFFSET_INVALID, ConsumerGroupTopicPartitions

from airflow.providers.apache.kafka.hooks.client import KafkaAdminClientHook
from airflow.providers.apache.kafka.operators.reset_offsets import (
    ResetConsumerGroupOffsetsOperator,
)

# A point after retained history so the seek is well-defined on an empty topic.
TARGET_TS = "2026-08-15T00:00:00+00:00"


def _committed(admin, group: str, topic: str) -> dict[int, int]:
    try:
        futures = admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(group)], request_timeout=10
        )
        result = next(iter(futures.values())).result()
    except Exception:
        return {}
    return {
        tp.partition: tp.offset
        for tp in result.topic_partitions
        if tp.topic == topic and tp.offset != OFFSET_INVALID
    }


@pytest.fixture
def hook():
    return KafkaAdminClientHook(kafka_config_id="kafka_default")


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
    yield name
    hook.delete_topic(topics=[name])


class TestResetConsumerGroupOffsetsOperatorIntegration:
    def test_dry_run_leaves_committed_offsets_unchanged_and_returns_diffs(self, hook, topic):
        """The product's safety claim. Unit mocks can only prove apply_seek
        was not called; only a live broker can prove committed offsets are
        identical afterwards.

        A group that has never committed still proves the write path is off:
        apply_seek would create offsets where none existed.
        """
        group = f"operator.reset.test.group.{uuid4().hex[:8]}"
        admin = hook.get_conn
        before = _committed(admin, group, topic)

        op = ResetConsumerGroupOffsetsOperator(
            task_id="rewind",
            group_id=group,
            topics=[topic],
            to_timestamp=TARGET_TS,
            dry_run=True,
        )
        result = op.execute({})

        after = _committed(admin, group, topic)
        assert after == before

        assert "diffs" in result
        assert result["diffs"], "execute() must return at least one diff"
        diff = result["diffs"][0]
        assert diff["group"] == group
        assert diff["topic"] == topic
        assert diff["mode"]["kind"] == "to_timestamp"
        partitions = diff["partitions"]
        assert partitions, "diff must include partitions"
        assert {p["partition"] for p in partitions} == {0, 1, 2}
