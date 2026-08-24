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
"""Unit tests. TEST-001: this file must live at the mirrored path

    src/airflow/providers/apache/kafka/operators/reset_offsets.py
    -> tests/unit/apache/kafka/operators/test_reset_offsets.py

One directory off and pytest never collects it. The suite stays green and the
code is untested, which is the worst outcome available.
"""
from __future__ import annotations

import datetime as dt
import re
from unittest import mock

import pytest

from airflow.exceptions import AirflowException
from airflow.providers.apache.kafka.operators.reset_offsets import (
    ResetConsumerGroupOffsetsOperator,
    _parse_to_timestamp,
)
from tools.offset_diff import OffsetDiff, PartitionDiff

HOOK = "airflow.providers.apache.kafka.operators.reset_offsets.KafkaAdminClientHook"
COMPUTE = "airflow.providers.apache.kafka.operators.reset_offsets.compute_diff"
APPLY = "airflow.providers.apache.kafka.operators.reset_offsets.apply_seek"

EPOCH_MS = 1700000000000
ISO_Z = "2023-11-14T22:13:20Z"
ISO_OFFSET = "2023-11-14T22:13:20+00:00"
ISO_SPACE = "2023-11-14 22:13:20+00:00"
NAIVE_ISO = "2023-11-14T22:13:20"
UNRENDERED = "{{ data_interval_start }}"
GROUP = "etl_orders"
TOPIC = "orders"


def _diff(topic: str = TOPIC) -> OffsetDiff:
    return OffsetDiff(
        schema_version=1,
        generated_at="2026-08-24T00:00:00+00:00",
        group=GROUP,
        topic=topic,
        bootstrap="localhost:9092",
        mode={"kind": "to_timestamp", "value": EPOCH_MS, "value_raw": ISO_Z},
        partitions=[
            PartitionDiff(
                partition=0,
                earliest=0,
                latest=100,
                current=80,
                proposed=40,
                delta=-40,
                lag_before=20,
                lag_after=60,
                direction="rewind",
            )
        ],
        totals={
            "messages_replayed": 40,
            "messages_skipped": 0,
            "lag_before": 20,
            "lag_after": 60,
        },
    )


class _Admin:
    """Non-callable AdminClient stand-in.

    KafkaAdminClientHook.get_conn is a cached_property. A unittest Mock is
    callable, so assigning one would hide ``hook.get_conn()`` -- the bug this
    fixture exists to catch.
    """

    def __init__(self, members=()):
        self._members = members

    def describe_consumer_groups(self, groups, request_timeout=10):
        future = mock.Mock()
        future.result.return_value = mock.Mock(members=list(self._members))
        return {groups[0]: future}


def _hook(admin: _Admin) -> mock.Mock:
    hook = mock.Mock()
    hook.get_conn = admin
    hook.kafka_config_id = "kafka_default"
    conn = mock.Mock()
    conn.extra_dejson = {"bootstrap.servers": "localhost:9092"}
    hook.get_connection.return_value = conn
    return hook


def _operator(**kwargs):
    defaults = dict(
        task_id="rewind",
        group_id=GROUP,
        topics=[TOPIC],
        to_timestamp=str(EPOCH_MS),
    )
    defaults.update(kwargs)
    return ResetConsumerGroupOffsetsOperator(**defaults)


def _compute_kw(call) -> dict:
    args, kwargs = call
    if args:
        # compute_diff(admin, group=..., ...) -- admin is positional
        kwargs = dict(kwargs)
        if "admin" not in kwargs:
            kwargs["admin"] = args[0]
        if len(args) > 1 and "group" not in kwargs:
            kwargs["group"] = args[1]
        if len(args) > 2 and "topic" not in kwargs:
            kwargs["topic"] = args[2]
    return kwargs


class TestParseToTimestamp:
    def test_epoch_millis(self):
        assert _parse_to_timestamp(str(EPOCH_MS)) == EPOCH_MS

    def test_iso_z(self):
        assert _parse_to_timestamp(ISO_Z) == EPOCH_MS

    def test_iso_offset(self):
        assert _parse_to_timestamp(ISO_OFFSET) == EPOCH_MS

    def test_iso_space(self):
        assert _parse_to_timestamp(ISO_SPACE) == EPOCH_MS

    def test_naive_iso_is_rejected(self):
        with pytest.raises(AirflowException, match="no timezone"):
            _parse_to_timestamp(NAIVE_ISO)

    def test_garbage_is_rejected(self):
        with pytest.raises(AirflowException, match="neither epoch millis nor ISO-8601"):
            _parse_to_timestamp("not-a-timestamp")


class TestResetConsumerGroupOffsetsOperator:
    def test_constructs_with_required_args_and_dry_run_defaults_true(self):
        op = _operator()
        assert op.group_id == GROUP
        assert op.topics == [TOPIC]
        assert op.to_timestamp == str(EPOCH_MS)
        assert op.dry_run is True
        assert op.kafka_config_id == "kafka_default"

    def test_template_fields_cover_templatable_args(self):
        """PROV-003 as a unit test as well as a lint rule.

        The lint rule proves ``template_fields`` exists. This proves the right
        things are IN it. Leave ``to_timestamp`` out and
        ``{{ data_interval_start }}`` arrives as a literal string; nothing
        errors, and the task seeks to the wrong time.
        """
        op = _operator()
        for field in ("group_id", "topics", "to_timestamp", "kafka_config_id"):
            assert field in op.template_fields

    def test_construction_does_not_render_or_reject_unrendered_templates(self):
        op = _operator(to_timestamp=UNRENDERED)
        assert op.to_timestamp == UNRENDERED

    def test_dry_run_calls_compute_diff_not_apply_seek(self):
        admin = _Admin()
        diff = _diff()
        with mock.patch(HOOK, return_value=_hook(admin)):
            with mock.patch(COMPUTE, return_value=diff) as compute:
                with mock.patch(APPLY) as apply:
                    result = _operator(dry_run=True).execute({})
        apply.assert_not_called()
        kwargs = _compute_kw(compute.call_args)
        assert kwargs["admin"] is admin
        assert kwargs["group"] == GROUP
        assert kwargs["topic"] == TOPIC
        assert kwargs["mode"] == "to_timestamp"
        assert kwargs["value"] == EPOCH_MS
        assert result["diffs"][0]["topic"] == TOPIC
        assert result["diffs"][0]["partitions"][0]["delta"] == -40

    def test_apply_calls_apply_seek_with_the_computed_artifact(self):
        admin = _Admin()
        diff = _diff()
        with mock.patch(HOOK, return_value=_hook(admin)):
            with mock.patch(COMPUTE, return_value=diff):
                with mock.patch(APPLY) as apply:
                    _operator(dry_run=False).execute({})
        apply.assert_called_once()
        called_admin, called_payload = apply.call_args[0][:2]
        assert called_admin is admin
        assert called_payload["group"] == GROUP
        assert called_payload["topic"] == TOPIC
        assert called_payload["partitions"][0]["proposed"] == 40

    def test_multiple_topics_compute_a_diff_each(self):
        admin = _Admin()
        with mock.patch(HOOK, return_value=_hook(admin)):
            with mock.patch(COMPUTE, side_effect=[_diff("orders"), _diff("payments")]) as compute:
                with mock.patch(APPLY) as apply:
                    result = _operator(topics=["orders", "payments"], dry_run=True).execute({})
        apply.assert_not_called()
        assert compute.call_count == 2
        assert all(_compute_kw(c)["mode"] == "to_timestamp" for c in compute.call_args_list)
        assert [r["topic"] for r in result["diffs"]] == ["orders", "payments"]

    def test_hook_uses_kafka_config_id_and_get_conn_as_property(self):
        admin = _Admin()
        hook = _hook(admin)
        with mock.patch(HOOK, return_value=hook) as hook_cls:
            with mock.patch(COMPUTE, return_value=_diff()):
                with mock.patch(APPLY):
                    _operator(kafka_config_id="kafka_other").execute({})
        hook_cls.assert_called_once_with(kafka_config_id="kafka_other")
        # If execute called hook.get_conn(), _Admin would raise TypeError.

    def test_active_members_are_refused_before_any_seek(self):
        admin = _Admin(members=["member-1"])
        with mock.patch(HOOK, return_value=_hook(admin)):
            with mock.patch(COMPUTE) as compute:
                with mock.patch(APPLY) as apply:
                    with pytest.raises(AirflowException, match="active member"):
                        _operator().execute({})
        compute.assert_not_called()
        apply.assert_not_called()

    def test_execute_uses_to_timestamp_not_context(self):
        """A missing template_fields entry is the realistic bug. Execute must
        not silently substitute ``context['data_interval_start']`` for
        ``to_timestamp`` and break any DAG that passes a different value.
        """
        admin = _Admin()
        context = {"data_interval_start": dt.datetime(1999, 1, 1, tzinfo=dt.timezone.utc)}
        with mock.patch(HOOK, return_value=_hook(admin)):
            with mock.patch(COMPUTE, return_value=_diff()) as compute:
                with mock.patch(APPLY):
                    _operator(to_timestamp=str(EPOCH_MS)).execute(context)
        assert _compute_kw(compute.call_args)["value"] == EPOCH_MS

    def test_execute_logs_the_seek_line_int_parses(self):
        """INT greps task logs for ``seek: to_timestamp <epoch> (<raw>)``.

        Do not use pytest's ``caplog`` here: Airflow's pytest plugin replaces
        it with a structlog capture that imports ``airflow_shared``, which is
        not on the INT venv path. Patch the operator logger instead.
        """
        admin = _Admin()
        op = _operator(to_timestamp=ISO_Z)
        with mock.patch(HOOK, return_value=_hook(admin)):
            with mock.patch(COMPUTE, return_value=_diff()):
                with mock.patch(APPLY):
                    with mock.patch.object(op.log, "info") as log_info:
                        op.execute({})
        logged = "\n".join(
            call.args[1] if len(call.args) > 1 else str(call.args[0])
            for call in log_info.call_args_list
        )
        assert re.search(r"seek: to_timestamp \d+ \([^)]+\)", logged)

    def test_iso_z_value_is_passed_through_to_compute_diff(self):
        admin = _Admin()
        with mock.patch(HOOK, return_value=_hook(admin)):
            with mock.patch(COMPUTE, return_value=_diff()) as compute:
                with mock.patch(APPLY):
                    _operator(to_timestamp=ISO_Z).execute({})
        kwargs = _compute_kw(compute.call_args)
        assert kwargs["value"] == EPOCH_MS
        assert kwargs["value_raw"] == ISO_Z

    def test_missing_to_timestamp_raises_in_execute(self):
        with pytest.raises(AirflowException, match="to_timestamp is required"):
            _operator(to_timestamp="").execute({})

    def test_apply_drift_becomes_airflow_exception(self):
        admin = _Admin()
        with mock.patch(HOOK, return_value=_hook(admin)):
            with mock.patch(COMPUTE, return_value=_diff()):
                with mock.patch(APPLY, side_effect=RuntimeError("group moved")):
                    with pytest.raises(AirflowException, match="group moved"):
                        _operator(dry_run=False).execute({})
