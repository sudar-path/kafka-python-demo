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

import inspect
import re
from contextlib import contextmanager
from dataclasses import asdict
from unittest import mock

import pytest

from airflow.providers.apache.kafka.operators.reset_offsets import (
    ResetConsumerGroupOffsetsOperator,
)
from tools.offset_diff import OffsetDiff, PartitionDiff

HOOK = "airflow.providers.apache.kafka.operators.reset_offsets.KafkaAdminClientHook"
COMPUTE = "airflow.providers.apache.kafka.operators.reset_offsets.compute_diff"
APPLY = "airflow.providers.apache.kafka.operators.reset_offsets.apply_seek"

EPOCH_MS = 1767225600000
ISO_Z = "2026-01-01T00:00:00Z"
ISO_OFFSET = "2026-01-01T00:00:00+00:00"
# Airflow 3 renders a datetime via str() with a space, not T.
ISO_SPACE = "2026-01-01 00:00:00+00:00"
NAIVE_ISO = "2026-01-01T00:00:00"
UNRENDERED = "{{ data_interval_start }}"


def _sample_diff(*, group: str = "payments-reconciler", topic: str = "payments.events") -> OffsetDiff:
    return OffsetDiff(
        schema_version=1,
        generated_at="2026-08-23T00:00:00+00:00",
        group=group,
        topic=topic,
        bootstrap="localhost:9092",
        mode={"kind": "to_timestamp", "value": EPOCH_MS, "value_raw": ISO_Z},
        partitions=[
            PartitionDiff(
                partition=0,
                earliest=0,
                latest=100,
                current=80,
                proposed=50,
                delta=-30,
                lag_before=20,
                lag_after=50,
                direction="rewind",
            )
        ],
        totals={
            "messages_replayed": 30,
            "messages_skipped": 0,
            "lag_before": 20,
            "lag_after": 50,
        },
    )


def _operator(**overrides):
    kwargs = {
        "task_id": "rewind",
        "group_id": "payments-reconciler",
        "topics": ["payments.events"],
        "to_timestamp": str(EPOCH_MS),
    }
    kwargs.update(overrides)
    return ResetConsumerGroupOffsetsOperator(**kwargs)


def _compute_kw(call) -> dict:
    """Read compute_diff args whether they were positional or keyword."""
    names = ("admin", "group", "topic", "mode", "value", "value_raw")
    out = dict(call.kwargs)
    for i, name in enumerate(names):
        if i < len(call.args) and name not in out:
            out[name] = call.args[i]
    return out


def _apply_args(call):
    admin = call.args[0] if call.args else call.kwargs.get("admin")
    artifact = call.args[1] if len(call.args) > 1 else call.kwargs.get("diff")
    return admin, artifact


@contextmanager
def _patched():
    """Patch hook / compute_diff / apply_seek where the operator imports them.

    ``hook.get_conn`` is a non-callable sentinel so ``hook.get_conn()`` (a
    call, not a property) raises TypeError instead of silently succeeding.
    """
    admin = object()
    hook = mock.Mock()
    hook.get_conn = admin
    with (
        mock.patch(HOOK) as hook_cls,
        mock.patch(COMPUTE) as compute,
        mock.patch(APPLY) as apply,
    ):
        hook_cls.return_value = hook

        def _compute(admin_arg, group, topic, **kwargs):
            return _sample_diff(group=group, topic=topic)

        compute.side_effect = _compute
        yield hook_cls, hook, admin, compute, apply


class TestResetConsumerGroupOffsetsOperator:
    def test_constructs_with_required_args_and_dry_run_defaults_true(self):
        op = _operator()
        assert op.group_id == "payments-reconciler"
        assert op.topics == ["payments.events"]
        assert op.to_timestamp == str(EPOCH_MS)
        assert op.dry_run is True
        assert op.kafka_config_id == "kafka_default"

    def test_template_fields_cover_templatable_args(self):
        """PROV-003 as a unit test as well as a lint rule.

        The lint rule proves ``template_fields`` exists. This proves the right
        things are IN it. Leave ``to_timestamp`` out and
        ``{{ data_interval_start }}`` arrives as a literal string; nothing
        errors, and the feature does not exist.
        """
        op = _operator()
        for field in ("group_id", "topics", "to_timestamp", "kafka_config_id"):
            assert field in op.template_fields

    def test_dry_run_calls_compute_diff_not_apply_seek(self):
        op = _operator()
        with _patched() as (_hook_cls, _hook, admin, compute, apply):
            result = op.execute({})

        compute.assert_called_once()
        kwargs = _compute_kw(compute.call_args)
        assert kwargs["admin"] is admin
        assert kwargs["group"] == "payments-reconciler"
        assert kwargs["topic"] == "payments.events"
        assert kwargs["mode"] == "to_timestamp"
        assert kwargs["value"] == EPOCH_MS
        assert kwargs["value_raw"] == str(EPOCH_MS)
        apply.assert_not_called()
        assert "diffs" in result
        assert result["diffs"][0] == asdict(
            _sample_diff(group="payments-reconciler", topic="payments.events")
        )

    def test_apply_calls_apply_seek_once_per_topic_with_a_dict(self):
        op = _operator(topics=["orders", "payments"], dry_run=False)
        with _patched() as (_hook_cls, _hook, admin, compute, apply):
            result = op.execute({})

        assert compute.call_count == 2
        assert [_compute_kw(c)["topic"] for c in compute.call_args_list] == ["orders", "payments"]
        assert all(_compute_kw(c)["mode"] == "to_timestamp" for c in compute.call_args_list)
        assert apply.call_count == 2
        for call, topic in zip(apply.call_args_list, ("orders", "payments")):
            got_admin, artifact = _apply_args(call)
            assert got_admin is admin
            assert isinstance(artifact, dict)
            assert artifact["topic"] == topic
            assert artifact["group"] == "payments-reconciler"
            assert "partitions" in artifact
        assert len(result["diffs"]) == 2

    def test_hook_uses_kafka_config_id_and_get_conn_as_property(self):
        """Patch the hook where the operator imports it, not at the hooks
        package. A patch one module off never intercepts the call.

        AdminClient is ``hook.get_conn`` (property), not ``hook.get_conn()``.
        """
        op = _operator(kafka_config_id="kafka_other")
        with _patched() as (hook_cls, _hook, admin, compute, _apply):
            op.execute({})
        hook_cls.assert_called_once_with(kafka_config_id="kafka_other")
        assert _compute_kw(compute.call_args)["admin"] is admin

    def test_unrendered_template_constructs_but_execute_raises(self):
        """Templated fields are not rendered at construction time. Validating
        in ``__init__`` would reject a perfectly valid DAG.
        """
        op = _operator(to_timestamp=UNRENDERED)
        assert op.to_timestamp == UNRENDERED
        with _patched() as (_hook_cls, _hook, _admin, compute, apply):
            with pytest.raises((ValueError, TypeError)):
                op.execute({})
            compute.assert_not_called()
            apply.assert_not_called()

    def test_epoch_millis_string_is_parsed(self):
        op = _operator(to_timestamp=str(EPOCH_MS))
        with _patched() as (_hook_cls, _hook, _admin, compute, _apply):
            op.execute({})
        kw = _compute_kw(compute.call_args)
        assert kw["value"] == EPOCH_MS
        assert kw["value_raw"] == str(EPOCH_MS)

    def test_iso_with_z_is_parsed(self):
        op = _operator(to_timestamp=ISO_Z)
        with _patched() as (_hook_cls, _hook, _admin, compute, _apply):
            op.execute({})
        kw = _compute_kw(compute.call_args)
        assert kw["value"] == EPOCH_MS
        assert kw["value_raw"] == ISO_Z

    def test_iso_with_offset_matches_data_interval_start(self):
        """``{{ data_interval_start }}`` renders as timezone-aware ISO with an
        offset, not a ``Z`` suffix. Accepting only ``Z`` would pass unit tests
        that use ``Z`` and fail the only DagRun that matters.
        """
        op = _operator(to_timestamp=ISO_OFFSET)
        with _patched() as (_hook_cls, _hook, _admin, compute, _apply):
            op.execute({})
        kw = _compute_kw(compute.call_args)
        assert kw["value"] == EPOCH_MS
        assert kw["value_raw"] == ISO_OFFSET

    def test_iso_with_space_separator_is_parsed(self):
        """``str(datetime)`` uses a space, not ``T``. Airflow 3's default
        ``{{ data_interval_start }}`` can look like this.
        """
        op = _operator(to_timestamp=ISO_SPACE)
        with _patched() as (_hook_cls, _hook, _admin, compute, _apply):
            op.execute({})
        assert _compute_kw(compute.call_args)["value"] == EPOCH_MS

    def test_naive_iso_is_rejected_at_execute(self):
        """A naive local time seeks to the wrong place on a runner in another
        zone, and does it silently. Refuse rather than guess UTC.
        """
        op = _operator(to_timestamp=NAIVE_ISO)
        with _patched() as (_hook_cls, _hook, _admin, compute, apply):
            with pytest.raises((ValueError, TypeError)):
                op.execute({})
            compute.assert_not_called()
            apply.assert_not_called()

    def test_empty_group_id_rejected_at_execute_not_init(self):
        op = _operator(group_id="")
        with _patched() as (_hook_cls, _hook, _admin, compute, apply):
            with pytest.raises((ValueError, TypeError)):
                op.execute({})
            compute.assert_not_called()
            apply.assert_not_called()

    def test_whitespace_group_id_rejected_at_execute(self):
        op = _operator(group_id="   ")
        with _patched() as (_hook_cls, _hook, _admin, compute, apply):
            with pytest.raises((ValueError, TypeError)):
                op.execute({})
            compute.assert_not_called()

    def test_empty_topics_list_rejected_at_execute_not_init(self):
        op = _operator(topics=[])
        with _patched() as (_hook_cls, _hook, _admin, compute, apply):
            with pytest.raises((ValueError, TypeError)):
                op.execute({})
            compute.assert_not_called()
            apply.assert_not_called()

    def test_empty_topics_string_rejected_at_execute(self):
        """``topics=""`` must not become ``for topic in topics`` over no
        characters, and must not be treated as a one-element list of ``""``.
        """
        op = _operator(topics="")
        with _patched() as (_hook_cls, _hook, _admin, compute, apply):
            with pytest.raises((ValueError, TypeError)):
                op.execute({})
            compute.assert_not_called()
            apply.assert_not_called()

    def test_topics_string_is_one_topic_not_characters(self):
        """A DAG author will write ``topics="payments.events"``. Iterating a
        string walks characters and would call compute_diff 15 times.
        """
        op = _operator(topics="payments.events")
        with _patched() as (_hook_cls, _hook, _admin, compute, _apply):
            op.execute({})
        compute.assert_called_once()
        assert _compute_kw(compute.call_args)["topic"] == "payments.events"

    def test_execute_uses_to_timestamp_not_context(self):
        """The product is the templated field. Reading
        ``context['data_interval_start']`` would ignore a rendered
        ``to_timestamp`` and break any DAG that passes a different value.
        """
        op = _operator(to_timestamp=str(EPOCH_MS))
        with _patched() as (_hook_cls, _hook, _admin, compute, _apply):
            op.execute({"data_interval_start": "1999-01-01T00:00:00+00:00"})
        kw = _compute_kw(compute.call_args)
        assert kw["value"] == EPOCH_MS
        assert kw["value_raw"] == str(EPOCH_MS)

    def test_execute_logs_render_table_seek_line(self):
        """INT greps task logs for ``seek: to_timestamp <epoch> (<raw>)``.
        That line comes from ``render_table`` only when ``value_raw`` differs
        from the resolved epoch -- so the operator must pass the original
        string through, not just the millis.
        """
        op = _operator(to_timestamp=ISO_Z)
        with _patched() as (_hook_cls, _hook, _admin, compute, _apply):
            with mock.patch.object(op.log, "info") as log_info:
                op.execute({})
        logged = "\n".join(str(c.args[0]) for c in log_info.call_args_list if c.args)
        assert re.search(r"seek: to_timestamp \d+ \([^)]+\)", logged)
        kw = _compute_kw(compute.call_args)
        assert kw["value_raw"] == ISO_Z
        assert kw["value"] == EPOCH_MS

    def test_operator_does_not_reimplement_or_call_forbidden_admin_apis(self):
        """compute_diff / apply_seek must be the ones from tools/, and the
        operator must not call list_groups() or list_topics(topic=).
        """
        import airflow.providers.apache.kafka.operators.reset_offsets as mod

        from tools import apply_offsets, offset_diff

        assert mod.compute_diff is offset_diff.compute_diff
        assert mod.apply_seek is apply_offsets.apply_seek
        source = inspect.getsource(mod)
        assert "list_groups(" not in source
        assert "list_topics(topic" not in source
