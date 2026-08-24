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
"""Reset a Kafka consumer group to a point in time.

PACKAGING SEAM. This operator imports ``compute_diff`` and ``apply_seek`` from
``tools/`` so the number a reviewer approves and the number a task logs come
from one code path. ``tools/`` lives in this checkout, not in the provider
wheel: INT sets ``PYTHONPATH`` to the repo root, and STAG drops a ``.pth``.
That is a workaround, not the upstreaming shape -- the CLI tools must keep
running on a laptop with no Airflow installed.

KAFKA-004: the operator reuses ``kafka_default`` rather than requiring a
second connection to silence the ``group.id`` CONFWARN. The warning is noise,
not a defect; a dedicated admin connection would split config from the
consumer path and they would quietly diverge.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import asdict
from typing import TYPE_CHECKING, Any, Sequence

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator
from airflow.providers.apache.kafka.hooks.client import KafkaAdminClientHook

from tools.apply_offsets import apply_seek
from tools.offset_diff import compute_diff, render_table

if TYPE_CHECKING:
    from airflow.utils.context import Context


def _parse_to_timestamp(raw: str) -> int:
    """Accept epoch millis or timezone-aware ISO-8601; return epoch millis."""
    if raw.isdigit() or (raw.startswith("-") and raw[1:].isdigit()):
        return int(raw)
    normalised = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    try:
        parsed = dt.datetime.fromisoformat(normalised)
    except ValueError as exc:
        raise AirflowException(
            f"to_timestamp {raw!r} is neither epoch millis nor ISO-8601 ({exc})"
        ) from exc
    if parsed.tzinfo is None:
        raise AirflowException(
            f"to_timestamp {raw!r} has no timezone. Use e.g. "
            f"'{raw}Z' or '{raw}+00:00' -- a naive local time would silently "
            "seek to the wrong place on a runner in another zone."
        )
    return int(parsed.timestamp() * 1000)


def _bootstrap_servers(hook: KafkaAdminClientHook) -> str:
    extra = hook.get_connection(hook.kafka_config_id).extra_dejson
    return extra.get("bootstrap.servers", "") or ""


class ResetConsumerGroupOffsetsOperator(BaseOperator):
    """Preview or apply a point-in-time consumer-group offset reset.

    A DAG author specifies the group, topic(s), and target time. The default
    is a dry run: the task logs the per-partition diff and does not mutate
    committed offsets. Set ``dry_run=False`` only after reviewing that preview.

        ResetConsumerGroupOffsetsOperator(
            task_id="preview_rewind",
            group_id="etl_orders",
            topics=["orders"],
            to_timestamp="{{ data_interval_start }}",
            dry_run=True,
        )

    :param group_id: consumer group whose offsets will be reset.
    :param topics: topic name, or list of topic names, to reset within the group.
    :param to_timestamp: epoch millis string, or timezone-aware ISO-8601.
    :param kafka_config_id: the Airflow connection to use.
    :param dry_run: when True (the default), compute and log the would-be
        seek and leave Kafka state unchanged.
    """

    template_fields: Sequence[str] = (
        "group_id",
        "topics",
        "to_timestamp",
        "kafka_config_id",
    )
    ui_color = "#e8f5e9"

    def __init__(
        self,
        *,
        group_id: str,
        topics: str | Sequence[str],
        to_timestamp: str,
        kafka_config_id: str = "kafka_default",
        dry_run: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.group_id = group_id
        self.topics = topics
        self.to_timestamp = to_timestamp
        self.kafka_config_id = kafka_config_id
        self.dry_run = dry_run

    def _topic_list(self) -> list[str]:
        if isinstance(self.topics, str):
            return [self.topics]
        return [str(t) for t in self.topics]

    def _require_empty_group(self, admin: Any) -> None:
        """Refuse to seek while the group has active members.

        ``alter_consumer_group_offsets`` fails (or races) when consumers are
        still in the group. Fail here with a clear error instead.
        """
        futures = admin.describe_consumer_groups(
            [self.group_id], request_timeout=10
        )
        try:
            desc = futures[self.group_id].result()
        except Exception as exc:
            msg = str(exc).lower()
            if "unknown" in msg or "not found" in msg:
                return
            raise AirflowException(
                f"could not describe consumer group {self.group_id!r}: {exc}"
            ) from exc
        members = getattr(desc, "members", None) or ()
        if members:
            raise AirflowException(
                f"consumer group {self.group_id!r} has {len(members)} active "
                "member(s); stop the consumers before resetting offsets"
            )

    def execute(self, context: Context) -> dict[str, Any]:
        # Validate in execute(), not __init__(): templated fields are not
        # rendered yet at construction time, so a check there would inspect the
        # literal "{{ ... }}" string and reject a perfectly valid DAG.
        if self.group_id is None or not str(self.group_id).strip():
            raise AirflowException("group_id is required")
        topics = self._topic_list()
        if not topics:
            raise AirflowException("topics is required")
        if self.to_timestamp is None or (
            isinstance(self.to_timestamp, str) and not str(self.to_timestamp).strip()
        ):
            raise AirflowException("to_timestamp is required")

        if isinstance(self.to_timestamp, dt.datetime):
            parsed = self.to_timestamp
            if parsed.tzinfo is None:
                raise AirflowException(
                    f"to_timestamp {parsed!r} has no timezone. Use a "
                    "timezone-aware datetime."
                )
            epoch_ms = int(parsed.timestamp() * 1000)
            raw_ts = parsed.isoformat()
        else:
            raw_ts = str(self.to_timestamp).strip()
            epoch_ms = _parse_to_timestamp(raw_ts)

        hook = KafkaAdminClientHook(kafka_config_id=self.kafka_config_id)
        # KafkaAdminClientHook.get_conn is a cached_property, not a method.
        admin = hook.get_conn
        self._require_empty_group(admin)
        bootstrap = _bootstrap_servers(hook)

        diffs: list[dict[str, Any]] = []
        for topic in topics:
            try:
                diff = compute_diff(
                    admin,
                    group=self.group_id,
                    topic=topic,
                    mode="to_timestamp",
                    value=epoch_ms,
                    value_raw=raw_ts,
                    bootstrap=bootstrap,
                )
            except SystemExit as exc:
                raise AirflowException(
                    f"offset diff failed for group {self.group_id!r} "
                    f"topic {topic!r}: {exc}"
                ) from exc
            self.log.info("%s", render_table(diff))
            payload = asdict(diff)
            payload["no_change"] = diff.no_change
            if not self.dry_run:
                try:
                    apply_seek(admin, payload)
                except RuntimeError as exc:
                    raise AirflowException(str(exc)) from exc
            diffs.append(payload)
        return {"diffs": diffs}
