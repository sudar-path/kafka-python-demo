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

This module imports ``tools.offset_diff`` / ``tools.apply_offsets`` so the
number a reviewer approves and the number the task logs are one code path.
That is the packaging seam: seek arithmetic lives in this repo's CLI tools
(which must keep running without Airflow installed) and the operator calls
them rather than reimplementing the diff or the write.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import asdict
from typing import TYPE_CHECKING, Any, Sequence

from airflow.models import BaseOperator
from airflow.providers.apache.kafka.hooks.client import KafkaAdminClientHook

from tools.apply_offsets import apply_seek
from tools.offset_diff import compute_diff, render_table

if TYPE_CHECKING:
    from airflow.utils.context import Context


def _parse_to_timestamp(raw: str) -> int:
    """Accept epoch millis or timezone-aware ISO-8601; return epoch millis.

    Same acceptance rules as ``tools.offset_diff._parse_timestamp``, but raises
    ``ValueError`` instead of calling ``die()`` / ``sys.exit``.
    """
    if raw.isdigit():
        return int(raw)
    # datetime.fromisoformat() did not accept a 'Z' suffix until Python 3.11.
    text = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"to_timestamp {raw!r} is neither epoch millis nor ISO-8601 ({exc})"
        ) from exc
    if parsed.tzinfo is None:
        raise ValueError(
            f"to_timestamp {raw!r} has no timezone. Use e.g. "
            f"'{raw}Z' or '{raw}+00:00' -- a naive local time would silently "
            f"seek to the wrong place on a runner in another zone."
        )
    return int(parsed.timestamp() * 1000)


def _bootstrap_servers(hook: KafkaAdminClientHook) -> str:
    """Read ``bootstrap.servers`` from the connection extra, or ``""``."""
    try:
        extra = hook.get_connection(hook.kafka_config_id).extra_dejson
    except Exception:
        return ""
    servers = extra.get("bootstrap.servers", "")
    return servers if isinstance(servers, str) else ""


class ResetConsumerGroupOffsetsOperator(BaseOperator):
    """Reset a consumer group's committed offsets to a point in time.

        ResetConsumerGroupOffsetsOperator(
            task_id="rewind",
            group_id="...",
            topics=["..."],
            to_timestamp="{{ data_interval_start }}",
            dry_run=True,
            kafka_config_id="kafka_default",
        )

    Uses the shared ``kafka_default`` connection. If that connection carries
    ``group.id`` (the consumer path needs it), every admin call emits a
    rdkafka CONFWARN. That is a wart on the hook, not a reason to require a
    second connection just to silence the warning.

    :param group_id: consumer group whose committed offsets are reset.
    :param topics: topic name, or a sequence of topic names.
    :param to_timestamp: epoch millis string, or timezone-aware ISO-8601.
    :param dry_run: when True (the default), compute and log the would-be
        seek without writing offsets. Omitting it cannot mutate.
    :param kafka_config_id: the Airflow connection to use.
    """

    # PROV-003. Every parameter a DAG author might reasonably template must be
    # listed. Omitting one does not raise -- it silently passes the literal
    # "{{ ... }}" string through, which is worse than a failure.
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
        topics: Sequence[str] | str,
        to_timestamp: str,
        dry_run: bool = True,
        kafka_config_id: str = "kafka_default",
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.group_id = group_id
        self.topics = topics
        self.to_timestamp = to_timestamp
        self.dry_run = dry_run
        self.kafka_config_id = kafka_config_id

    def execute(self, context: Context) -> dict[str, Any]:
        # Validate in execute(), not __init__(): templated fields are not
        # rendered yet at construction time, so a check there would inspect the
        # literal "{{ ... }}" string and reject a perfectly valid DAG.
        group_id = (self.group_id or "").strip()
        if not group_id:
            raise ValueError("group_id is required")

        raw_topics = [self.topics] if isinstance(self.topics, str) else list(self.topics)
        topics = [t.strip() for t in raw_topics if isinstance(t, str) and t.strip()]
        if not topics:
            raise ValueError("topics is required")

        if self.to_timestamp is None or not str(self.to_timestamp).strip():
            raise ValueError("to_timestamp is required")
        raw_ts = self.to_timestamp if isinstance(self.to_timestamp, str) else str(self.to_timestamp)
        epoch_ms = _parse_to_timestamp(raw_ts.strip())

        hook = KafkaAdminClientHook(kafka_config_id=self.kafka_config_id)
        admin = hook.get_conn
        bootstrap = _bootstrap_servers(hook)

        diffs = []
        for topic in topics:
            diff = compute_diff(
                admin,
                group=group_id,
                topic=topic,
                mode="to_timestamp",
                value=epoch_ms,
                value_raw=raw_ts,
                bootstrap=bootstrap,
            )
            self.log.info(render_table(diff))
            if not self.dry_run:
                apply_seek(admin, asdict(diff))
            diffs.append(asdict(diff))
        return {"diffs": diffs}
