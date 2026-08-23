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
"""Example DAG: rewind a consumer group to ``data_interval_start``.

INT copies this file into Airflow ``dags/`` and runs
``airflow dags test example_kafka_reset_offsets``. STAG never mutates:
``dry_run=True`` is set explicitly so omitting it cannot become a write.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

from airflow import DAG
from airflow.providers.apache.kafka.operators.reset_offsets import (
    ResetConsumerGroupOffsetsOperator,
)

GROUP = os.environ.get("GROUP", "payments-reconciler")
TOPIC = os.environ.get("TOPIC", "payments.events")

with DAG(
    dag_id="example_kafka_reset_offsets",
    start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["example", "kafka"],
) as dag:
    ResetConsumerGroupOffsetsOperator(
        task_id="rewind",
        group_id=GROUP,
        topics=[TOPIC],
        to_timestamp="{{ data_interval_start }}",
        dry_run=True,
    )
