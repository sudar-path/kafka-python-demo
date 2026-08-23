 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

ResetConsumerGroupOffsetsOperator
=================================

``ResetConsumerGroupOffsetsOperator`` resets a Kafka consumer group's
committed offsets to a point in time.

The operator takes a consumer ``group_id``, one or more ``topics``, and a
``to_timestamp`` (epoch millis, or timezone-aware ISO-8601). ``dry_run``
defaults to ``True`` so omitting it cannot mutate offsets: the task logs
the would-be seek and leaves the group unchanged.

::

    ResetConsumerGroupOffsetsOperator(
        task_id="rewind",
        group_id="etl_orders",
        topics=["orders"],
        to_timestamp="{{ data_interval_start }}",
        dry_run=True,
        kafka_config_id="kafka_default",
    )
