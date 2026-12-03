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

"""Consumer offsets through Python objects, real RPC, and both scan formats."""

import asyncio
import uuid

import pyarrow as pa
import pytest

import fluss


def successful(result):
    assert result.request.status == "success", result.request.message
    assert all(value.status == "success" for value in result.buckets.values())


@pytest.mark.asyncio
async def test_undelivered_poll_cannot_advance_committed_offset(connection, admin):
    group = "delivery-" + uuid.uuid4().hex
    path = fluss.TablePath("fluss", "delivery_" + uuid.uuid4().hex)
    schema = pa.schema([("d", pa.date32())])
    await admin.create_table(
        path, fluss.TableDescriptor(fluss.Schema(schema), bucket_count=1)
    )
    table = await connection.get_table(path)
    bucket = fluss.TableBucket((await admin.get_table_info(path)).table_id, 0)
    writer = table.new_append().create_writer()
    # Arrow supports year zero; conversion to datetime.date fails after the native poll.
    dates = pa.array([-719528], type=pa.int32()).cast(pa.date32())
    writer.write_arrow_batch(pa.record_batch([dates], schema=schema))
    await writer.flush()

    async def restore(arrow=False):
        scan = table.new_scan().with_consumer_group(group)
        scanner = await (scan.create_record_batch_log_scanner() if arrow else scan.create_log_scanner())
        scanner.subscribe_from_committed([bucket])
        return scanner

    scanner = await restore()
    with pytest.raises(ValueError, match="year 0"):
        await scanner.poll(5000)
    with pytest.raises(fluss.FlussError, match="recreate"):
        scanner.commit_async(successful)
    with pytest.raises(fluss.FlussError, match="recreate"):
        await scanner.poll(100)
    assert (await admin.get_consumer_offsets(group, [bucket]))[bucket] is None

    # Cancel after starting the native poll, before its result reaches the task.
    abandoned = await restore(arrow=True)
    task = asyncio.create_task(abandoned.poll_record_batch(5000))
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(fluss.FlussError, match="recreate"):
        abandoned.commit_sync()

    scanner = await restore(arrow=True)
    assert [b.base_offset for b in await scanner.poll_record_batch(5000)] == [0]
    successful(scanner.commit_sync())
    saved = await admin.get_consumer_offsets(group, [bucket])
    assert saved[bucket].offset == 1
    await admin.drop_table(path)
