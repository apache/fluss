// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use fluss::client::FlussAdmin;

/// Progress after a committed bootstrap. Persist both fields with the sink output.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UnionReadCheckpoint {
    /// Identity of the frozen boundary, exact filter, ordered output columns, and discovery mode.
    pub view_digest: [u8; 32],
    /// Next unread offset per bucket, including advances from empty output batches.
    #[serde(with = "offset_entries")]
    pub next_offsets: HashMap<TableBucket, i64>,
}

// Only a confirmed deletion can explain an original bucket missing from the checkpoint.
// Additional live buckets must still satisfy the subscription's scope and pruning.
pub(super) async fn validate_offsets(
    context: &FlussLakeReadContext,
    admin: &FlussAdmin,
    original: &HashMap<TableBucket, i64>,
    restored: &mut HashMap<TableBucket, i64>,
    discovery: Option<&discovery::Discovery>,
) -> Result<HashMap<TableBucket, i64>> {
    let partitioned = !context.partition_keys().is_empty();
    for (b, o) in restored.iter() {
        if *o < 0
            || b.table_id() != context.table_id()
            || b.bucket_id() < 0
            || b.partition_id().is_some_and(|id| id < 0)
            || partitioned != b.partition_id().is_some()
            || match original.get(b) {
                Some(min) => o < min,
                None => discovery.is_none(),
            }
        {
            return Err(FlussLakeError::InvalidReadContext(format!(
                "invalid follow checkpoint for bucket {b} at {o}"
            )));
        }
    }
    let mut retired = HashMap::new();
    if original.len() == restored.len() && original.keys().all(|b| restored.contains_key(b)) {
        return Ok(retired);
    }
    let omitted =
        || FlussLakeError::InvalidReadContext("follow checkpoint omits a live bucket".into());
    if !partitioned {
        return Err(omitted());
    }
    let live = admin
        .list_partition_infos(context.table_path())
        .await
        .map_err(|e| execution_client_error("check checkpoint partitions", e))?;
    context.validate_table(
        &admin
            .get_table_info(context.table_path())
            .await
            .map_err(|e| execution_client_error("recheck follow table", e))?,
    )?;
    let ids: HashSet<_> = live.iter().map(|p| p.get_partition_id()).collect();
    if original
        .keys()
        .any(|b| !restored.contains_key(b) && ids.contains(&b.partition_id().unwrap()))
    {
        return Err(omitted());
    }
    if let Some(d) = discovery {
        let selected = d.selected_buckets(live)?;
        for (bucket, offset) in restored.iter() {
            if !ids.contains(&bucket.partition_id().unwrap()) {
                retired.insert(bucket.clone(), *offset);
            } else if !selected.contains(bucket) {
                return Err(FlussLakeError::InvalidReadContext(format!(
                    "checkpoint bucket {bucket} is outside the discovery scope"
                )));
            }
        }
        restored.retain(|b, _| !retired.contains_key(b));
    }
    Ok(retired)
}

mod offset_entries {
    use super::*;
    use serde::{Deserializer, Serializer};
    pub(super) fn serialize<S: Serializer>(
        value: &HashMap<TableBucket, i64>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(value.iter())
    }
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<HashMap<TableBucket, i64>, D::Error> {
        let mut result = HashMap::new();
        for (bucket, offset) in Vec::<(TableBucket, i64)>::deserialize(deserializer)? {
            if result.insert(bucket, offset).is_some() {
                return Err(serde::de::Error::custom("duplicate checkpoint bucket"));
            }
        }
        Ok(result)
    }
}
