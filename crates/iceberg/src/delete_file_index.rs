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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, RwLock};

use futures::StreamExt;
use futures::channel::mpsc::{Sender, channel};
use tokio::sync::Notify;

use crate::runtime::Runtime;
use crate::scan::{DeleteFileContext, FileScanTaskDeleteFile};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, Datum, PrimitiveLiteral, PrimitiveType, Struct,
};
use crate::{Error, ErrorKind, Result};

// Iceberg field ID for the `file_path` column in position delete files.
pub(crate) const POSITION_DELETE_FILE_PATH_FIELD_ID: i32 = 2147483546;

/// Infers the single data file a position delete file targets from its `file_path` bounds.
///
/// Matches Iceberg Java's `DeleteFileUtil.referencedDataFile(DeleteFile)` heuristic: if the lower
/// and upper bounds for the `file_path` column are present and equal, the delete file targets a
/// single data file.
pub(crate) fn try_infer_single_referenced_data_file_from_bounds(
    delete_file: &DataFile,
) -> Option<String> {
    let lower = delete_file
        .lower_bounds()
        .get(&POSITION_DELETE_FILE_PATH_FIELD_ID)?;
    let upper = delete_file
        .upper_bounds()
        .get(&POSITION_DELETE_FILE_PATH_FIELD_ID)?;

    if lower != upper {
        return None;
    }

    let bytes = lower.to_bytes().ok()?;
    let path = std::str::from_utf8(bytes.as_ref()).ok()?;
    Some(path.to_string())
}

/// Returns the single data file a (non-DV) position delete file applies to, if it is file-scoped.
///
/// Mirrors Iceberg Java's `ContentFileUtil.referencedDataFile`: an explicit `referenced_data_file`
/// wins; otherwise equal lower and upper `file_path` bounds identify the data file.
fn referenced_data_file_location(delete_file: &DataFile) -> Option<String> {
    if let Some(path) = delete_file.referenced_data_file_ref() {
        return Some(path.to_string());
    }
    try_infer_single_referenced_data_file_from_bounds(delete_file)
}

/// Whether a position delete file is a deletion vector (Iceberg Java's `ContentFileUtil.isDV`).
fn is_dv(delete_file: &DataFile) -> bool {
    delete_file.file_format() == DataFileFormat::Puffin
}

/// Returns the string value of a `file_path` bound, or `None` if the bound is not a string.
fn string_bound(bound: &Datum) -> Option<&str> {
    match (bound.data_type(), bound.literal()) {
        (PrimitiveType::String, PrimitiveLiteral::String(value)) => Some(value),
        _ => None,
    }
}

/// Returns whether a range-scoped position delete file may contain deletes for the data file.
///
/// Iceberg Java applies every partition-level position delete to every data file in the
/// partition. This additionally uses the `file_path` bounds to prove that the data file is outside
/// the delete file's path range. Missing or incompatible metrics fail open so that scan planning
/// never drops an applicable delete. It compares borrowed strings and does not allocate.
fn can_contain_pos_deletes_for_file(data_file_path: &str, delete_file: &DataFile) -> bool {
    if let Some(referenced_data_file) = delete_file.referenced_data_file_ref() {
        return referenced_data_file == data_file_path;
    }

    let (Some(lower), Some(upper)) = (
        delete_file
            .lower_bounds()
            .get(&POSITION_DELETE_FILE_PATH_FIELD_ID),
        delete_file
            .upper_bounds()
            .get(&POSITION_DELETE_FILE_PATH_FIELD_ID),
    ) else {
        return true;
    };
    let (Some(lower), Some(upper)) = (string_bound(lower), string_bound(upper)) else {
        return true;
    };
    if lower > upper {
        return true;
    }

    lower <= data_file_path && data_file_path <= upper
}

fn may_contain_null(file: &DataFile, field_id: i32) -> bool {
    file.null_value_counts()
        .get(&field_id)
        .is_none_or(|count| *count > 0)
}

/// Returns whether an equality delete file may contain a row that matches the data file.
///
/// File metrics are used only to prove that a match is impossible. Missing or incompatible
/// metrics fail open so that scan planning never drops a delete that may apply.
pub(crate) fn can_contain_eq_deletes_for_file(
    data_file: &DataFile,
    delete_file: &DataFile,
) -> bool {
    let Some(equality_ids) = delete_file.equality_ids.as_deref() else {
        return true;
    };

    for &field_id in equality_ids {
        if may_contain_null(data_file, field_id) && may_contain_null(delete_file, field_id) {
            // Null equals null for equality deletes, so this field may match.
            continue;
        }

        let (Some(data_lower), Some(data_upper), Some(delete_lower), Some(delete_upper)) = (
            data_file.lower_bounds().get(&field_id),
            data_file.upper_bounds().get(&field_id),
            delete_file.lower_bounds().get(&field_id),
            delete_file.upper_bounds().get(&field_id),
        ) else {
            continue;
        };

        if matches!(
            data_lower.partial_cmp(delete_upper),
            Some(Ordering::Greater)
        ) || matches!(
            delete_lower.partial_cmp(data_upper),
            Some(Ordering::Greater)
        ) {
            return false;
        }
    }

    true
}

/// Index of delete files
#[derive(Debug, Clone)]
pub(crate) struct DeleteFileIndex {
    state: Arc<RwLock<DeleteFileIndexState>>,
}

#[derive(Debug)]
enum DeleteFileIndexState {
    Populating(Arc<Notify>),
    /// Boxed: the populated index is far larger than the other states.
    Populated(Box<PopulatedDeleteFileIndex>),
    /// Building the index failed. [`Error`] is not `Clone`, so the kind and message are kept and
    /// a fresh error is returned to every caller.
    Failed {
        kind: ErrorKind,
        message: String,
    },
}

impl DeleteFileIndexState {
    fn failed(error: &Error) -> Self {
        Self::Failed {
            kind: error.kind(),
            message: error.message().to_string(),
        }
    }
}

/// One delete file in the index: lookup metadata plus an interned scan descriptor.
///
/// `descriptor` is built once when the index is populated. Lookups clone the [`Arc`]
/// onto each matching [`crate::scan::FileScanTask`] instead of cloning the path string.
#[derive(Debug, Clone)]
struct IndexedDelete {
    ctx: Arc<DeleteFileContext>,
    descriptor: Arc<FileScanTaskDeleteFile>,
}

impl IndexedDelete {
    fn from_ctx(ctx: DeleteFileContext) -> Self {
        let ctx = Arc::new(ctx);
        let descriptor = Arc::new(FileScanTaskDeleteFile::from(ctx.as_ref()));
        Self { ctx, descriptor }
    }

    fn data_sequence_number(&self) -> Option<i64> {
        self.ctx.manifest_entry.sequence_number()
    }

    fn delete_file(&self) -> &DataFile {
        self.ctx.manifest_entry.data_file()
    }
}

/// Delete files sorted by data sequence number, so the ones that apply to a data file are a
/// suffix found by binary search instead of a scan. Mirrors Iceberg Java's
/// `DeleteFileIndex.PositionDeletes` and `DeleteFileIndex.EqualityDeletes`.
#[derive(Debug, Default)]
struct SeqSortedDeletes {
    seqs: Vec<Option<i64>>,
    files: Vec<IndexedDelete>,
}

impl SeqSortedDeletes {
    fn from_unsorted(mut files: Vec<IndexedDelete>) -> Self {
        // Stable, so files with equal sequence numbers keep their manifest order.
        files.sort_by_key(IndexedDelete::data_sequence_number);
        let seqs = files
            .iter()
            .map(IndexedDelete::data_sequence_number)
            .collect();
        Self { seqs, files }
    }

    /// Deletes with a data sequence number `>= seq` (position deletes and DVs).
    /// `None` means the data file's sequence number is unknown, so every delete applies.
    fn at_or_after(&self, seq: Option<i64>) -> &[IndexedDelete] {
        match seq {
            None => &self.files,
            Some(seq) => &self.files[self.seqs.partition_point(|s| *s < Some(seq))..],
        }
    }

    /// Deletes with a data sequence number `> seq` (equality deletes).
    /// `None` means the data file's sequence number is unknown, so every delete applies.
    fn after(&self, seq: Option<i64>) -> &[IndexedDelete] {
        match seq {
            None => &self.files,
            Some(seq) => &self.files[self.seqs.partition_point(|s| *s <= Some(seq))..],
        }
    }
}

/// Deletes keyed by partition spec id, then partition tuple (Iceberg Java's `PartitionMap`).
/// Nested so that a lookup borrows the data file's partition instead of cloning it into a key.
type PartitionMap<T> = HashMap<i32, HashMap<Struct, T>>;

fn get_for_partition<'a, T>(map: &'a PartitionMap<T>, data_file: &DataFile) -> Option<&'a T> {
    map.get(&data_file.partition_spec_id())?
        .get(data_file.partition())
}

fn finish_partition_map(map: PartitionMap<Vec<IndexedDelete>>) -> PartitionMap<SeqSortedDeletes> {
    map.into_iter()
        .map(|(spec_id, partitions)| {
            let partitions = partitions
                .into_iter()
                .map(|(partition, files)| (partition, SeqSortedDeletes::from_unsorted(files)))
                .collect();
            (spec_id, partitions)
        })
        .collect()
}

/// Delete files indexed for lookup by data file, with the same layout and rules as Iceberg Java's
/// `DeleteFileIndex`.
#[derive(Debug)]
pub(crate) struct PopulatedDeleteFileIndex {
    /// Equality deletes written with an unpartitioned spec; they apply to every data file.
    global_equality_deletes: SeqSortedDeletes,
    eq_deletes_by_partition: PartitionMap<SeqSortedDeletes>,
    /// Position deletes that are not file-scoped (they may cover several data files).
    pos_deletes_by_partition: PartitionMap<SeqSortedDeletes>,
    /// File-scoped position deletes, keyed by the data file they apply to.
    pos_deletes_by_path: HashMap<String, SeqSortedDeletes>,
    /// Deletion vectors, keyed by their referenced data file. At most one per data file.
    dv_by_path: HashMap<String, IndexedDelete>,
}

impl DeleteFileIndex {
    /// create a new `DeleteFileIndex` along with the sender that populates it with delete files
    pub(crate) fn new(runtime: Runtime) -> (DeleteFileIndex, Sender<DeleteFileContext>) {
        // TODO: what should the channel limit be?
        let (tx, rx) = channel(10);
        let notify = Arc::new(Notify::new());
        let state = Arc::new(RwLock::new(DeleteFileIndexState::Populating(
            notify.clone(),
        )));
        let delete_file_stream = rx.boxed();

        runtime.io().spawn({
            let state = state.clone();
            async move {
                let delete_files: Vec<DeleteFileContext> =
                    delete_file_stream.collect::<Vec<_>>().await;

                let new_state = match PopulatedDeleteFileIndex::new(delete_files) {
                    Ok(index) => DeleteFileIndexState::Populated(Box::new(index)),
                    Err(error) => DeleteFileIndexState::failed(&error),
                };

                {
                    let mut guard = state.write().unwrap();
                    *guard = new_state;
                }
                notify.notify_waiters();
            }
        });

        (DeleteFileIndex { state }, tx)
    }

    /// Gets all the delete files that apply to the specified data file.
    pub(crate) async fn get_deletes_for_data_file(
        &self,
        data_file: &DataFile,
        seq_num: Option<i64>,
    ) -> Result<Vec<Arc<FileScanTaskDeleteFile>>> {
        // Create the `Notified` while holding the read lock. The read lock ensures that
        // when we go inside it, either the state is already final or it is still
        // at Populating AND `notify_waiters()` has not been called yet. Any `Notified`
        // created before the invocation of `notify_waiters()` will be notified by it
        // even if `await` has not been called on it yet.
        let notified = {
            let guard = self.state.read().unwrap();
            match &*guard {
                DeleteFileIndexState::Populating(notifier) => notifier.clone().notified_owned(),
                DeleteFileIndexState::Populated(index) => {
                    return index.get_deletes_for_data_file(data_file, seq_num);
                }
                DeleteFileIndexState::Failed { kind, message } => {
                    return Err(Error::new(*kind, message.clone()));
                }
            }
        };

        notified.await;

        let guard = self.state.read().unwrap();
        match &*guard {
            DeleteFileIndexState::Populated(index) => {
                index.get_deletes_for_data_file(data_file, seq_num)
            }
            DeleteFileIndexState::Failed { kind, message } => {
                Err(Error::new(*kind, message.clone()))
            }
            DeleteFileIndexState::Populating(_) => {
                unreachable!("the index is final once its waiters are notified")
            }
        }
    }
}

impl PopulatedDeleteFileIndex {
    /// Creates a new populated delete file index from a list of delete file contexts, which
    /// allows for fast lookup when determining which delete files apply to a given data file.
    ///
    /// Follows Iceberg Java's `DeleteFileIndex.Builder`:
    /// 1. A deletion vector is indexed by its `referenced_data_file`. Two DVs for the same data
    ///    file are an error. A DV without `referenced_data_file` is invalid per the spec and, as
    ///    in Java, is never matched to a data file.
    /// 2. Another position delete is indexed by data file path when it is file-scoped
    ///    ([`referenced_data_file_location`]), otherwise by partition.
    /// 3. An equality delete written with an unpartitioned spec is global, otherwise it is
    ///    indexed by partition.
    pub(crate) fn new(files: Vec<DeleteFileContext>) -> Result<PopulatedDeleteFileIndex> {
        let mut global_equality_deletes: Vec<IndexedDelete> = vec![];
        let mut eq_deletes_by_partition: PartitionMap<Vec<IndexedDelete>> = HashMap::new();
        let mut pos_deletes_by_partition: PartitionMap<Vec<IndexedDelete>> = HashMap::new();
        let mut pos_deletes_by_path: HashMap<String, Vec<IndexedDelete>> = HashMap::new();
        let mut dv_by_path: HashMap<String, IndexedDelete> = HashMap::new();

        for ctx in files {
            let indexed = IndexedDelete::from_ctx(ctx);
            let delete_ctx = Arc::clone(&indexed.ctx);
            let delete_file = delete_ctx.manifest_entry.data_file();

            match delete_ctx.manifest_entry.content_type() {
                DataContentType::PositionDeletes if is_dv(delete_file) => {
                    let Some(path) = delete_file.referenced_data_file_ref() else {
                        continue;
                    };
                    match dv_by_path.entry(path.to_string()) {
                        Entry::Occupied(existing) => {
                            return Err(Error::new(
                                ErrorKind::DataInvalid,
                                format!(
                                    "Can't index multiple DVs for {path}: {} and {}",
                                    dv_desc(&indexed),
                                    dv_desc(existing.get())
                                ),
                            ));
                        }
                        Entry::Vacant(slot) => {
                            slot.insert(indexed);
                        }
                    }
                }
                DataContentType::PositionDeletes => {
                    match referenced_data_file_location(delete_file) {
                        Some(path) => pos_deletes_by_path.entry(path).or_default().push(indexed),
                        None => pos_deletes_by_partition
                            .entry(delete_ctx.partition_spec_id)
                            .or_default()
                            .entry(delete_file.partition().clone())
                            .or_default()
                            .push(indexed),
                    }
                }
                // The spec states that "Equality delete files stored with an unpartitioned spec
                // are applied as global deletes".
                DataContentType::EqualityDeletes if delete_file.partition().fields().is_empty() => {
                    global_equality_deletes.push(indexed);
                }
                DataContentType::EqualityDeletes => eq_deletes_by_partition
                    .entry(delete_ctx.partition_spec_id)
                    .or_default()
                    .entry(delete_file.partition().clone())
                    .or_default()
                    .push(indexed),
                DataContentType::Data => {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        format!(
                            "Data file {} cannot be indexed as a delete file",
                            delete_file.file_path()
                        ),
                    ));
                }
            }
        }

        Ok(PopulatedDeleteFileIndex {
            global_equality_deletes: SeqSortedDeletes::from_unsorted(global_equality_deletes),
            eq_deletes_by_partition: finish_partition_map(eq_deletes_by_partition),
            pos_deletes_by_partition: finish_partition_map(pos_deletes_by_partition),
            pos_deletes_by_path: pos_deletes_by_path
                .into_iter()
                .map(|(path, files)| (path, SeqSortedDeletes::from_unsorted(files)))
                .collect(),
            dv_by_path,
        })
    }

    /// Determine all the delete files that apply to the provided `DataFile`.
    ///
    /// Follows Iceberg Java's `DeleteFileIndex.forDataFile`. Results are equality deletes
    /// (global, then partition), then either the data file's DV alone or its position deletes
    /// (partition, then file-scoped), each group ordered by data sequence number. A DV replaces
    /// position delete files for its data file. Returns an error when a DV or file-scoped
    /// position delete does not match the data file's partition, or when a DV is older than the
    /// data file.
    pub(crate) fn get_deletes_for_data_file(
        &self,
        data_file: &DataFile,
        seq_num: Option<i64>,
    ) -> Result<Vec<Arc<FileScanTaskDeleteFile>>> {
        let mut results = vec![];

        let mut push_eq_deletes = |deletes: &SeqSortedDeletes| {
            deletes
                .after(seq_num)
                .iter()
                .filter(|delete| can_contain_eq_deletes_for_file(data_file, delete.delete_file()))
                .for_each(|delete| results.push(Arc::clone(&delete.descriptor)));
        };
        push_eq_deletes(&self.global_equality_deletes);
        if let Some(deletes) = get_for_partition(&self.eq_deletes_by_partition, data_file) {
            push_eq_deletes(deletes);
        }

        let data_file_path = data_file.file_path();

        if let Some(dv) = self.dv_by_path.get(data_file_path) {
            if let Some(seq) = seq_num
                && dv.data_sequence_number() < Some(seq)
            {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "DV data sequence number ({:?}) must be greater than or equal to data file sequence number ({seq})",
                        dv.data_sequence_number()
                    ),
                )
                .with_context("delete_file", dv.delete_file().file_path())
                .with_context("data_file", data_file_path));
            }
            validate_partition_match(dv, data_file)?;
            results.push(Arc::clone(&dv.descriptor));
            return Ok(results);
        }

        if let Some(deletes) = get_for_partition(&self.pos_deletes_by_partition, data_file) {
            deletes
                .at_or_after(seq_num)
                .iter()
                .filter(|delete| {
                    can_contain_pos_deletes_for_file(data_file_path, delete.delete_file())
                })
                .for_each(|delete| results.push(Arc::clone(&delete.descriptor)));
        }

        if let Some(deletes) = self.pos_deletes_by_path.get(data_file_path) {
            for delete in deletes.at_or_after(seq_num) {
                validate_partition_match(delete, data_file)?;
                results.push(Arc::clone(&delete.descriptor));
            }
        }

        Ok(results)
    }
}

/// Checks that a delete matched to a data file by path has the data file's partition, as Iceberg
/// Java's `DeleteFileIndex.validatePartitionMatch` does. A mismatch means corrupt metadata.
fn validate_partition_match(delete: &IndexedDelete, data_file: &DataFile) -> Result<()> {
    let delete_file = delete.delete_file();
    if delete.ctx.partition_spec_id != data_file.partition_spec_id() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Mismatched partition specs ({}, {}) for delete file {} and data file {}: metadata is corrupted",
                delete.ctx.partition_spec_id,
                data_file.partition_spec_id(),
                delete_file.file_path(),
                data_file.file_path()
            ),
        ));
    }
    if delete_file.partition() != data_file.partition() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Mismatched partition tuples ({:?}, {:?}) for delete file {} and data file {}: metadata is corrupted",
                delete_file.partition(),
                data_file.partition(),
                delete_file.file_path(),
                data_file.file_path()
            ),
        ));
    }
    Ok(())
}

/// Describes a DV for error messages, like Iceberg Java's `ContentFileUtil.dvDesc`.
fn dv_desc(dv: &IndexedDelete) -> String {
    let d = &dv.descriptor;
    format!(
        "DV{{location={}, offset={:?}, length={:?}, referencedDataFile={:?}}}",
        d.file_path, d.content_offset, d.content_size_in_bytes, d.referenced_data_file
    )
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Datum, Literal, ManifestEntry,
        ManifestStatus, Struct,
    };

    #[test]
    fn test_delete_file_index_unpartitioned() {
        let deletes: Vec<ManifestEntry> = vec![
            build_added_manifest_entry(4, &build_unpartitioned_eq_delete()),
            build_added_manifest_entry(6, &build_unpartitioned_eq_delete()),
            build_added_manifest_entry(5, &build_unpartitioned_pos_delete()),
            build_added_manifest_entry(6, &build_unpartitioned_pos_delete()),
        ];

        let delete_file_paths: Vec<String> = deletes
            .iter()
            .map(|file| file.file_path().to_string())
            .collect();

        let delete_contexts: Vec<DeleteFileContext> = deletes
            .into_iter()
            .map(|entry| DeleteFileContext {
                manifest_entry: entry.into(),
                partition_spec_id: 0,
            })
            .collect();

        let delete_file_index = PopulatedDeleteFileIndex::new(delete_contexts).unwrap();

        let data_file = build_unpartitioned_data_file();

        // All deletes apply to sequence 0
        let delete_files_to_apply_for_seq_0 = delete_file_index
            .get_deletes_for_data_file(&data_file, Some(0))
            .unwrap();
        assert_eq!(delete_files_to_apply_for_seq_0.len(), 4);

        // All deletes apply to sequence 3
        let delete_files_to_apply_for_seq_3 = delete_file_index
            .get_deletes_for_data_file(&data_file, Some(3))
            .unwrap();
        assert_eq!(delete_files_to_apply_for_seq_3.len(), 4);

        // Last 3 deletes apply to sequence 4
        let delete_files_to_apply_for_seq_4 = delete_file_index
            .get_deletes_for_data_file(&data_file, Some(4))
            .unwrap();
        let actual_paths_to_apply_for_seq_4: Vec<String> = delete_files_to_apply_for_seq_4
            .into_iter()
            .map(|file| file.file_path.clone())
            .collect();

        assert_eq!(
            actual_paths_to_apply_for_seq_4,
            delete_file_paths[delete_file_paths.len() - 3..]
        );

        // Last 3 deletes apply to sequence 5
        let delete_files_to_apply_for_seq_5 = delete_file_index
            .get_deletes_for_data_file(&data_file, Some(5))
            .unwrap();
        let actual_paths_to_apply_for_seq_5: Vec<String> = delete_files_to_apply_for_seq_5
            .into_iter()
            .map(|file| file.file_path.clone())
            .collect();
        assert_eq!(
            actual_paths_to_apply_for_seq_5,
            delete_file_paths[delete_file_paths.len() - 3..]
        );

        // Only the last position delete applies to sequence 6
        let delete_files_to_apply_for_seq_6 = delete_file_index
            .get_deletes_for_data_file(&data_file, Some(6))
            .unwrap();
        let actual_paths_to_apply_for_seq_6: Vec<String> = delete_files_to_apply_for_seq_6
            .into_iter()
            .map(|file| file.file_path.clone())
            .collect();
        assert_eq!(
            actual_paths_to_apply_for_seq_6,
            delete_file_paths[delete_file_paths.len() - 1..]
        );

        // The 2 global equality deletes should match against any partitioned file
        let partitioned_file =
            build_partitioned_data_file(&Struct::from_iter([Some(Literal::long(100))]), 1);

        let delete_files_to_apply_for_partitioned_file = delete_file_index
            .get_deletes_for_data_file(&partitioned_file, Some(0))
            .unwrap();
        let actual_paths_to_apply_for_partitioned_file: Vec<String> =
            delete_files_to_apply_for_partitioned_file
                .into_iter()
                .map(|file| file.file_path.clone())
                .collect();
        assert_eq!(
            actual_paths_to_apply_for_partitioned_file,
            delete_file_paths[..2]
        );
    }

    #[test]
    fn test_delete_file_index_partitioned() {
        let partition_one = Struct::from_iter([Some(Literal::long(100))]);
        let spec_id = 1;
        let deletes: Vec<ManifestEntry> = vec![
            build_added_manifest_entry(4, &build_partitioned_eq_delete(&partition_one, spec_id)),
            build_added_manifest_entry(6, &build_partitioned_eq_delete(&partition_one, spec_id)),
            build_added_manifest_entry(5, &build_partitioned_pos_delete(&partition_one, spec_id)),
            build_added_manifest_entry(6, &build_partitioned_pos_delete(&partition_one, spec_id)),
        ];

        let delete_file_paths: Vec<String> = deletes
            .iter()
            .map(|file| file.file_path().to_string())
            .collect();

        let delete_contexts: Vec<DeleteFileContext> = deletes
            .into_iter()
            .map(|entry| DeleteFileContext {
                manifest_entry: entry.into(),
                partition_spec_id: spec_id,
            })
            .collect();

        let delete_file_index = PopulatedDeleteFileIndex::new(delete_contexts).unwrap();

        let partitioned_file =
            build_partitioned_data_file(&Struct::from_iter([Some(Literal::long(100))]), spec_id);

        // All deletes apply to sequence 0
        let delete_files_to_apply_for_seq_0 = delete_file_index
            .get_deletes_for_data_file(&partitioned_file, Some(0))
            .unwrap();
        assert_eq!(delete_files_to_apply_for_seq_0.len(), 4);

        // All deletes apply to sequence 3
        let delete_files_to_apply_for_seq_3 = delete_file_index
            .get_deletes_for_data_file(&partitioned_file, Some(3))
            .unwrap();
        assert_eq!(delete_files_to_apply_for_seq_3.len(), 4);

        // Last 3 deletes apply to sequence 4
        let delete_files_to_apply_for_seq_4 = delete_file_index
            .get_deletes_for_data_file(&partitioned_file, Some(4))
            .unwrap();
        let actual_paths_to_apply_for_seq_4: Vec<String> = delete_files_to_apply_for_seq_4
            .into_iter()
            .map(|file| file.file_path.clone())
            .collect();

        assert_eq!(
            actual_paths_to_apply_for_seq_4,
            delete_file_paths[delete_file_paths.len() - 3..]
        );

        // Last 3 deletes apply to sequence 5
        let delete_files_to_apply_for_seq_5 = delete_file_index
            .get_deletes_for_data_file(&partitioned_file, Some(5))
            .unwrap();
        let actual_paths_to_apply_for_seq_5: Vec<String> = delete_files_to_apply_for_seq_5
            .into_iter()
            .map(|file| file.file_path.clone())
            .collect();
        assert_eq!(
            actual_paths_to_apply_for_seq_5,
            delete_file_paths[delete_file_paths.len() - 3..]
        );

        // Only the last position delete applies to sequence 6
        let delete_files_to_apply_for_seq_6 = delete_file_index
            .get_deletes_for_data_file(&partitioned_file, Some(6))
            .unwrap();
        let actual_paths_to_apply_for_seq_6: Vec<String> = delete_files_to_apply_for_seq_6
            .into_iter()
            .map(|file| file.file_path.clone())
            .collect();
        assert_eq!(
            actual_paths_to_apply_for_seq_6,
            delete_file_paths[delete_file_paths.len() - 1..]
        );

        // Data file with different partition tuples does not match any delete files
        let partitioned_second_file =
            build_partitioned_data_file(&Struct::from_iter([Some(Literal::long(200))]), 1);
        let delete_files_to_apply_for_different_partition = delete_file_index
            .get_deletes_for_data_file(&partitioned_second_file, Some(0))
            .unwrap();
        let actual_paths_to_apply_for_different_partition: Vec<String> =
            delete_files_to_apply_for_different_partition
                .into_iter()
                .map(|file| file.file_path.clone())
                .collect();
        assert!(actual_paths_to_apply_for_different_partition.is_empty());

        // Data file with same tuple but different spec ID does not match any delete files
        let partitioned_different_spec = build_partitioned_data_file(&partition_one, 2);
        let delete_files_to_apply_for_different_spec = delete_file_index
            .get_deletes_for_data_file(&partitioned_different_spec, Some(0))
            .unwrap();
        let actual_paths_to_apply_for_different_spec: Vec<String> =
            delete_files_to_apply_for_different_spec
                .into_iter()
                .map(|file| file.file_path.clone())
                .collect();
        assert!(actual_paths_to_apply_for_different_spec.is_empty());
    }

    #[test]
    fn test_equality_delete_metrics_pruning() {
        let data_file =
            with_int_metrics(build_unpartitioned_data_file(), 1, Some(100), Some(200), 0);

        let disjoint_delete =
            with_int_metrics(build_unpartitioned_eq_delete(), 1, Some(1), Some(10), 0);
        assert!(!can_contain_eq_deletes_for_file(
            &data_file,
            &disjoint_delete
        ));

        for (lower, upper) in [(150, 250), (200, 250)] {
            let delete_file = with_int_metrics(
                build_unpartitioned_eq_delete(),
                1,
                Some(lower),
                Some(upper),
                0,
            );
            assert!(can_contain_eq_deletes_for_file(&data_file, &delete_file));
        }

        let missing_bound_delete =
            with_int_metrics(build_unpartitioned_eq_delete(), 1, Some(1), None, 0);
        assert!(can_contain_eq_deletes_for_file(
            &data_file,
            &missing_bound_delete
        ));

        let data_with_null =
            with_int_metrics(build_unpartitioned_data_file(), 1, Some(100), Some(200), 1);
        let delete_with_null =
            with_int_metrics(build_unpartitioned_eq_delete(), 1, Some(1), Some(10), 1);
        assert!(can_contain_eq_deletes_for_file(
            &data_with_null,
            &delete_with_null
        ));

        let data_file = with_int_metrics(data_file, 2, Some(10), Some(20), 0);
        let mut delete_file =
            with_int_metrics(build_unpartitioned_eq_delete(), 1, Some(150), Some(250), 0);
        delete_file.equality_ids = Some(vec![1, 2]);
        let delete_file = with_int_metrics(delete_file, 2, Some(30), Some(40), 0);
        assert!(!can_contain_eq_deletes_for_file(&data_file, &delete_file));
    }

    fn build_unpartitioned_eq_delete() -> DataFile {
        build_partitioned_eq_delete(&Struct::empty(), 0)
    }

    fn build_partitioned_eq_delete(partition: &Struct, spec_id: i32) -> DataFile {
        DataFileBuilder::default()
            .file_path(format!("{}_equality_delete.parquet", Uuid::new_v4()))
            .file_format(DataFileFormat::Parquet)
            .content(DataContentType::EqualityDeletes)
            .equality_ids(Some(vec![1]))
            .record_count(1)
            .partition(partition.clone())
            .partition_spec_id(spec_id)
            .file_size_in_bytes(100)
            .build()
            .unwrap()
    }

    fn build_unpartitioned_pos_delete() -> DataFile {
        build_partitioned_pos_delete(&Struct::empty(), 0)
    }

    fn build_partitioned_pos_delete(partition: &Struct, spec_id: i32) -> DataFile {
        DataFileBuilder::default()
            .file_path(format!("{}-pos-delete.parquet", Uuid::new_v4()))
            .file_format(DataFileFormat::Parquet)
            .content(DataContentType::PositionDeletes)
            .record_count(1)
            .partition(partition.clone())
            .partition_spec_id(spec_id)
            .file_size_in_bytes(100)
            .build()
            .unwrap()
    }

    fn build_unpartitioned_data_file() -> DataFile {
        build_unpartitioned_data_file_with_path(format!("{}-data.parquet", Uuid::new_v4()))
    }

    fn build_unpartitioned_data_file_with_path(file_path: impl Into<String>) -> DataFile {
        DataFileBuilder::default()
            .file_path(file_path.into())
            .file_format(DataFileFormat::Parquet)
            .content(DataContentType::Data)
            .record_count(100)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .file_size_in_bytes(100)
            .build()
            .unwrap()
    }

    fn build_partitioned_data_file(partition_value: &Struct, spec_id: i32) -> DataFile {
        DataFileBuilder::default()
            .file_path(format!("{}-data.parquet", Uuid::new_v4()))
            .file_format(DataFileFormat::Parquet)
            .content(DataContentType::Data)
            .record_count(100)
            .partition(partition_value.clone())
            .partition_spec_id(spec_id)
            .file_size_in_bytes(100)
            .build()
            .unwrap()
    }

    fn with_int_metrics(
        mut file: DataFile,
        field_id: i32,
        lower: Option<i32>,
        upper: Option<i32>,
        null_count: u64,
    ) -> DataFile {
        file.null_value_counts.insert(field_id, null_count);
        if let Some(lower) = lower {
            file.lower_bounds.insert(field_id, Datum::int(lower));
        }
        if let Some(upper) = upper {
            file.upper_bounds.insert(field_id, Datum::int(upper));
        }
        file
    }

    fn build_added_manifest_entry(data_seq_number: i64, file: &DataFile) -> ManifestEntry {
        ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .sequence_number(data_seq_number)
            .data_file(file.clone())
            .build()
    }

    #[test]
    fn test_position_delete_referenced_data_file_pruning() {
        let data_file = build_unpartitioned_data_file();
        let other_data_file = build_unpartitioned_data_file();
        let targeted_delete = DataFileBuilder::default()
            .file_path("targeted-delete.puffin".to_string())
            .file_format(DataFileFormat::Puffin)
            .content(DataContentType::PositionDeletes)
            .record_count(1)
            .referenced_data_file(Some(data_file.file_path().to_string()))
            .content_offset(Some(17))
            .content_size_in_bytes(Some(23))
            .partition(Struct::empty())
            .partition_spec_id(0)
            .file_size_in_bytes(100)
            .build()
            .unwrap();
        let index = PopulatedDeleteFileIndex::new(vec![DeleteFileContext {
            manifest_entry: build_added_manifest_entry(1, &targeted_delete).into(),
            partition_spec_id: 0,
        }])
        .unwrap();

        let deletes = index
            .get_deletes_for_data_file(&data_file, Some(0))
            .unwrap();
        assert_eq!(deletes.len(), 1);
        assert_eq!(deletes[0].file_format, DataFileFormat::Puffin);
        assert_eq!(
            deletes[0].referenced_data_file.as_deref(),
            Some(data_file.file_path())
        );
        assert_eq!(deletes[0].content_offset, Some(17));
        assert_eq!(deletes[0].content_size_in_bytes, Some(23));
        assert!(
            index
                .get_deletes_for_data_file(&other_data_file, Some(0))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_position_delete_path_bounds_pruning() {
        let mut bounded_delete = build_unpartitioned_pos_delete();
        bounded_delete.lower_bounds.insert(
            POSITION_DELETE_FILE_PATH_FIELD_ID,
            Datum::string("s3://bucket/data/file-00002.parquet"),
        );
        bounded_delete.upper_bounds.insert(
            POSITION_DELETE_FILE_PATH_FIELD_ID,
            Datum::string("s3://bucket/data/file-00004.parquet"),
        );
        let index = PopulatedDeleteFileIndex::new(vec![DeleteFileContext {
            manifest_entry: build_added_manifest_entry(1, &bounded_delete).into(),
            partition_spec_id: 0,
        }])
        .unwrap();

        let matching_file =
            build_unpartitioned_data_file_with_path("s3://bucket/data/file-00003.parquet");
        let before_range =
            build_unpartitioned_data_file_with_path("s3://bucket/data/file-00001.parquet");
        let after_range =
            build_unpartitioned_data_file_with_path("s3://bucket/data/file-00005.parquet");

        assert!(can_contain_pos_deletes_for_file(
            before_range.file_path(),
            &build_unpartitioned_pos_delete()
        ));

        assert_eq!(
            index
                .get_deletes_for_data_file(&matching_file, Some(0))
                .unwrap()
                .len(),
            1
        );
        assert!(
            index
                .get_deletes_for_data_file(&before_range, Some(0))
                .unwrap()
                .is_empty()
        );
        assert!(
            index
                .get_deletes_for_data_file(&after_range, Some(0))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_delete_descriptors_are_interned_across_data_files() {
        let pos_delete = build_unpartitioned_pos_delete();
        let index = PopulatedDeleteFileIndex::new(vec![DeleteFileContext {
            manifest_entry: build_added_manifest_entry(1, &pos_delete).into(),
            partition_spec_id: 0,
        }])
        .unwrap();

        let file_a = build_unpartitioned_data_file_with_path("s3://bucket/data/a.parquet");
        let file_b = build_unpartitioned_data_file_with_path("s3://bucket/data/b.parquet");
        let deletes_a = index.get_deletes_for_data_file(&file_a, Some(0)).unwrap();
        let deletes_b = index.get_deletes_for_data_file(&file_b, Some(0)).unwrap();

        assert_eq!(deletes_a.len(), 1);
        assert_eq!(deletes_b.len(), 1);
        assert!(
            Arc::ptr_eq(&deletes_a[0], &deletes_b[0]),
            "the same delete file must share one FileScanTaskDeleteFile across data files"
        );
    }

    /// Timing check for a high-delete table: one partition, file-scoped position deletes
    /// identified by equal `file_path` bounds, ~30 deletes per data file.
    ///
    /// Run with: `cargo test -p iceberg --lib --release -- --ignored perf_file_scoped_pos_deletes --nocapture`
    #[test]
    #[ignore]
    fn perf_file_scoped_pos_deletes() {
        let data_files: usize = std::env::var("PERF_DATA_FILES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5_000);
        let deletes_per_file: usize = 30;

        let data_paths: Vec<String> = (0..data_files)
            .map(|i| format!("s3://bucket/table/data/file-{i:08}.parquet"))
            .collect();

        let build_start = std::time::Instant::now();
        let mut contexts = Vec::with_capacity(data_files * deletes_per_file);
        for (i, path) in data_paths.iter().enumerate() {
            for d in 0..deletes_per_file {
                let mut delete = build_unpartitioned_pos_delete();
                delete.file_path = format!("s3://bucket/table/data/del-{i:08}-{d:02}.parquet");
                delete
                    .lower_bounds
                    .insert(POSITION_DELETE_FILE_PATH_FIELD_ID, Datum::string(path));
                delete
                    .upper_bounds
                    .insert(POSITION_DELETE_FILE_PATH_FIELD_ID, Datum::string(path));
                contexts.push(DeleteFileContext {
                    manifest_entry: build_added_manifest_entry(2, &delete).into(),
                    partition_spec_id: 0,
                });
            }
        }
        let index = PopulatedDeleteFileIndex::new(contexts).unwrap();
        let build_elapsed = build_start.elapsed();

        let lookup_start = std::time::Instant::now();
        let mut matched = 0usize;
        for path in &data_paths {
            let data_file = build_unpartitioned_data_file_with_path(path.clone());
            matched += index
                .get_deletes_for_data_file(&data_file, Some(1))
                .unwrap()
                .len();
        }
        let lookup_elapsed = lookup_start.elapsed();

        assert_eq!(matched, data_files * deletes_per_file);
        println!(
            "perf_file_scoped_pos_deletes: data_files={data_files} deletes={} build={build_elapsed:?} lookup={lookup_elapsed:?}",
            data_files * deletes_per_file
        );
    }

    // ----- Java-parity index layout (DeleteFileIndex.java, Iceberg 1.12) -----

    fn ctx(seq: i64, file: &DataFile, spec_id: i32) -> DeleteFileContext {
        DeleteFileContext {
            manifest_entry: build_added_manifest_entry(seq, file).into(),
            partition_spec_id: spec_id,
        }
    }

    fn paths(deletes: &[Arc<FileScanTaskDeleteFile>]) -> Vec<String> {
        deletes.iter().map(|d| d.file_path.clone()).collect()
    }

    fn data_file_at(path: &str, partition: &Struct, spec_id: i32) -> DataFile {
        let mut file = build_partitioned_data_file(partition, spec_id);
        file.file_path = path.to_string();
        file
    }

    /// A Parquet position delete scoped to one data file through equal `file_path` bounds.
    fn bounds_scoped_pos_delete(data_path: &str, partition: &Struct, spec_id: i32) -> DataFile {
        let mut delete = build_partitioned_pos_delete(partition, spec_id);
        delete
            .lower_bounds
            .insert(POSITION_DELETE_FILE_PATH_FIELD_ID, Datum::string(data_path));
        delete
            .upper_bounds
            .insert(POSITION_DELETE_FILE_PATH_FIELD_ID, Datum::string(data_path));
        delete
    }

    fn dv(referenced: Option<&str>, partition: &Struct, spec_id: i32) -> DataFile {
        DataFileBuilder::default()
            .file_path(format!("{}-dv.puffin", Uuid::new_v4()))
            .file_format(DataFileFormat::Puffin)
            .content(DataContentType::PositionDeletes)
            .record_count(1)
            .referenced_data_file(referenced.map(str::to_string))
            .content_offset(Some(4))
            .content_size_in_bytes(Some(40))
            .partition(partition.clone())
            .partition_spec_id(spec_id)
            .file_size_in_bytes(100)
            .build()
            .unwrap()
    }

    #[test]
    fn test_pos_delete_with_referenced_data_file_is_indexed_by_path() {
        let target = build_unpartitioned_data_file_with_path("s3://b/t/data/a.parquet");
        let other = build_unpartitioned_data_file_with_path("s3://b/t/data/b.parquet");
        let mut delete = build_unpartitioned_pos_delete();
        delete.referenced_data_file = Some(target.file_path().to_string());
        let index = PopulatedDeleteFileIndex::new(vec![ctx(1, &delete, 0)]).unwrap();

        assert_eq!(index.pos_deletes_by_path.len(), 1);
        assert!(index.pos_deletes_by_partition.is_empty());
        assert_eq!(
            paths(&index.get_deletes_for_data_file(&target, Some(0)).unwrap()),
            vec![delete.file_path().to_string()]
        );
        assert!(
            index
                .get_deletes_for_data_file(&other, Some(0))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_pos_delete_with_equal_path_bounds_is_indexed_by_path() {
        let target = build_unpartitioned_data_file_with_path("s3://b/t/data/a.parquet");
        let other = build_unpartitioned_data_file_with_path("s3://b/t/data/b.parquet");
        let delete = bounds_scoped_pos_delete(target.file_path(), &Struct::empty(), 0);
        let index = PopulatedDeleteFileIndex::new(vec![ctx(1, &delete, 0)]).unwrap();

        assert_eq!(index.pos_deletes_by_path.len(), 1);
        assert!(index.pos_deletes_by_partition.is_empty());
        assert_eq!(
            index
                .get_deletes_for_data_file(&target, Some(0))
                .unwrap()
                .len(),
            1
        );
        assert!(
            index
                .get_deletes_for_data_file(&other, Some(0))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_dv_replaces_position_deletes_for_its_data_file() {
        let partition = Struct::empty();
        let target = build_unpartitioned_data_file_with_path("s3://b/t/data/a.parquet");
        let other = build_unpartitioned_data_file_with_path("s3://b/t/data/b.parquet");

        let global_eq = build_unpartitioned_eq_delete();
        let partition_pos = build_unpartitioned_pos_delete();
        let scoped_pos = bounds_scoped_pos_delete(target.file_path(), &partition, 0);
        let target_dv = dv(Some(target.file_path()), &partition, 0);

        let index = PopulatedDeleteFileIndex::new(vec![
            ctx(3, &global_eq, 0),
            ctx(2, &partition_pos, 0),
            ctx(2, &scoped_pos, 0),
            ctx(3, &target_dv, 0),
        ])
        .unwrap();

        // The DV replaces both position deletes; equality deletes still apply.
        assert_eq!(
            paths(&index.get_deletes_for_data_file(&target, Some(1)).unwrap()),
            vec![
                global_eq.file_path().to_string(),
                target_dv.file_path().to_string()
            ]
        );
        // Another data file gets the equality delete and the partition-level position delete.
        assert_eq!(
            paths(&index.get_deletes_for_data_file(&other, Some(1)).unwrap()),
            vec![
                global_eq.file_path().to_string(),
                partition_pos.file_path().to_string()
            ]
        );
    }

    #[test]
    fn test_multiple_dvs_for_one_data_file_fail_to_index() {
        let path = "s3://b/t/data/a.parquet";
        let err = PopulatedDeleteFileIndex::new(vec![
            ctx(1, &dv(Some(path), &Struct::empty(), 0), 0),
            ctx(2, &dv(Some(path), &Struct::empty(), 0), 0),
        ])
        .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.message()
                .starts_with(&format!("Can't index multiple DVs for {path}: DV{{")),
            "{}",
            err.message()
        );
    }

    #[test]
    fn test_dv_without_referenced_data_file_is_ignored() {
        // Invalid per the spec. Iceberg Java indexes it under a null key that never matches.
        let index =
            PopulatedDeleteFileIndex::new(vec![ctx(1, &dv(None, &Struct::empty(), 0), 0)]).unwrap();

        assert!(index.dv_by_path.is_empty());
        assert!(index.pos_deletes_by_partition.is_empty());
        let data_file = build_unpartitioned_data_file();
        assert!(
            index
                .get_deletes_for_data_file(&data_file, Some(0))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_dv_older_than_data_file_is_an_error() {
        let data_file = build_unpartitioned_data_file_with_path("s3://b/t/data/a.parquet");
        let index = PopulatedDeleteFileIndex::new(vec![ctx(
            5,
            &dv(Some(data_file.file_path()), &Struct::empty(), 0),
            0,
        )])
        .unwrap();

        // Equal sequence numbers apply (>=).
        assert_eq!(
            index
                .get_deletes_for_data_file(&data_file, Some(5))
                .unwrap()
                .len(),
            1
        );
        let err = index
            .get_deletes_for_data_file(&data_file, Some(6))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().starts_with("DV data sequence number"));
    }

    #[test]
    fn test_path_matched_deletes_with_mismatched_partition_are_errors() {
        let path = "s3://b/t/data/a.parquet";
        let partition_one = Struct::from_iter([Some(Literal::long(1))]);
        let partition_two = Struct::from_iter([Some(Literal::long(2))]);

        for delete in [
            bounds_scoped_pos_delete(path, &partition_one, 1),
            dv(Some(path), &partition_one, 1),
        ] {
            let index = PopulatedDeleteFileIndex::new(vec![ctx(1, &delete, 1)]).unwrap();

            assert_eq!(
                index
                    .get_deletes_for_data_file(&data_file_at(path, &partition_one, 1), Some(0))
                    .unwrap()
                    .len(),
                1
            );

            let spec_err = index
                .get_deletes_for_data_file(&data_file_at(path, &partition_one, 2), Some(0))
                .unwrap_err();
            assert_eq!(spec_err.kind(), ErrorKind::DataInvalid);
            assert!(
                spec_err
                    .message()
                    .starts_with("Mismatched partition specs (1, 2)")
            );

            let tuple_err = index
                .get_deletes_for_data_file(&data_file_at(path, &partition_two, 1), Some(0))
                .unwrap_err();
            assert_eq!(tuple_err.kind(), ErrorKind::DataInvalid);
            assert!(
                tuple_err
                    .message()
                    .starts_with("Mismatched partition tuples")
            );
        }
    }

    #[test]
    fn test_sequence_number_boundaries() {
        let data_file = build_unpartitioned_data_file_with_path("s3://b/t/data/a.parquet");
        let eq = build_unpartitioned_eq_delete();
        let partition_pos = build_unpartitioned_pos_delete();
        let scoped_pos = bounds_scoped_pos_delete(data_file.file_path(), &Struct::empty(), 0);
        let index = PopulatedDeleteFileIndex::new(vec![
            ctx(5, &eq, 0),
            ctx(5, &partition_pos, 0),
            ctx(5, &scoped_pos, 0),
        ])
        .unwrap();

        // Equality deletes need a strictly greater sequence number; position deletes >=.
        assert_eq!(
            paths(
                &index
                    .get_deletes_for_data_file(&data_file, Some(5))
                    .unwrap()
            ),
            vec![
                partition_pos.file_path().to_string(),
                scoped_pos.file_path().to_string()
            ]
        );
        assert_eq!(
            index
                .get_deletes_for_data_file(&data_file, Some(4))
                .unwrap()
                .len(),
            3
        );
        assert!(
            index
                .get_deletes_for_data_file(&data_file, Some(6))
                .unwrap()
                .is_empty()
        );
        // Unknown data sequence number: every delete applies.
        assert_eq!(
            index
                .get_deletes_for_data_file(&data_file, None)
                .unwrap()
                .len(),
            3
        );
    }

    #[test]
    fn test_results_are_ordered_like_java() {
        let partition = Struct::from_iter([Some(Literal::long(1))]);
        let data_file = data_file_at("s3://b/t/data/a.parquet", &partition, 1);

        let global_eq = build_unpartitioned_eq_delete();
        let partition_eq = build_partitioned_eq_delete(&partition, 1);
        let partition_pos_late = build_partitioned_pos_delete(&partition, 1);
        let partition_pos_early = build_partitioned_pos_delete(&partition, 1);
        let scoped_pos = bounds_scoped_pos_delete(data_file.file_path(), &partition, 1);

        let index = PopulatedDeleteFileIndex::new(vec![
            ctx(7, &scoped_pos, 1),
            ctx(9, &partition_pos_late, 1),
            ctx(8, &partition_eq, 1),
            ctx(4, &partition_pos_early, 1),
            ctx(6, &global_eq, 0),
        ])
        .unwrap();

        // Global eq, partition eq, partition pos (by sequence number), then file-scoped pos.
        assert_eq!(
            paths(
                &index
                    .get_deletes_for_data_file(&data_file, Some(1))
                    .unwrap()
            ),
            vec![
                global_eq.file_path().to_string(),
                partition_eq.file_path().to_string(),
                partition_pos_early.file_path().to_string(),
                partition_pos_late.file_path().to_string(),
                scoped_pos.file_path().to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn test_async_index_returns_build_error_to_waiters() {
        use futures::SinkExt;

        let path = "s3://b/t/data/a.parquet";
        let (index, mut tx) = DeleteFileIndex::new(Runtime::current());
        let waiter = {
            let index = index.clone();
            tokio::spawn(async move {
                let data_file = build_unpartitioned_data_file_with_path(path);
                index.get_deletes_for_data_file(&data_file, Some(0)).await
            })
        };

        tx.send(ctx(1, &dv(Some(path), &Struct::empty(), 0), 0))
            .await
            .unwrap();
        tx.send(ctx(2, &dv(Some(path), &Struct::empty(), 0), 0))
            .await
            .unwrap();
        drop(tx);

        let err = waiter.await.unwrap().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().starts_with("Can't index multiple DVs"));

        // Callers arriving after the failure get the same error.
        let data_file = build_unpartitioned_data_file_with_path(path);
        let err = index
            .get_deletes_for_data_file(&data_file, Some(0))
            .await
            .unwrap_err();
        assert!(err.message().starts_with("Can't index multiple DVs"));
    }

    // ----- Differential check against the previous (pre-Java-parity) index -----

    /// The previous `can_contain_pos_deletes_for_file`, verbatim except for the name.
    fn previous_can_contain_pos_deletes_for_file(
        data_file: &DataFile,
        delete_file: &DataFile,
    ) -> bool {
        if let Some(referenced_data_file) = delete_file.referenced_data_file() {
            return referenced_data_file == data_file.file_path();
        }

        let (Some(lower), Some(upper)) = (
            delete_file
                .lower_bounds()
                .get(&POSITION_DELETE_FILE_PATH_FIELD_ID),
            delete_file
                .upper_bounds()
                .get(&POSITION_DELETE_FILE_PATH_FIELD_ID),
        ) else {
            return true;
        };
        let data_file_path = Datum::string(data_file.file_path());

        let (Some(lower_to_upper), Some(path_to_lower), Some(path_to_upper)) = (
            lower.partial_cmp(upper),
            data_file_path.partial_cmp(lower),
            data_file_path.partial_cmp(upper),
        ) else {
            return true;
        };
        if lower_to_upper == Ordering::Greater {
            return true;
        }

        path_to_lower != Ordering::Less && path_to_upper != Ordering::Greater
    }

    /// The previous index's lookup, as a linear scan with the same bucketing and predicates.
    fn previous_get_deletes(
        deletes: &[DeleteFileContext],
        data_file: &DataFile,
        seq_num: Option<i64>,
    ) -> Vec<String> {
        let mut out = vec![];
        let seq = |d: &DeleteFileContext| d.manifest_entry.sequence_number();
        let is_global = |d: &DeleteFileContext| {
            d.manifest_entry.data_file().partition().fields().is_empty()
                && d.manifest_entry.content_type() != DataContentType::PositionDeletes
        };
        let same_partition = |d: &DeleteFileContext| {
            d.manifest_entry.data_file().partition() == data_file.partition()
        };

        for d in deletes.iter().filter(|d| is_global(d)) {
            if seq_num.map(|s| seq(d) > Some(s)).unwrap_or(true)
                && can_contain_eq_deletes_for_file(data_file, d.manifest_entry.data_file())
            {
                out.push(d.manifest_entry.file_path().to_string());
            }
        }
        for d in deletes.iter().filter(|d| {
            !is_global(d)
                && d.manifest_entry.content_type() == DataContentType::EqualityDeletes
                && same_partition(d)
        }) {
            if seq_num.map(|s| seq(d) > Some(s)).unwrap_or(true)
                && data_file.partition_spec_id == d.partition_spec_id
                && can_contain_eq_deletes_for_file(data_file, d.manifest_entry.data_file())
            {
                out.push(d.manifest_entry.file_path().to_string());
            }
        }
        for d in deletes.iter().filter(|d| {
            d.manifest_entry.content_type() == DataContentType::PositionDeletes && same_partition(d)
        }) {
            if seq_num.map(|s| seq(d) >= Some(s)).unwrap_or(true)
                && data_file.partition_spec_id == d.partition_spec_id
                && previous_can_contain_pos_deletes_for_file(
                    data_file,
                    d.manifest_entry.data_file(),
                )
            {
                out.push(d.manifest_entry.file_path().to_string());
            }
        }
        out
    }

    /// Small deterministic PRNG so the differential test needs no extra dependency.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// For v2-style tables (no deletion vectors), the new index must attach exactly the same
    /// delete files to every data file as the previous index. The only allowed difference is
    /// an error for a file-scoped position delete whose partition does not match its data file
    /// (corrupt metadata), where the previous index silently attached nothing.
    #[test]
    fn test_differential_against_previous_index() {
        let mut rng = Lcg(0x5eed_1ceb_e6e6);
        let mut compared_lookups = 0usize;
        let mut non_empty_lookups = 0usize;
        let mut mismatch_errors = 0usize;

        for _scenario in 0..3_000 {
            // Two specs; spec 0 unpartitioned, spec 1 with three partitions.
            let partitions = [
                (0, Struct::empty()),
                (1, Struct::from_iter([Some(Literal::long(1))])),
                (1, Struct::from_iter([Some(Literal::long(2))])),
                (1, Struct::from_iter([Some(Literal::long(3))])),
            ];
            let data_files: Vec<(DataFile, Option<i64>)> = (0..(1 + rng.below(8)))
                .map(|i| {
                    let (spec, partition) = &partitions[rng.below(4) as usize];
                    let file = data_file_at(
                        &format!("s3://b/t/data/f{:02}-{i}.parquet", rng.below(20)),
                        partition,
                        *spec,
                    );
                    let seq = if rng.below(10) == 0 {
                        None
                    } else {
                        Some(rng.below(8) as i64)
                    };
                    (file, seq)
                })
                .collect();

            let mut delete_specs: Vec<(i64, DataFile)> = vec![];
            for _ in 0..rng.below(12) {
                let (spec, partition) = partitions[rng.below(4) as usize].clone();
                let seq = rng.below(9) as i64;
                let target = &data_files[rng.below(data_files.len() as u64) as usize].0;
                let delete = match rng.below(8) {
                    0 => build_partitioned_eq_delete(&partition, spec),
                    1 => with_int_metrics(
                        build_partitioned_eq_delete(&partition, spec),
                        1,
                        Some(rng.below(50) as i32),
                        Some(50 + rng.below(50) as i32),
                        0,
                    ),
                    2 => build_partitioned_pos_delete(&partition, spec),
                    3 => {
                        // Range bounds over data file paths.
                        let mut d = build_partitioned_pos_delete(&partition, spec);
                        let a = format!("s3://b/t/data/f{:02}", rng.below(20));
                        let b = format!("s3://b/t/data/f{:02}", rng.below(20));
                        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                        d.lower_bounds
                            .insert(POSITION_DELETE_FILE_PATH_FIELD_ID, Datum::string(lo));
                        d.upper_bounds
                            .insert(POSITION_DELETE_FILE_PATH_FIELD_ID, Datum::string(hi));
                        d
                    }
                    4 => {
                        // File-scoped by equal bounds, usually in the target's own partition.
                        let (spec, partition) = if rng.below(10) == 0 {
                            (spec, partition)
                        } else {
                            (target.partition_spec_id, target.partition().clone())
                        };
                        bounds_scoped_pos_delete(target.file_path(), &partition, spec)
                    }
                    5 => {
                        // File-scoped by referenced_data_file.
                        let (spec, partition) = if rng.below(10) == 0 {
                            (spec, partition)
                        } else {
                            (target.partition_spec_id, target.partition().clone())
                        };
                        let mut d = build_partitioned_pos_delete(&partition, spec);
                        d.referenced_data_file = Some(target.file_path().to_string());
                        d
                    }
                    6 => {
                        // referenced_data_file that matches no data file.
                        let mut d = build_partitioned_pos_delete(&partition, spec);
                        d.referenced_data_file = Some("s3://b/t/data/missing.parquet".into());
                        d
                    }
                    _ => {
                        // Inverted bounds fail open in both implementations.
                        let mut d = build_partitioned_pos_delete(&partition, spec);
                        d.lower_bounds.insert(
                            POSITION_DELETE_FILE_PATH_FIELD_ID,
                            Datum::string("s3://b/t/data/z"),
                        );
                        d.upper_bounds.insert(
                            POSITION_DELETE_FILE_PATH_FIELD_ID,
                            Datum::string("s3://b/t/data/a"),
                        );
                        d
                    }
                };
                delete_specs.push((seq, delete));
            }

            let build = || -> Vec<DeleteFileContext> {
                delete_specs
                    .iter()
                    .map(|(seq, d)| ctx(*seq, d, d.partition_spec_id))
                    .collect()
            };
            let deletes = build();
            let index = PopulatedDeleteFileIndex::new(build()).unwrap();
            for (data_file, seq) in &data_files {
                let mut expected = previous_get_deletes(&deletes, data_file, *seq);
                expected.sort();
                match index.get_deletes_for_data_file(data_file, *seq) {
                    Ok(actual) => {
                        let mut actual = paths(&actual);
                        actual.sort();
                        assert_eq!(
                            actual,
                            expected,
                            "data file {} seq {seq:?}",
                            data_file.file_path()
                        );
                        compared_lookups += 1;
                        non_empty_lookups += usize::from(!actual.is_empty());
                    }
                    Err(err) => {
                        assert_eq!(err.kind(), ErrorKind::DataInvalid);
                        assert!(
                            err.message().starts_with("Mismatched partition"),
                            "unexpected error: {}",
                            err.message()
                        );
                        mismatch_errors += 1;
                    }
                }
            }
        }

        println!(
            "differential: compared={compared_lookups} non_empty={non_empty_lookups} mismatch_errors={mismatch_errors}"
        );
        assert!(compared_lookups > 10_000);
        assert!(non_empty_lookups > 5_000);
        assert!(mismatch_errors > 0);
    }
}
