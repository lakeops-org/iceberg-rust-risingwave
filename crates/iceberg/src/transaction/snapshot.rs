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

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::StreamExt;
use uuid::Uuid;

use crate::actions::maintenance::spawn_load_manifest;
// use crate::delete_file_index::PopulatedDeleteFileIndex; // only the commented-out validate_no_new_deletes_for_data_files used it
use crate::error::Result;
use crate::runtime::{AbortOnDropHandle, Runtime};
// use crate::scan::DeleteFileContext; // only the commented-out validate_no_new_deletes_for_data_files used it
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, MAIN_BRANCH, ManifestContentType,
    ManifestEntry, ManifestFile, ManifestListWriter, ManifestStatus, ManifestWriter,
    ManifestWriterBuilder, Operation, PartitionSpec, Snapshot, SnapshotReference,
    SnapshotRetention, SnapshotSummaryCollector, Struct, StructType, Summary, TableProperties,
    Transform, UNASSIGNED_SEQUENCE_NUMBER, update_snapshot_summaries,
};
// TEMPORARY (LAK-409): see `reconcile_summary_totals_temporary`.
use crate::spec::{
    LiveSummaryTotals, apply_live_summary_totals, summary_totals_match_manifest_list,
};
use crate::table::Table;
use crate::transaction::{
    ActionCommit, MANIFEST_MERGE_ENABLED, MANIFEST_MIN_MERGE_COUNT,
    MANIFEST_MIN_MERGE_COUNT_DEFAULT, MANIFEST_TARGET_SIZE_BYTES,
    MANIFEST_TARGET_SIZE_BYTES_DEFAULT, ManifestFilterManager, ManifestWriterContext,
};
// use crate::util::snapshot::ancestors_between; // only the commented-out validate_no_new_deletes_for_data_files used it
use crate::{Error, ErrorKind, TableRequirement, TableUpdate};

pub(crate) type DataFileIdentity = (String, Option<i64>, Option<i64>);

pub(crate) fn data_file_identity(file: &DataFile) -> DataFileIdentity {
    (
        file.file_path().to_string(),
        file.content_offset(),
        file.content_size_in_bytes(),
    )
}

pub(crate) fn format_data_file_identity(identity: &DataFileIdentity) -> String {
    match (identity.1, identity.2) {
        (Some(offset), Some(length)) => {
            format!("{} (offset: {offset}, length: {length})", identity.0)
        }
        _ => identity.0.clone(),
    }
}

/// [`Error::context`] key that tagged errors raised by
/// `SnapshotProducer::validate_no_new_deletes_for_data_files` (now commented out; the ported
/// `ReplaceFilesAction` validation raises `PreconditionFailed` with
/// [`crate::transaction::CONFLICTING_DATA_FILE_CONTEXT_KEY`] instead). It was the
/// apache/iceberg#2308 guard — set on both the "found a new conflicting
/// delete" and "broken ancestry" cases. Callers that want to treat this
/// specific conflict differently from other `DataInvalid` errors (e.g. not
/// retrying it, since retrying with the same input can't change the
/// outcome) can check for this marker rather than depend on `message()`
/// text, which is not a stable API contract.
pub const CONCURRENT_DELETE_CONFLICT_CONTEXT_KEY: &str = "iceberg-error-class";
/// Value paired with [`CONCURRENT_DELETE_CONFLICT_CONTEXT_KEY`].
pub const CONCURRENT_DELETE_CONFLICT_CONTEXT_VALUE: &str = "concurrent-delete-conflict";

/// A trait that defines how different table operations produce new snapshots.
///
/// `SnapshotProduceOperation` is used by [`SnapshotProducer`] to customize snapshot creation
/// based on the type of operation being performed (e.g., `Append`, `Overwrite`, `Delete`, etc.).
/// Each operation type implements this trait to specify:
/// - Which operation type to record in the snapshot summary
/// - Which existing manifest files should be included in the new snapshot
/// - Which manifest entries should be marked as deleted
///
/// # When it accomplishes
///
/// This trait is used during the snapshot creation process in [`SnapshotProducer::commit()`]:
///
/// 1. **Operation Type Recording**: The `operation()` method determines which operation type
///    (e.g., `Operation::Append`, `Operation::Overwrite`) is recorded in the snapshot summary.
///    This metadata helps track what kind of change was made to the table.
///
/// 2. **Manifest File Selection**: The `existing_manifest()` method determines which existing
///    manifest files from the current snapshot should be carried forward to the new snapshot.
///    For example:
///    - An `Append` operation typically includes all existing manifests plus new ones
///    - An `Overwrite` operation might exclude manifests for partitions being overwritten
///
/// 3. **Delete Entry Processing**: The `delete_entries()` method is intended for future delete
///    operations to specify which manifest entries should be marked as deleted.
pub(crate) trait SnapshotProduceOperation: Send + Sync {
    /// Returns the operation type that will be recorded in the snapshot summary.
    ///
    /// This determines what kind of operation is being performed (e.g., `Append`, `Overwrite`),
    /// which is stored in the snapshot metadata for tracking and auditing purposes.
    fn operation(&self) -> Operation;

    /// Returns manifest entries that should be marked as deleted in the new snapshot.
    #[allow(unused)]
    fn delete_entries(
        &self,
        snapshot_produce: &SnapshotProducer,
    ) -> impl Future<Output = Result<Vec<ManifestEntry>>> + Send;

    /// Returns existing manifest files that should be included in the new snapshot.
    ///
    /// This method determines which manifest files from the current snapshot should be
    /// carried forward to the new snapshot. The selection depends on the operation type:
    ///
    /// - **Append operations**: Typically include all existing manifests
    /// - **Overwrite operations**: May exclude manifests for partitions being overwritten
    /// - **Delete operations**: May exclude manifests for partitions being deleted
    fn existing_manifest(
        &self,
        snapshot_produce: &mut SnapshotProducer<'_>,
    ) -> impl Future<Output = Result<Vec<ManifestFile>>> + Send;
}

pub(crate) struct DefaultManifestProcess;

impl ManifestProcess for DefaultManifestProcess {
    fn process_manifests(
        &self,
        _snapshot_produce: &SnapshotProducer<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Vec<ManifestFile> {
        manifests
    }
}

pub(crate) trait ManifestProcess: Send + Sync {
    fn process_manifests(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Vec<ManifestFile>;
}

/// Rejects a `replace` snapshot that adds more records than it removes.
///
/// A replace must not change table data, so it can't add rows. It can add fewer, when
/// removed files had rows deleted by delete files. Same check as Java's `SnapshotProducer.apply`.
fn validate_replace_records(summary: &Summary) -> Result<()> {
    if summary.operation != Operation::Replace {
        return Ok(());
    }
    let records = |key: &str| -> Result<u64> {
        summary
            .additional_properties
            .get(key)
            .map_or(Ok(0), |value| {
                value.parse().map_err(|_| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid {key} in snapshot summary: {value}"),
                    )
                })
            })
    };
    let added = records("added-records")?;
    let replaced = records("deleted-records")?;
    if added > replaced {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid REPLACE operation: {added} added records > {replaced} replaced records"
            ),
        ));
    }
    Ok(())
}

/// Manifest outputs kept in input order, with at most `limit` writes running at once.
///
/// Row IDs are assigned in manifest-list order, so the order must not depend on which write
/// finishes first.
pub(crate) struct ManifestWriteQueue {
    runtime: Runtime,
    limit: usize,
    /// `None` while the manifest for that position is still being written.
    outputs: Vec<Option<ManifestFile>>,
    in_flight: VecDeque<(usize, AbortOnDropHandle<Result<ManifestFile>>)>,
}

impl ManifestWriteQueue {
    fn new(runtime: Runtime, limit: usize) -> Self {
        Self {
            runtime,
            limit,
            outputs: Vec::new(),
            in_flight: VecDeque::new(),
        }
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// Add a manifest that needs no write.
    pub(crate) fn push_written(&mut self, manifest: ManifestFile) {
        self.outputs.push(Some(manifest));
    }

    /// Add a manifest to write, waiting for the oldest write when `limit` are already running.
    pub(crate) async fn push_write(&mut self, writer: ManifestWriter) -> Result<()> {
        if self.limit <= 1 {
            self.outputs.push(Some(writer.write_manifest_file().await?));
            return Ok(());
        }

        if self.in_flight.len() >= self.limit {
            self.finish_oldest_write().await?;
        }

        let cpu = self.runtime.cpu().clone();
        let write = self
            .runtime
            .io()
            .spawn(async move {
                let encoded = cpu.spawn_blocking(move || writer.encode()).await??;
                encoded.upload().await
            })
            .abort_on_drop();
        self.in_flight.push_back((self.outputs.len(), write));
        self.outputs.push(None);
        Ok(())
    }

    async fn finish_oldest_write(&mut self) -> Result<()> {
        if let Some((position, write)) = self.in_flight.pop_front() {
            self.outputs[position] = Some(write.await??);
        }
        Ok(())
    }

    /// Wait for every write and return all manifests in input order.
    ///
    /// A failure fails the whole result: a lost rewritten manifest would drop its surviving
    /// data files, and could let delete cleanup remove delete files that still apply.
    pub(crate) async fn finish(mut self) -> Result<Vec<ManifestFile>> {
        while !self.in_flight.is_empty() {
            self.finish_oldest_write().await?;
        }
        self.outputs
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Manifest write queue finished with a missing manifest",
                )
            })
    }
}

pub(crate) struct SnapshotProducer<'a> {
    pub(crate) table: &'a Table,
    snapshot_id: i64,
    commit_uuid: Uuid,
    snapshot_properties: HashMap<String, String>,
    pub(crate) added_data_files: Vec<DataFile>,
    pub(crate) added_delete_files: Vec<DataFile>,
    pub(crate) removed_data_file_paths: HashSet<String>,
    pub(crate) removed_data_file_identities: HashSet<DataFileIdentity>,
    pub(crate) removed_delete_file_identities: HashSet<DataFileIdentity>,
    pub(crate) removed_data_files: Vec<DataFile>,
    pub(crate) removed_delete_files: Vec<DataFile>,
    actual_deleted_entries: Option<Vec<ManifestEntry>>,
    added_summary_collector: Option<SnapshotSummaryCollector>,
    // A counter used to generate unique manifest file names.
    // It is shared with ManifestWriterContext to avoid naming conflicts.
    manifest_counter: Arc<AtomicU64>,
    new_data_file_sequence_number: Option<i64>,
    delete_file_cleanup_min_data_sequence_number: Option<i64>,
    target_branch: String,
    delete_filter_manager: Option<ManifestFilterManager>,
    manifest_write_concurrency: usize,
}

impl<'a> SnapshotProducer<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        table: &'a Table,
        commit_uuid: Uuid,
        snapshot_id: Option<i64>,
        snapshot_properties: HashMap<String, String>,
        added_data_files: Vec<DataFile>,
        added_delete_files: Vec<DataFile>,
        removed_data_files: Vec<DataFile>,
        removed_delete_files: Vec<DataFile>,
    ) -> Self {
        let removed_data_file_paths = removed_data_files
            .iter()
            .map(|file| file.file_path.clone())
            .collect();
        let removed_data_file_identities =
            removed_data_files.iter().map(data_file_identity).collect();
        let removed_delete_file_identities = removed_delete_files
            .iter()
            .map(data_file_identity)
            .collect();

        Self {
            table,
            snapshot_id: snapshot_id.unwrap_or_else(|| Self::generate_unique_snapshot_id(table)),
            commit_uuid,
            snapshot_properties,
            added_data_files,
            added_delete_files,
            removed_data_file_paths,
            removed_data_file_identities,
            removed_delete_file_identities,
            removed_data_files,
            removed_delete_files,
            actual_deleted_entries: None,
            added_summary_collector: None,
            manifest_counter: Arc::new(AtomicU64::new(0)),
            new_data_file_sequence_number: None,
            delete_file_cleanup_min_data_sequence_number: None,
            target_branch: MAIN_BRANCH.to_string(),
            delete_filter_manager: None,
            manifest_write_concurrency: 1,
        }
    }

    pub(crate) fn has_removed_files_for_manifest_type(&self, content: ManifestContentType) -> bool {
        match content {
            ManifestContentType::Data => !self.removed_data_file_identities.is_empty(),
            ManifestContentType::Deletes => !self.removed_delete_file_identities.is_empty(),
        }
    }

    pub(crate) fn set_actual_deleted_entries(&mut self, deleted_entries: Vec<ManifestEntry>) {
        self.actual_deleted_entries = Some(deleted_entries);
    }

    pub(crate) fn actual_deleted_entries(&self) -> Option<&[ManifestEntry]> {
        self.actual_deleted_entries.as_deref()
    }

    /// Validate added files against the partition spec each file declares.
    ///
    /// Files may use any spec registered in the table metadata, not only the default one: a
    /// rewrite can legitimately preserve the spec of the files it replaces. Added manifests are
    /// later written per spec, so every spec id is resolved here before any manifest is written.
    pub(crate) fn validate_added_files(&self, files: &[DataFile]) -> Result<()> {
        let metadata = self.table.metadata();
        let mut partition_types: HashMap<i32, (Arc<PartitionSpec>, StructType)> = HashMap::new();
        for data_file in files {
            let spec_id = data_file.partition_spec_id;
            if let std::collections::hash_map::Entry::Vacant(entry) = partition_types.entry(spec_id)
            {
                let spec = metadata.partition_spec_by_id(spec_id).ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        "Data file references an unknown partition spec",
                    )
                    .with_context("partition spec id", spec_id.to_string())
                    .with_context("file path", data_file.file_path())
                })?;
                let partition_type = if spec_id == metadata.default_partition_spec_id() {
                    metadata.default_partition_type().clone()
                } else {
                    spec.partition_type(metadata.current_schema())
                        .map_err(|err| {
                            Error::new(
                                ErrorKind::DataInvalid,
                                "Cannot bind data file partition spec to the current schema",
                            )
                            .with_context("partition spec id", spec_id.to_string())
                            .with_context("file path", data_file.file_path())
                            .with_source(err)
                        })?
                };
                entry.insert((spec.clone(), partition_type));
            }
            let (spec, partition_type) = &partition_types[&spec_id];
            Self::validate_partition_value(data_file.partition(), partition_type, spec)?;
        }

        Ok(())
    }

    pub(crate) async fn validate_data_file_changes(&self) -> Result<()> {
        self.validate_data_file_changes_impl(true, None, None)
            .await
            .map(|_| ())
    }

    pub(crate) async fn validate_data_file_changes_with_manifests(
        &self,
        manifest_files: &[ManifestFile],
        concurrency_limit: usize,
    ) -> Result<HashSet<String>> {
        self.validate_data_file_changes_impl(true, Some(manifest_files), Some(concurrency_limit))
            .await
    }

    pub(crate) async fn validate_removed_data_files_with_manifests(
        &self,
        manifest_files: &[ManifestFile],
        concurrency_limit: usize,
    ) -> Result<HashSet<String>> {
        self.validate_data_file_changes_impl(false, Some(manifest_files), Some(concurrency_limit))
            .await
    }

    async fn validate_data_file_changes_impl(
        &self,
        validate_additions: bool,
        manifest_files: Option<&[ManifestFile]>,
        concurrency_limit: Option<usize>,
    ) -> Result<HashSet<String>> {
        let mut files_to_delete: HashSet<DataFileIdentity> = self
            .removed_data_files
            .iter()
            .chain(self.removed_delete_files.iter())
            .map(data_file_identity)
            .collect();
        let requested_deletes = files_to_delete.clone();
        let files_to_add: HashSet<DataFileIdentity> = if validate_additions {
            self.added_data_files
                .iter()
                .chain(self.added_delete_files.iter())
                .map(data_file_identity)
                .collect()
        } else {
            HashSet::new()
        };

        if files_to_add.is_empty() && files_to_delete.is_empty() {
            return Ok(HashSet::new());
        }

        let Some(snapshot) = self.table.metadata().snapshot_for_ref(&self.target_branch) else {
            if files_to_delete.is_empty() {
                return Ok(HashSet::new());
            }
            let mut paths = files_to_delete
                .iter()
                .map(format_data_file_identity)
                .collect::<Vec<_>>();
            paths.sort_unstable();
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Cannot delete files from a branch with no snapshot, files: {}",
                    paths.join(", ")
                ),
            ));
        };

        let manifest_files = if let Some(manifest_files) = manifest_files {
            manifest_files.to_vec()
        } else {
            self.table
                .manifest_list_reader(snapshot)
                .load()
                .await?
                .entries()
                .to_vec()
        };
        let file_io = self.table.file_io().clone();
        let runtime = self.table.runtime().clone();
        let concurrency_limit = concurrency_limit.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1)
        });
        let started = std::time::Instant::now();
        let mut manifests = futures::stream::iter(manifest_files)
            .map(|manifest_file| {
                let manifest_path = manifest_file.manifest_path.clone();
                let load = spawn_load_manifest(&runtime, file_io.clone(), manifest_file);
                async move { Result::Ok((manifest_path, load.await??)) }
            })
            .buffer_unordered(concurrency_limit);
        let mut duplicate_files = HashSet::new();
        let mut affected_manifests = HashSet::new();
        let mut manifests_loaded = 0usize;
        let mut entries_scanned = 0usize;

        while let Some(manifest) = manifests.next().await {
            let (manifest_path, manifest) = manifest?;
            manifests_loaded += 1;
            entries_scanned += manifest.entries().len();
            let mut manifest_is_affected = false;
            for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
                let identity = data_file_identity(entry.data_file());
                if files_to_add.contains(&identity) {
                    duplicate_files.insert(identity.clone());
                }
                if files_to_delete.remove(&identity) || requested_deletes.contains(&identity) {
                    manifest_is_affected = true;
                }
            }
            if manifest_is_affected {
                affected_manifests.insert(manifest_path);
            }
        }
        tracing::info!(
            elapsed_ms = started.elapsed().as_millis() as u64,
            manifests_loaded,
            entries_scanned,
            affected_manifests = affected_manifests.len(),
            "Validated data file changes against branch manifests"
        );

        if !duplicate_files.is_empty() {
            let mut paths = duplicate_files
                .iter()
                .map(format_data_file_identity)
                .collect::<Vec<_>>();
            paths.sort_unstable();
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Cannot add files that are already referenced by table, files: {}",
                    paths.join(", ")
                ),
            ));
        }

        if !files_to_delete.is_empty() {
            let mut paths = files_to_delete
                .iter()
                .map(format_data_file_identity)
                .collect::<Vec<_>>();
            paths.sort_unstable();
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Cannot delete files that are not in the target branch, files: {}",
                    paths.join(", ")
                ),
            ));
        }

        Ok(affected_manifests)
    }

    // Replaced by `ReplaceFilesAction::validate_no_new_deletes_for_replaced_files` (replace_files.rs),
    // ported from risingwavelabs/iceberg-rust. Kept for reference; not compiled.
    // /// Validates that no new delete file has been added, since
    // /// `starting_snapshot_id`, for any data file this commit is removing.
    // ///
    // /// Ports Java's `MergingSnapshotProducer.validateNoNewDeletesForDataFiles`
    // /// (wired via `RewriteFiles.validateFromSnapshot`, added by apache/iceberg
    // /// PR #2865 to fix apache/iceberg#2308). Without this, a rewrite/compaction
    // /// commit that plans against a stale read of a data file's deletes can
    // /// have its output committed *after* a concurrent writer (e.g. a CDC/
    // /// upsert connector) adds a new delete against that same file — and
    // /// because the file is being removed, dangling-delete cleanup would
    // /// otherwise drop that new delete with no notion of when it was added,
    // /// silently resurrecting the rows it deletes.
    // ///
    // /// `ignore_equality_deletes` should be `true` exactly when the caller also
    // /// stamps new data files with the starting snapshot's sequence number
    // /// (`set_new_data_file_sequence_number`) — that stamp keeps newer equality
    // /// deletes correctly applicable to the rewritten output, so new equality
    // /// deletes don't need to block the commit. Position deletes/deletion
    // /// vectors reference a file path that stops existing after the rewrite,
    // /// so they can never be safely ignored — checked unconditionally.
    // pub(crate) async fn validate_no_new_deletes_for_data_files(
    //     &self,
    //     starting_snapshot_id: i64,
    //     ignore_equality_deletes: bool,
    //     concurrency_limit: usize,
    // ) -> Result<()> {
    //     if self.removed_data_files.is_empty() {
    //         return Ok(());
    //     }
    //
    //     if self.table.metadata().format_version() < FormatVersion::V2 {
    //         return Ok(());
    //     }
    //
    //     let metadata_ref = self.table.metadata_ref();
    //
    //     let Some(branch_snapshot) = metadata_ref.snapshot_for_ref(&self.target_branch) else {
    //         return Ok(());
    //     };
    //     let branch_snapshot = branch_snapshot.clone();
    //
    //     if branch_snapshot.snapshot_id() == starting_snapshot_id {
    //         return Ok(());
    //     }
    //
    //     let starting_sequence_number = match metadata_ref.snapshot_by_id(starting_snapshot_id) {
    //         Some(snapshot) => snapshot.sequence_number(),
    //         None => {
    //             return Err(Error::new(
    //                 ErrorKind::DataInvalid,
    //                 format!(
    //                     "Cannot validate against snapshot {starting_snapshot_id}: it is not present in the table metadata."
    //                 ),
    //             )
    //             .with_context(
    //                 CONCURRENT_DELETE_CONFLICT_CONTEXT_KEY,
    //                 CONCURRENT_DELETE_CONFLICT_CONTEXT_VALUE,
    //             ));
    //         }
    //     };
    //
    //     let mut last_snapshot = None;
    //     for snapshot in ancestors_between(
    //         &metadata_ref,
    //         branch_snapshot.snapshot_id(),
    //         Some(starting_snapshot_id),
    //     ) {
    //         last_snapshot = Some(snapshot);
    //     }
    //     let history_intact = match &last_snapshot {
    //         None => true,
    //         Some(snapshot) => snapshot.parent_snapshot_id() == Some(starting_snapshot_id),
    //     };
    //     if !history_intact {
    //         return Err(Error::new(
    //             ErrorKind::DataInvalid,
    //             format!(
    //                 "Cannot determine history between starting snapshot {starting_snapshot_id} and branch tip {}: starting snapshot is no longer an ancestor of the branch (it may have expired)",
    //                 branch_snapshot.snapshot_id()
    //             ),
    //         )
    //         .with_context(
    //             CONCURRENT_DELETE_CONFLICT_CONTEXT_KEY,
    //             CONCURRENT_DELETE_CONFLICT_CONTEXT_VALUE,
    //         ));
    //     }
    //
    //     let manifest_list = self
    //         .table
    //         .manifest_list_reader(&branch_snapshot)
    //         .load()
    //         .await?;
    //     let mut candidate_manifests = Vec::new();
    //     for manifest in manifest_list.entries() {
    //         if manifest.content == ManifestContentType::Deletes
    //             && manifest.sequence_number > starting_sequence_number
    //         {
    //             candidate_manifests.push(manifest.clone());
    //         }
    //     }
    //
    //     if candidate_manifests.is_empty() {
    //         return Ok(());
    //     }
    //
    //     let mut new_delete_contexts: Vec<DeleteFileContext> = Vec::new();
    //
    //     // `buffered` keeps manifest order, so the delete index (and which conflicting
    //     // delete file an error names) matches the sequential load.
    //     let started = std::time::Instant::now();
    //     let candidate_count = candidate_manifests.len();
    //     let file_io = self.table.file_io().clone();
    //     let runtime = self.table.runtime().clone();
    //     let mut manifests = futures::stream::iter(candidate_manifests)
    //         .map(|manifest_file| {
    //             let load = spawn_load_manifest(&runtime, file_io.clone(), manifest_file);
    //             async move { load.await? }
    //         })
    //         .buffered(concurrency_limit.max(1));
    //
    //     while let Some(manifest) = manifests.next().await {
    //         let manifest = manifest?;
    //         for entry in manifest.entries() {
    //             if !entry.is_alive() {
    //                 continue;
    //             }
    //             let Some(seq) = entry.sequence_number() else {
    //                 continue;
    //             };
    //             if seq <= starting_sequence_number {
    //                 continue;
    //             }
    //             if entry.content_type() == DataContentType::Data {
    //                 continue;
    //             }
    //
    //             new_delete_contexts.push(DeleteFileContext {
    //                 manifest_entry: entry.clone(),
    //                 partition_spec_id: entry.data_file().partition_spec_id(),
    //             });
    //         }
    //     }
    //     tracing::info!(
    //         elapsed_ms = started.elapsed().as_millis() as u64,
    //         manifests_loaded = candidate_count,
    //         new_delete_files = new_delete_contexts.len(),
    //         "Validated no new deletes for removed data files"
    //     );
    //
    //     let delete_index = if new_delete_contexts.is_empty() {
    //         None
    //     } else {
    //         Some(PopulatedDeleteFileIndex::new(new_delete_contexts)?)
    //     };
    //
    //     for removed in &self.removed_data_files {
    //         let matches = match delete_index.as_ref() {
    //             Some(index) => {
    //                 index.get_deletes_for_data_file(removed, Some(starting_sequence_number))?
    //             }
    //             None => Vec::new(),
    //         };
    //
    //         if matches.is_empty() {
    //             continue;
    //         }
    //
    //         if ignore_equality_deletes {
    //             let Some(conflicting) = matches
    //                 .iter()
    //                 .find(|task| task.file_type == DataContentType::PositionDeletes)
    //             else {
    //                 continue;
    //             };
    //             return Err(Error::new(
    //                 ErrorKind::DataInvalid,
    //                 format!(
    //                     "Cannot commit: found new position delete file {} for data file {} that \
    //                      this operation removes, added after snapshot {starting_snapshot_id}. \
    //                      Retry against the current snapshot so the new deletes are applied.",
    //                     conflicting.file_path,
    //                     removed.file_path(),
    //                 ),
    //             )
    //             .with_context(
    //                 CONCURRENT_DELETE_CONFLICT_CONTEXT_KEY,
    //                 CONCURRENT_DELETE_CONFLICT_CONTEXT_VALUE,
    //             ));
    //         } else {
    //             let conflicting = &matches[0];
    //             return Err(Error::new(
    //                 ErrorKind::DataInvalid,
    //                 format!(
    //                     "Cannot commit: found new delete file {} for data file {} that this \
    //                      operation removes, added after snapshot {starting_snapshot_id}. Retry \
    //                      against the current snapshot so the new deletes are applied.",
    //                     conflicting.file_path,
    //                     removed.file_path(),
    //                 ),
    //             )
    //             .with_context(
    //                 CONCURRENT_DELETE_CONFLICT_CONTEXT_KEY,
    //                 CONCURRENT_DELETE_CONFLICT_CONTEXT_VALUE,
    //             ));
    //         }
    //     }
    //
    //     Ok(())
    // }

    pub(crate) fn generate_unique_snapshot_id(table: &Table) -> i64 {
        let generate_random_id = || -> i64 {
            let (lhs, rhs) = Uuid::new_v4().as_u64_pair();
            let snapshot_id = (lhs ^ rhs) as i64;
            if snapshot_id < 0 {
                -snapshot_id
            } else {
                snapshot_id
            }
        };
        let mut snapshot_id = generate_random_id();

        while table
            .metadata()
            .snapshots()
            .any(|s| s.snapshot_id() == snapshot_id)
        {
            snapshot_id = generate_random_id();
        }
        snapshot_id
    }

    pub(crate) fn new_manifest_writer(
        &self,
        content: ManifestContentType,
        partition_spec_id: i32,
    ) -> Result<ManifestWriter> {
        let new_manifest_path = format!(
            "{}/{}-m{}.{}",
            self.table.metadata().metadata_location()?,
            self.commit_uuid,
            self.manifest_counter.fetch_add(1, Ordering::SeqCst),
            DataFileFormat::Avro
        );
        let output_file = self.table.file_io().new_output(new_manifest_path)?;
        let partition_spec = self
            .table
            .metadata()
            .partition_spec_by_id(partition_spec_id)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    "Invalid partition spec id for new manifest writer",
                )
                .with_context("partition spec id", partition_spec_id.to_string())
            })?
            .as_ref()
            .clone();
        let schema = self.table.metadata().current_schema().clone();

        let builder = if let Some(em) = self.table.encryption_manager() {
            ManifestWriterBuilder::new_from_encrypted(
                em.encrypt(output_file),
                Some(self.snapshot_id),
                schema,
                partition_spec,
            )?
        } else {
            ManifestWriterBuilder::new(output_file, Some(self.snapshot_id), schema, partition_spec)
        };

        match self.table.metadata().format_version() {
            FormatVersion::V1 => Ok(builder.build_v1()),
            FormatVersion::V2 => match content {
                ManifestContentType::Data => Ok(builder.build_v2_data()),
                ManifestContentType::Deletes => Ok(builder.build_v2_deletes()),
            },
            FormatVersion::V3 => match content {
                ManifestContentType::Data => Ok(builder.build_v3_data()),
                ManifestContentType::Deletes => Ok(builder.build_v3_deletes()),
            },
        }
    }

    // Check if the partition value is compatible with the partition type.
    fn validate_partition_value(
        partition_value: &Struct,
        partition_type: &StructType,
        partition_spec: &PartitionSpec,
    ) -> Result<()> {
        if partition_value.fields().len() != partition_type.fields().len()
            || partition_value.fields().len() != partition_spec.fields().len()
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Partition value is not compatible with partition type",
            ));
        }

        for (idx, (value, field)) in partition_value
            .fields()
            .iter()
            .zip(partition_type.fields())
            .enumerate()
        {
            if partition_spec.fields()[idx].transform == Transform::Void {
                if value.is_some() {
                    return Err(Error::new(
                        ErrorKind::DataInvalid,
                        "Void partition field must be null",
                    ));
                }
                continue;
            }

            let field = field.field_type.as_primitive_type().ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Partition field should only be primitive type.",
                )
            })?;
            if let Some(value) = value
                && !field.compatible(&value.as_primitive_literal().unwrap())
            {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Partition value is not compatible partition type",
                ));
            }
        }
        Ok(())
    }

    /// Write added files into manifests, one per partition spec, since a manifest may only
    /// contain files of a single spec.
    async fn write_added_manifests(
        &self,
        added_files: Vec<DataFile>,
        data_sequence_number: Option<i64>,
    ) -> Result<Vec<ManifestFile>> {
        let mut files_by_spec: BTreeMap<i32, Vec<DataFile>> = BTreeMap::new();
        for file in added_files {
            files_by_spec
                .entry(file.partition_spec_id)
                .or_default()
                .push(file);
        }

        let mut manifests = Vec::with_capacity(files_by_spec.len());
        for (spec_id, files) in files_by_spec {
            manifests.push(
                self.write_added_manifest(files, spec_id, data_sequence_number)
                    .await?,
            );
        }
        Ok(manifests)
    }

    async fn write_added_manifest(
        &self,
        added_files: Vec<DataFile>,
        partition_spec_id: i32,
        data_sequence_number: Option<i64>,
    ) -> Result<ManifestFile> {
        let Some(first_file) = added_files.first() else {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added files found when writing an added manifest",
            ));
        };

        let content = match first_file.content_type() {
            DataContentType::Data => ManifestContentType::Data,
            DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                ManifestContentType::Deletes
            }
        };

        if added_files.iter().any(|file| {
            matches!(file.content_type(), DataContentType::Data)
                != matches!(content, ManifestContentType::Data)
        }) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "A manifest cannot mix data files and delete files",
            ));
        }

        let snapshot_id = self.snapshot_id;
        let format_version = self.table.metadata().format_version();
        let manifest_entries = added_files.into_iter().map(|data_file| {
            let builder = ManifestEntry::builder()
                .status(ManifestStatus::Added)
                .data_file(data_file)
                .sequence_number_opt(data_sequence_number);
            if format_version == FormatVersion::V1 {
                builder.snapshot_id(snapshot_id).build()
            } else {
                // For format version > 1, we set the snapshot id at the inherited time to avoid rewrite the manifest file when
                // commit failed.
                builder.build()
            }
        });
        let mut writer = self.new_manifest_writer(content, partition_spec_id)?;
        for entry in manifest_entries {
            writer.add_entry(entry)?;
        }
        writer.write_manifest_file().await
    }

    async fn write_delete_manifests(
        &self,
        deleted_entries: &[ManifestEntry],
    ) -> Result<Vec<ManifestFile>> {
        let mut groups: HashMap<(i32, ManifestContentType), Vec<&ManifestEntry>> = HashMap::new();
        for entry in deleted_entries {
            let content = match entry.content_type() {
                DataContentType::Data => ManifestContentType::Data,
                DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                    ManifestContentType::Deletes
                }
            };
            groups
                .entry((entry.data_file().partition_spec_id, content))
                .or_default()
                .push(entry);
        }

        let mut manifests = self.new_manifest_write_queue();
        for ((spec_id, content), entries) in groups {
            if self.manifest_write_concurrency > 1 && content == ManifestContentType::Data {
                self.write_rolling_delete_manifests(&mut manifests, spec_id, entries)
                    .await?;
                continue;
            }

            let mut writer = self.new_manifest_writer(content, spec_id)?;
            for entry in entries {
                writer.add_delete_entry(entry.clone())?;
            }
            manifests.push_written(writer.write_manifest_file().await?);
        }
        manifests.finish().await
    }

    /// Queue `entries` as manifests of about the target manifest size.
    async fn write_rolling_delete_manifests(
        &self,
        manifests: &mut ManifestWriteQueue,
        spec_id: i32,
        entries: Vec<&ManifestEntry>,
    ) -> Result<()> {
        let target_size = self.manifest_target_size_bytes();
        let mut writer: Option<ManifestWriter> = None;
        for entry in entries {
            let current = match &mut writer {
                Some(current) => current,
                empty => {
                    empty.insert(self.new_manifest_writer(ManifestContentType::Data, spec_id)?)
                }
            };
            current.add_delete_entry(entry.clone())?;
            if current.estimated_manifest_size() >= target_size
                && let Some(full) = writer.take()
            {
                manifests.push_write(full).await?;
            }
        }
        if let Some(last) = writer {
            manifests.push_write(last).await?;
        }
        Ok(())
    }

    /// Create the queue for this commit's manifest writes.
    pub(crate) fn new_manifest_write_queue(&self) -> ManifestWriteQueue {
        let cores = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        ManifestWriteQueue::new(
            self.table.runtime().clone(),
            self.manifest_write_concurrency.min(cores),
        )
    }

    fn manifest_target_size_bytes(&self) -> u64 {
        self.snapshot_properties
            .get(MANIFEST_TARGET_SIZE_BYTES)
            .or_else(|| {
                self.table
                    .metadata()
                    .properties()
                    .get(MANIFEST_TARGET_SIZE_BYTES)
            })
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(MANIFEST_TARGET_SIZE_BYTES_DEFAULT as u64)
    }

    pub(crate) async fn prepare_manifests<OP: SnapshotProduceOperation, MP: ManifestProcess>(
        &mut self,
        snapshot_produce_operation: &OP,
        manifest_process: &MP,
    ) -> Result<Vec<ManifestFile>> {
        // Assert current snapshot producer contains new content to add to new snapshot.
        //
        // TODO: Allowing snapshot property setup with no added data files is a workaround.
        // We should clean it up after all necessary actions are supported.
        // For details, please refer to https://github.com/apache/iceberg-rust/issues/1548
        if self.added_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.removed_data_file_identities.is_empty()
            && self.removed_delete_file_identities.is_empty()
            && self.snapshot_properties.is_empty()
        {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No file or snapshot property changes to commit",
            ));
        }

        let existing_manifests = snapshot_produce_operation.existing_manifest(self).await?;
        let mut manifest_files = if let Some(mut filter) = self.delete_filter_manager.take() {
            let metadata = self.table.metadata();
            let schema_id = metadata
                .snapshot_for_ref(&self.target_branch)
                .and_then(|snapshot| snapshot.schema_id())
                .unwrap_or(metadata.current_schema_id());
            let schema = metadata.schema_by_id(schema_id).ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    "Invalid schema id for existing manifest filtering",
                )
                .with_context("schema id", schema_id.to_string())
            })?;

            let (mut data_manifests, delete_manifests): (Vec<_>, Vec<_>) = existing_manifests
                .into_iter()
                .partition(|manifest| manifest.content == ManifestContentType::Data);
            let last_sequence_number = metadata.last_sequence_number();
            let added_data_sequence_number = (!self.added_data_files.is_empty()).then_some(
                self.new_data_file_sequence_number
                    .unwrap_or(last_sequence_number),
            );
            let live_data_min_sequence_number = data_manifests
                .iter()
                .map(|manifest| manifest.min_sequence_number)
                .filter(|sequence| *sequence != UNASSIGNED_SEQUENCE_NUMBER)
                .chain(added_data_sequence_number)
                .min()
                .map(|sequence| sequence.min(last_sequence_number))
                .unwrap_or(last_sequence_number);
            // The live-data minimum reflects files that survive this commit. The optional
            // planning-derived bound is validated against added data before snapshot production,
            // so either bound can independently advance delete cleanup.
            let min_data_sequence_number = self
                .delete_file_cleanup_min_data_sequence_number
                .unwrap_or(live_data_min_sequence_number)
                .max(live_data_min_sequence_number);

            filter.drop_delete_files_older_than(min_data_sequence_number);
            filter.remove_dangling_deletes_for(&self.removed_data_file_paths);
            data_manifests.extend(
                filter
                    .filter_manifests(schema.as_ref(), delete_manifests)
                    .await?,
            );
            data_manifests.retain(|manifest| {
                manifest.has_added_files()
                    || manifest.has_existing_files()
                    || manifest.added_snapshot_id == self.snapshot_id
            });
            self.delete_filter_manager = Some(filter);
            data_manifests
        } else {
            existing_manifests
        };

        let mut added_summary_collector = SnapshotSummaryCollector::default();
        let table_metadata = self.table.metadata();
        let partition_spec = |file: &DataFile| {
            table_metadata
                .partition_spec_by_id(file.partition_spec_id)
                .cloned()
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        "File references an unknown partition spec",
                    )
                    .with_context("partition spec id", file.partition_spec_id.to_string())
                    .with_context("file path", file.file_path())
                })
        };

        for data_file in &self.added_data_files {
            added_summary_collector.add_file(
                data_file,
                table_metadata.current_schema().clone(),
                partition_spec(data_file)?,
            );
        }

        for delete_file in &self.added_delete_files {
            added_summary_collector.add_file(
                delete_file,
                table_metadata.current_schema().clone(),
                partition_spec(delete_file)?,
            );
        }

        if !self.added_data_files.is_empty() {
            let added_files = std::mem::take(&mut self.added_data_files);
            let added_manifests = self
                .write_added_manifests(added_files, self.new_data_file_sequence_number)
                .await?;
            manifest_files.extend(added_manifests);
        }

        if !self.added_delete_files.is_empty() {
            let added_files = std::mem::take(&mut self.added_delete_files);
            let added_manifests = self.write_added_manifests(added_files, None).await?;
            manifest_files.extend(added_manifests);
        }

        let deleted_entries = snapshot_produce_operation.delete_entries(self).await?;
        manifest_files.extend(self.write_delete_manifests(&deleted_entries).await?);
        self.actual_deleted_entries = Some(deleted_entries);
        self.added_summary_collector = Some(added_summary_collector);

        if snapshot_produce_operation.operation() == Operation::Overwrite {
            manifest_files = self.merge_data_manifests(manifest_files).await?;
        }

        Ok(manifest_process.process_manifests(self, manifest_files))
    }

    async fn merge_data_manifests(
        &self,
        manifests: Vec<ManifestFile>,
    ) -> Result<Vec<ManifestFile>> {
        let property = |key| {
            self.snapshot_properties
                .get(key)
                .or_else(|| self.table.metadata().properties().get(key))
        };
        if !property(MANIFEST_MERGE_ENABLED)
            .and_then(|value| value.parse().ok())
            .unwrap_or(true)
        {
            return Ok(manifests);
        }
        let target_size = self.manifest_target_size_bytes();
        let min_count = property(MANIFEST_MIN_MERGE_COUNT)
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(MANIFEST_MIN_MERGE_COUNT_DEFAULT as usize);
        let first_manifest = manifests
            .iter()
            .find(|manifest| manifest.content == ManifestContentType::Data)
            .map(|manifest| manifest.manifest_path.clone());

        let mut groups: BTreeMap<i32, Vec<ManifestFile>> = BTreeMap::new();
        let mut result = Vec::new();
        for manifest in manifests {
            if manifest.content == ManifestContentType::Data {
                groups
                    .entry(manifest.partition_spec_id)
                    .or_default()
                    .push(manifest);
            } else {
                result.push(manifest);
            }
        }

        for (spec_id, group) in groups {
            let mut bins: Vec<(u64, Vec<ManifestFile>)> = Vec::new();
            for manifest in group {
                let size = manifest.manifest_length as u64;
                if let Some((weight, bin)) = bins
                    .iter_mut()
                    .find(|(weight, _)| weight.saturating_add(size) <= target_size)
                {
                    *weight += size;
                    bin.push(manifest);
                } else {
                    bins.push((size, vec![manifest]));
                }
            }
            for (_, bin) in bins {
                // Apply the count threshold to the first bin so larger manifests
                // do not prevent merging older groups, matching the release policy.
                if bin.len() == 1
                    || (bin.len() < min_count
                        && bin.iter().any(|manifest| {
                            Some(&manifest.manifest_path) == first_manifest.as_ref()
                        }))
                {
                    result.extend(bin);
                    continue;
                }

                let mut writer = self.new_manifest_writer(ManifestContentType::Data, spec_id)?;
                for manifest_file in bin {
                    let manifest = manifest_file.load_manifest(self.table.file_io()).await?;
                    for entry in manifest.entries() {
                        let current = entry.snapshot_id() == Some(self.snapshot_id);
                        match entry.status() {
                            ManifestStatus::Added if current => {
                                writer.add_entry(entry.as_ref().clone())?
                            }
                            ManifestStatus::Deleted if current => {
                                writer.add_delete_entry(entry.as_ref().clone())?
                            }
                            ManifestStatus::Deleted => {}
                            _ => writer.add_existing_entry(entry.as_ref().clone())?,
                        }
                    }
                }
                result.push(writer.write_manifest_file().await?);
            }
        }
        Ok(result)
    }

    /// Delete files that the delete filter manager dropped from `manifests` on its own, for
    /// example because they are older than every live data file or reference only a removed
    /// data file. Delete files this producer removes explicitly are already counted through
    /// `actual_deleted_entries` (or `removed_delete_files`), so they are left out.
    pub(crate) fn filtered_delete_files(&self, manifests: &[ManifestFile]) -> Vec<DataFile> {
        let Some(filter) = &self.delete_filter_manager else {
            return vec![];
        };
        filter
            .removed_files(manifests)
            .into_iter()
            .filter(|file| {
                !self
                    .removed_delete_file_identities
                    .contains(&data_file_identity(file))
            })
            .collect()
    }

    /// Returns a `Summary` of the current snapshot. `filtered_delete_files` are the delete
    /// files the delete filter manager dropped (see [`Self::filtered_delete_files`]). They are
    /// counted as removed so the `total-*` delete metrics do not drift upward.
    pub(crate) fn prepare_summary<OP: SnapshotProduceOperation>(
        &self,
        snapshot_produce_operation: &OP,
        filtered_delete_files: &[DataFile],
    ) -> Result<Summary> {
        let table_metadata = self.table.metadata_ref();

        let partition_summary_limit = if let Some(limit) = table_metadata
            .properties()
            .get(TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT)
        {
            if let Ok(limit) = limit.parse::<u64>() {
                limit
            } else {
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
            }
        } else {
            TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
        };

        let partition_spec = |file: &DataFile| {
            table_metadata
                .partition_spec_by_id(file.partition_spec_id)
                .cloned()
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        "File references an unknown partition spec",
                    )
                    .with_context("partition spec id", file.partition_spec_id.to_string())
                    .with_context("file path", file.file_path())
                })
        };

        let mut summary_collector = if let Some(added) = self.added_summary_collector.clone() {
            added
        } else {
            let mut collector = SnapshotSummaryCollector::default();
            for data_file in &self.added_data_files {
                collector.add_file(
                    data_file,
                    table_metadata.current_schema().clone(),
                    partition_spec(data_file)?,
                );
            }
            for delete_file in &self.added_delete_files {
                collector.add_file(
                    delete_file,
                    table_metadata.current_schema().clone(),
                    partition_spec(delete_file)?,
                );
            }
            collector
        };

        summary_collector.set_partition_summary_limit(partition_summary_limit);

        if let Some(deleted_entries) = &self.actual_deleted_entries {
            for entry in deleted_entries {
                let data_file = entry.data_file();
                summary_collector.remove_file(
                    data_file,
                    table_metadata.current_schema().clone(),
                    partition_spec(data_file)?,
                );
            }
        } else {
            for data_file in &self.removed_data_files {
                summary_collector.remove_file(
                    data_file,
                    table_metadata.current_schema().clone(),
                    partition_spec(data_file)?,
                );
            }

            for delete_file in &self.removed_delete_files {
                summary_collector.remove_file(
                    delete_file,
                    table_metadata.current_schema().clone(),
                    partition_spec(delete_file)?,
                );
            }
        }

        for delete_file in filtered_delete_files {
            summary_collector.remove_file(
                delete_file,
                table_metadata.current_schema().clone(),
                partition_spec(delete_file)?,
            );
        }

        let previous_snapshot = table_metadata.snapshot_for_ref(&self.target_branch);

        // User-supplied snapshot properties are applied first, then the computed
        // metrics overwrite any colliding keys. This matches iceberg-java
        // (`SnapshotProducer.summary`), where computed `added-*`/`total-*` values
        // are written after user properties so a user cannot shadow them with a
        // bad (or merely wrong) value that would corrupt the snapshot summary.
        let mut additional_properties = self.snapshot_properties.clone();
        additional_properties.extend(summary_collector.build());

        let summary = Summary {
            operation: snapshot_produce_operation.operation(),
            additional_properties,
        };

        // `Overwrite` is also used for partial replace-files commits. Treating it as a table
        // truncate would report every parent file as deleted and reset totals to only the files
        // added by this commit. The producer already collected the exact removed files above, so
        // all replace-files operations must roll summaries forward incrementally.
        update_snapshot_summaries(summary, previous_snapshot.map(|s| s.summary()), false)
    }

    fn generate_manifest_list_file_path(&self, attempt: i64) -> Result<String> {
        Ok(format!(
            "{}/snap-{}-{}-{}.{}",
            self.table.metadata().metadata_location()?,
            self.snapshot_id,
            attempt,
            self.commit_uuid,
            DataFileFormat::Avro
        ))
    }

    /// Finished building the action and return the [`ActionCommit`] to the transaction.
    pub(crate) async fn commit<OP: SnapshotProduceOperation, MP: ManifestProcess>(
        mut self,
        snapshot_produce_operation: OP,
        process: MP,
    ) -> Result<ActionCommit> {
        // Manifests must be prepared before summary because `prepare_summary`
        // requires `actual_deleted_entries` populated by `prepare_manifests` to accurately
        // record deleted files and row counts (including duplicate entries).
        // If `prepare_summary` fails (e.g. partition spec lookup for a deleted file
        // fails), newly written manifest files will remain unreferenced in storage.
        let manifests = self
            .prepare_manifests(&snapshot_produce_operation, &process)
            .await?;
        let filtered_delete_files = self.filtered_delete_files(&manifests);
        let summary = self
            .prepare_summary(&snapshot_produce_operation, &filtered_delete_files)
            .map_err(|err| {
                Error::new(ErrorKind::Unexpected, "Failed to create snapshot summary.")
                    .with_source(err)
            })?;

        self.commit_prepared(manifests, summary, 0).await
    }

    /// Finalize an already-prepared set of manifests against the current table state.
    /// TEMPORARY FIX (LAK-409): remove together with the block marked LAK-409 in
    /// `spec/snapshot_summary.rs` once every affected table has had a corrected commit.
    ///
    /// Commits made before delete files dropped by the delete filter manager were counted left
    /// `total-delete-files` (and the other delete totals) too high, and each snapshot carries its
    /// parent's totals forward. This recounts the totals from `manifests`, the manifest list being
    /// committed, so the next commit to an affected table writes correct ones:
    ///
    /// 1. Compare `total-data-files`, `total-delete-files` and `total-records` with the manifest
    ///    list's counts. No manifest is read; when they match, `summary` is returned unchanged.
    /// 2. When they differ, read every manifest, recount all six totals from the live entries and
    ///    write them into the summary, with a warning naming each corrected value.
    ///
    /// Failing to read a manifest keeps the incremental totals: this must not fail a commit.
    async fn reconcile_summary_totals_temporary(
        &self,
        mut summary: Summary,
        manifests: &[ManifestFile],
    ) -> Summary {
        if summary_totals_match_manifest_list(&summary, manifests) != Some(false) {
            return summary;
        }
        let file_io = self.table.file_io().clone();
        let runtime = self.table.runtime().clone();
        let concurrency = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        let mut loads = futures::stream::iter(manifests.iter().cloned())
            .map(|manifest_file| {
                let load = spawn_load_manifest(&runtime, file_io.clone(), manifest_file);
                async move { load.await? }
            })
            .buffer_unordered(concurrency);
        let mut live = LiveSummaryTotals::default();
        while let Some(manifest) = loads.next().await {
            match manifest {
                Ok(manifest) => {
                    for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
                        live.add_live_file(entry.data_file());
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        table = %self.table.identifier(),
                        "Snapshot summary totals disagree with the manifest list, but a manifest \
                         could not be read to recount them; keeping the incremental totals: {err}"
                    );
                    return summary;
                }
            }
        }
        let changed = apply_live_summary_totals(&mut summary, &live);
        tracing::warn!(
            table = %self.table.identifier(),
            snapshot_id = self.snapshot_id,
            "Corrected snapshot summary totals that disagreed with the table's manifests \
             (LAK-409): {}",
            changed.join(", ")
        );
        summary
    }

    pub(crate) async fn commit_prepared(
        self,
        manifests: Vec<ManifestFile>,
        summary: Summary,
        manifest_list_attempt: i64,
    ) -> Result<ActionCommit> {
        // TEMPORARY (LAK-409): remove with `reconcile_summary_totals_temporary`.
        let summary = self
            .reconcile_summary_totals_temporary(summary, &manifests)
            .await;
        validate_replace_records(&summary)?;
        let manifest_list_path = self.generate_manifest_list_file_path(manifest_list_attempt)?;
        let next_seq_num = self.table.metadata().next_sequence_number();
        let first_row_id = self.table.metadata().next_row_id();
        let parent_snapshot_id = self
            .table
            .metadata()
            .snapshot_for_ref(&self.target_branch)
            .map(|snapshot| snapshot.snapshot_id());

        let raw_output = self
            .table
            .file_io()
            .new_output(manifest_list_path.clone())?;

        let (writer, encryption_key_id) = match self.table.encryption_manager() {
            Some(em) => {
                let encrypted_output = em.encrypt(raw_output);
                let key_id = em
                    .encrypt_manifest_list_key_metadata(encrypted_output.key_metadata())
                    .await?;
                (encrypted_output.writer().await?, Some(key_id))
            }
            None => (raw_output.writer().await?, None),
        };

        let mut manifest_list_writer = match self.table.metadata().format_version() {
            FormatVersion::V1 => {
                ManifestListWriter::v1(writer, self.snapshot_id, parent_snapshot_id)
            }
            FormatVersion::V2 => {
                ManifestListWriter::v2(writer, self.snapshot_id, parent_snapshot_id, next_seq_num)
            }
            FormatVersion::V3 => ManifestListWriter::v3(
                writer,
                self.snapshot_id,
                parent_snapshot_id,
                next_seq_num,
                Some(first_row_id),
            ),
        };

        manifest_list_writer.add_manifests(manifests.into_iter())?;
        let writer_next_row_id = manifest_list_writer.next_row_id();
        manifest_list_writer.close().await?;

        let commit_ts = chrono::Utc::now().timestamp_millis();
        let new_snapshot = Snapshot::builder()
            .with_manifest_list(manifest_list_path)
            .with_snapshot_id(self.snapshot_id)
            .with_parent_snapshot_id(parent_snapshot_id)
            .with_sequence_number(next_seq_num)
            .with_summary(summary)
            .with_schema_id(self.table.metadata().current_schema_id())
            .with_encryption_key_id(encryption_key_id)
            .with_timestamp_ms(commit_ts);

        let new_snapshot = if let Some(writer_next_row_id) = writer_next_row_id {
            let assigned_rows = writer_next_row_id - self.table.metadata().next_row_id();
            new_snapshot
                .with_row_range(first_row_id, assigned_rows)
                .build()
        } else {
            new_snapshot.build()
        };

        let encryption_key_updates: Vec<TableUpdate> = self
            .table
            .encryption_manager()
            .map(|em| {
                em.with_encryption_keys(|keys| {
                    keys.values()
                        .filter(|k| self.table.metadata().encryption_key(k.key_id()).is_none())
                        .map(|k| TableUpdate::AddEncryptionKey {
                            encryption_key: k.clone(),
                        })
                        .collect()
                })
            })
            .unwrap_or_default();

        let updates = [
            encryption_key_updates,
            vec![
                TableUpdate::AddSnapshot {
                    snapshot: new_snapshot,
                },
                TableUpdate::SetSnapshotRef {
                    ref_name: self.target_branch.clone(),
                    reference: SnapshotReference::new(
                        self.snapshot_id,
                        SnapshotRetention::branch(None, None, None),
                    ),
                },
            ],
        ]
        .concat();

        let requirements = vec![
            TableRequirement::UuidMatch {
                uuid: self.table.metadata().uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: self.target_branch,
                snapshot_id: parent_snapshot_id,
            },
        ];

        Ok(ActionCommit::new(updates, requirements))
    }

    pub(crate) fn set_new_data_file_sequence_number(&mut self, sequence_number: i64) {
        self.new_data_file_sequence_number = Some(sequence_number);
    }

    pub(crate) fn set_delete_file_cleanup_min_data_sequence_number(
        &mut self,
        sequence_number: i64,
    ) {
        self.delete_file_cleanup_min_data_sequence_number = Some(sequence_number);
    }

    pub(crate) fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    pub(crate) fn set_manifest_write_concurrency(&mut self, concurrency: usize) {
        self.manifest_write_concurrency = concurrency;
    }

    pub(crate) fn set_manifest_counter(&mut self, manifest_counter: Arc<AtomicU64>) {
        self.manifest_counter = manifest_counter;
    }

    pub(crate) fn set_snapshot_properties(&mut self, snapshot_properties: HashMap<String, String>) {
        self.snapshot_properties = snapshot_properties;
    }

    pub(crate) fn set_target_branch(&mut self, target_branch: String) {
        self.target_branch = target_branch;
    }

    pub(crate) fn target_branch(&self) -> &str {
        &self.target_branch
    }

    pub(crate) fn enable_delete_filter_manager(&mut self, load_concurrency: usize) -> Result<()> {
        if self.delete_filter_manager.is_some() {
            return Ok(());
        }

        let metadata = self.table.metadata();
        let mut manager = ManifestFilterManager::new(
            self.table.file_io().clone(),
            ManifestWriterContext::new(
                metadata.metadata_location()?,
                self.commit_uuid,
                self.manifest_counter.clone(),
                metadata.format_version(),
                self.snapshot_id,
                self.table.file_io().clone(),
                self.table.encryption_manager_ref(),
            ),
        );
        manager.set_load_concurrency(load_concurrency);
        manager.set_runtime(self.table.runtime().clone());

        for file in &self.removed_delete_files {
            manager.delete_file(file.clone())?;
        }

        self.delete_filter_manager = Some(manager);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{Literal, NestedField, PrimitiveType, Schema, Type, VariantType};

    #[test]
    fn test_validate_partition_value_for_legacy_void_non_primitive_source() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "v", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap();
        let partition_spec: PartitionSpec = serde_json::from_value(serde_json::json!({
            "spec-id": 0,
            "fields": [
                {
                    "source-id": 2,
                    "field-id": 1000,
                    "name": "v_part",
                    "transform": "void"
                },
                {
                    "source-id": 1,
                    "field-id": 1001,
                    "name": "id_part",
                    "transform": "identity"
                }
            ]
        }))
        .unwrap();
        let partition_type = partition_spec.partition_type(&schema).unwrap();

        let ok = Struct::from_iter([None, Some(Literal::int(42))]);
        SnapshotProducer::validate_partition_value(&ok, &partition_type, &partition_spec).unwrap();

        // `void` must remain null even though its compatibility result type is `int`.
        let bad = Struct::from_iter([Some(Literal::int(1)), None]);
        SnapshotProducer::validate_partition_value(&bad, &partition_type, &partition_spec)
            .unwrap_err();
    }

    fn queue_test_spec_and_schema() -> (Arc<Schema>, PartitionSpec) {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let spec = PartitionSpec::builder(schema.clone()).build().unwrap();
        (schema, spec)
    }

    fn queue_test_writer(io: &crate::io::FileIO, path: &str, data_file: &str) -> ManifestWriter {
        let (schema, spec) = queue_test_spec_and_schema();
        let mut writer =
            ManifestWriterBuilder::new(io.new_output(path).unwrap(), Some(1), schema, spec)
                .build_v2_data();
        writer
            .add_existing_file(
                crate::spec::DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(data_file.to_string())
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(100)
                    .record_count(1)
                    .partition(Struct::empty())
                    .partition_spec_id(0)
                    .build()
                    .unwrap(),
                1,
                1,
                Some(1),
            )
            .unwrap();
        writer
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_manifest_write_queue_keeps_input_order() {
        let io = crate::io::FileIO::new_with_memory();
        for limit in [1, 3, 16] {
            let mut queue = ManifestWriteQueue::new(Runtime::current(), limit);
            let mut expected = Vec::new();
            for i in 0..40 {
                let path = format!("memory:///queue/{limit}-{i}.avro");
                if i % 5 == 0 {
                    let passthrough = queue_test_writer(&io, &path, "a.parquet")
                        .write_manifest_file()
                        .await
                        .unwrap();
                    queue.push_written(passthrough);
                } else {
                    queue
                        .push_write(queue_test_writer(&io, &path, "a.parquet"))
                        .await
                        .unwrap();
                }
                expected.push(path);
            }
            let paths: Vec<_> = queue
                .finish()
                .await
                .unwrap()
                .into_iter()
                .map(|manifest| manifest.manifest_path)
                .collect();
            assert_eq!(paths, expected);
        }
    }

    /// A parent path that is a regular file makes the upload fail. The failure must reach the
    /// caller at every limit, or the commit would continue without that manifest.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_manifest_write_queue_fails_when_any_write_fails() {
        let dir = tempfile::TempDir::new().unwrap();
        let blocker = dir.path().join("not-a-dir");
        std::fs::write(&blocker, b"x").unwrap();
        let io = crate::io::FileIO::new_with_fs();
        for limit in [1, 2, 8] {
            for failing in [0, 3, 9] {
                let mut queue = ManifestWriteQueue::new(Runtime::current(), limit);
                let mut result = Ok(());
                for i in 0..10 {
                    let path = if i == failing {
                        format!("{}/bad-{limit}-{i}.avro", blocker.display())
                    } else {
                        format!("{}/ok-{limit}-{failing}-{i}.avro", dir.path().display())
                    };
                    let writer = queue_test_writer(&io, &path, "a.parquet");
                    result = queue.push_write(writer).await;
                    if result.is_err() {
                        break;
                    }
                }
                let result = match result {
                    Ok(()) => queue.finish().await.map(|_| ()),
                    Err(error) => Err(error),
                };
                assert!(
                    result.is_err(),
                    "limit {limit}, failing write {failing} must fail"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_rolling_delete_manifests_stay_within_one_partition_spec() {
        let base = crate::transaction::tests::make_v2_minimal_table();
        let metadata = base
            .metadata()
            .clone()
            .into_builder(Some(
                "memory:///rolling/metadata/1.metadata.json".to_string(),
            ))
            .set_location("memory:///rolling".to_string())
            .add_partition_spec(crate::spec::UnboundPartitionSpec::builder().build())
            .unwrap()
            .set_properties(HashMap::from([(
                MANIFEST_TARGET_SIZE_BYTES.to_string(),
                "1".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = base
            .with_metadata(Arc::new(metadata))
            .with_metadata_location("memory:///rolling/metadata/1.metadata.json".to_string());
        let unpartitioned_spec = table
            .metadata()
            .partition_specs_iter()
            .find(|spec| spec.is_unpartitioned())
            .unwrap()
            .spec_id();
        let default_spec = table.metadata().default_partition_spec_id();
        assert_ne!(unpartitioned_spec, default_spec);

        let entry = |spec_id: i32, partition: Struct, i: usize| {
            ManifestEntry::builder()
                .status(ManifestStatus::Existing)
                .snapshot_id(1)
                .sequence_number(1)
                .file_sequence_number(1)
                .data_file(
                    crate::spec::DataFileBuilder::default()
                        .content(DataContentType::Data)
                        .file_path(format!("memory:///rolling/data/{spec_id}-{i}.parquet"))
                        .file_format(DataFileFormat::Parquet)
                        .file_size_in_bytes(100)
                        .record_count(1)
                        .partition(partition)
                        .partition_spec_id(spec_id)
                        .build()
                        .unwrap(),
                )
                .build()
        };
        let mut entries = Vec::new();
        for i in 0..3 {
            entries.push(entry(
                default_spec,
                Struct::from_iter([Some(Literal::long(i as i64))]),
                i,
            ));
            entries.push(entry(unpartitioned_spec, Struct::empty(), i));
        }

        let mut producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            None,
            HashMap::new(),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        producer.set_manifest_write_concurrency(4);
        let manifests = producer.write_delete_manifests(&entries).await.unwrap();

        assert_eq!(manifests.len(), 6);
        for manifest in manifests {
            let loaded = manifest.load_manifest(table.file_io()).await.unwrap();
            assert_eq!(manifest.deleted_files_count, Some(1));
            assert_eq!(
                loaded.entries()[0].data_file().partition_spec_id,
                manifest.partition_spec_id
            );
        }
    }
}
