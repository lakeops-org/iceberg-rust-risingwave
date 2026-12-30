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

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use tokio::sync::futures::OwnedNotified;
use tokio::sync::{Notify, watch};

use crate::delete_vector::DeleteVector;
use crate::expr::Predicate::AlwaysTrue;
use crate::expr::{Bind, BoundPredicate, Predicate};
use crate::runtime::Runtime;
use crate::scan::{FileScanTask, FileScanTaskDeleteFile};
use crate::spec::DataContentType;
use crate::{Error, ErrorKind, Result};

#[derive(Debug)]
enum EqDelState {
    Loading(watch::Receiver<Option<EqDelLoadResult>>),
    Loaded(Predicate),
    /// The load finished with an error. The entry is kept in the cache so that
    /// consumers arriving after the failure still observe the original error
    /// (with its `retryable` flag) instead of a generic "missing predicate".
    /// Retryable failures may be reclaimed by [`DeleteFilter::try_start_eq_del_load`];
    /// non-retryable failures stay cached to avoid re-reading a file that
    /// cannot be read successfully.
    Failed(EqDelLoadError),
}

type EqDelLoadResult = std::result::Result<Predicate, EqDelLoadError>;

#[derive(Clone, Debug)]
struct EqDelLoadError {
    kind: ErrorKind,
    message: String,
    retryable: bool,
}

impl EqDelLoadError {
    fn from_error(error: &Error) -> Self {
        Self {
            kind: error.kind(),
            message: error.message().to_string(),
            retryable: error.retryable(),
        }
    }

    fn cancelled() -> Self {
        Self {
            kind: ErrorKind::Unexpected,
            message: "Equality delete load was cancelled before completion".to_string(),
            retryable: true,
        }
    }

    fn pos_del_cancelled() -> Self {
        Self {
            kind: ErrorKind::Unexpected,
            message: "Positional delete load was cancelled before completion".to_string(),
            retryable: true,
        }
    }

    fn into_error(self, file_path: &str) -> Error {
        Error::new(self.kind, self.message)
            .with_context("file_path", file_path)
            .with_retryable(self.retryable)
    }
}

/// State tracking for positional delete files.
/// Unlike equality deletes, positional deletes must be fully loaded before
/// the ArrowReader proceeds because retrieval is synchronous and non-blocking.
#[derive(Debug)]
enum PosDelState {
    /// The file is currently being loaded by a task.
    /// The notifier allows other tasks to wait for completion.
    Loading(Arc<Notify>),
    /// The file has been fully loaded and merged into the delete vector map.
    Loaded,
    /// The load ended without completing (error, cancellation or panic). Nothing from the
    /// file was merged into the delete vector map, so waiters must fail rather than read a
    /// map that lacks these deletes. Retryable failures may be reclaimed by
    /// [`DeleteFilter::try_start_pos_del_load`]; non-retryable failures stay cached.
    Failed(EqDelLoadError),
}

#[derive(Debug, Default)]
struct DeleteFileFilterState {
    delete_vectors: HashMap<String, Arc<Mutex<DeleteVector>>>,
    equality_deletes: HashMap<String, EqDelState>,
    positional_deletes: HashMap<String, PosDelState>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct DeleteFilter {
    state: Arc<RwLock<DeleteFileFilterState>>,
}

pub(crate) struct EqDelLoadGuard {
    filter: DeleteFilter,
    file_path: String,
    sender: watch::Sender<Option<EqDelLoadResult>>,
    completed: bool,
}

impl EqDelLoadGuard {
    pub(crate) fn finish(mut self, predicate: Predicate) {
        self.filter
            .complete_eq_del_load(&self.file_path, &self.sender, Ok(predicate));
        self.completed = true;
    }

    pub(crate) fn fail(mut self, error: &Error) {
        self.filter.complete_eq_del_load(
            &self.file_path,
            &self.sender,
            Err(EqDelLoadError::from_error(error)),
        );
        self.completed = true;
    }
}

impl Drop for EqDelLoadGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }

        self.filter.complete_eq_del_load(
            &self.file_path,
            &self.sender,
            Err(EqDelLoadError::cancelled()),
        );
    }
}

/// Ownership of an in-progress positional delete load.
///
/// The claimant must call [`Self::finish`] after merging the file's delete vectors, or
/// [`Self::fail`] on error. If the guard is dropped without either (the load future was
/// cancelled, an error short-circuited the load stream, or a panic unwound), the file is
/// marked failed and every waiter is woken, so no task waits forever on a load that will
/// never finish.
pub(crate) struct PosDelLoadGuard {
    filter: DeleteFilter,
    file_path: String,
    completed: bool,
}

impl PosDelLoadGuard {
    pub(crate) fn finish(mut self) {
        self.filter.complete_pos_del_load(&self.file_path, None);
        self.completed = true;
    }

    pub(crate) fn fail(mut self, error: &Error) {
        self.filter
            .complete_pos_del_load(&self.file_path, Some(EqDelLoadError::from_error(error)));
        self.completed = true;
    }
}

impl Drop for PosDelLoadGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }

        self.filter
            .complete_pos_del_load(&self.file_path, Some(EqDelLoadError::pos_del_cancelled()));
    }
}

/// Action to take when trying to start loading a positional delete file
pub(crate) enum PosDelLoadAction {
    /// The file is not loaded, the caller should load it and complete the guard.
    Load(PosDelLoadGuard),
    /// The file is already loaded, nothing to do.
    AlreadyLoaded,
    /// The file is currently being loaded by another task.
    /// The caller *must* await this future to ensure data availability before
    /// returning, as subsequent access (get_delete_vector) is synchronous. The
    /// future is created under the state lock so it cannot miss the loader's
    /// `notify_waiters()` (which stores no permit).
    WaitFor(OwnedNotified),
    /// An earlier load failed with a non-retryable error.
    Failed(Error),
}

impl DeleteFilter {
    /// Create a new DeleteFilter with the given runtime.
    pub(crate) fn new(_runtime: Runtime) -> Self {
        Self::default()
    }

    /// Retrieve a delete vector for the data file associated with a given file scan task
    pub(crate) fn get_delete_vector(
        &self,
        file_scan_task: &FileScanTask,
    ) -> Option<Arc<Mutex<DeleteVector>>> {
        self.get_delete_vector_for_path(file_scan_task.data_file_path())
    }

    /// Retrieve a delete vector for a data file
    pub(crate) fn get_delete_vector_for_path(
        &self,
        data_file_path: &str,
    ) -> Option<Arc<Mutex<DeleteVector>>> {
        self.state
            .read()
            .ok()
            .and_then(|st| st.delete_vectors.get(data_file_path).cloned())
    }

    pub(crate) fn try_start_eq_del_load(&self, file_path: &str) -> Option<EqDelLoadGuard> {
        let mut state = self.state.write().unwrap();

        match state.equality_deletes.get(file_path) {
            // Skip if already loaded/loading - another task owns it
            Some(EqDelState::Loading(_) | EqDelState::Loaded(_)) => return None,
            // A non-retryable failure is cached: re-reading the file would fail
            // identically, so keep serving the recorded error instead of
            // re-issuing doomed reads.
            Some(EqDelState::Failed(error)) if !error.retryable => return None,
            // A retryable failure may be reclaimed so that this attempt can
            // retry the load.
            Some(EqDelState::Failed(_)) | None => {}
        }

        // Mark as loading to prevent duplicate work
        let (sender, receiver) = watch::channel(None);
        state
            .equality_deletes
            .insert(file_path.to_string(), EqDelState::Loading(receiver));

        Some(EqDelLoadGuard {
            filter: self.clone(),
            file_path: file_path.to_string(),
            sender,
            completed: false,
        })
    }

    /// Attempts to mark a positional delete file as "loading".
    ///
    /// Returns an action dictating whether the caller should load the file,
    /// wait for another task to load it, or do nothing.
    pub(crate) fn try_start_pos_del_load(&self, file_path: &str) -> PosDelLoadAction {
        let mut state = self.state.write().unwrap();

        match state.positional_deletes.get(file_path) {
            Some(PosDelState::Loaded) => return PosDelLoadAction::AlreadyLoaded,
            Some(PosDelState::Loading(notify)) => {
                return PosDelLoadAction::WaitFor(notify.clone().notified_owned());
            }
            Some(PosDelState::Failed(error)) if !error.retryable => {
                return PosDelLoadAction::Failed(error.clone().into_error(file_path));
            }
            // A retryable failure may be reclaimed so that this attempt retries the load.
            Some(PosDelState::Failed(_)) | None => {}
        }

        let notifier = Arc::new(Notify::new());
        state
            .positional_deletes
            .insert(file_path.to_string(), PosDelState::Loading(notifier));

        PosDelLoadAction::Load(PosDelLoadGuard {
            filter: self.clone(),
            file_path: file_path.to_string(),
            completed: false,
        })
    }

    /// Waits for another task's load of a positional delete file and reports its outcome.
    ///
    /// `notified` must come from [`PosDelLoadAction::WaitFor`]. Returns `Ok` only once the
    /// file is `Loaded`, i.e. its delete vectors are merged; a failed load is returned as an
    /// error so the caller never reads data without these deletes. If a failed load was
    /// reclaimed by a retry before this waiter observed it, the waiter waits for the retry.
    pub(crate) async fn wait_for_pos_del_load(
        &self,
        file_path: &str,
        mut notified: OwnedNotified,
    ) -> Result<()> {
        loop {
            notified.await;
            let state = self.state.read().unwrap();
            match state.positional_deletes.get(file_path) {
                Some(PosDelState::Loaded) => return Ok(()),
                Some(PosDelState::Failed(error)) => {
                    return Err(error.clone().into_error(file_path));
                }
                Some(PosDelState::Loading(notify)) => {
                    notified = notify.clone().notified_owned();
                }
                None => {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "Positional delete load state disappeared while waiting",
                    )
                    .with_context("file_path", file_path));
                }
            }
        }
    }

    /// Records the end of a positional delete load and wakes every waiter.
    /// `None` marks the file loaded; `Some(error)` marks it failed.
    fn complete_pos_del_load(&self, file_path: &str, failure: Option<EqDelLoadError>) {
        // Runs from `PosDelLoadGuard::drop`, so it must not panic on a poisoned lock:
        // panicking while unwinding would abort the process.
        let notify = {
            let mut state = self
                .state
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let new_state = match failure {
                None => PosDelState::Loaded,
                Some(error) => PosDelState::Failed(error),
            };
            match state
                .positional_deletes
                .insert(file_path.to_string(), new_state)
            {
                Some(PosDelState::Loading(notify)) => Some(notify),
                _ => None,
            }
        };

        if let Some(notify) = notify {
            notify.notify_waiters();
        }
    }

    pub(crate) async fn get_equality_delete_predicate_for_delete_file_path(
        &self,
        file_path: &str,
    ) -> Result<Option<Predicate>> {
        let mut receiver = {
            match self.state.read().unwrap().equality_deletes.get(file_path) {
                None => return Ok(None),
                Some(EqDelState::Loading(receiver)) => receiver.clone(),
                Some(EqDelState::Loaded(predicate)) => {
                    return Ok(Some(predicate.clone()));
                }
                Some(EqDelState::Failed(error)) => {
                    return Err(error.clone().into_error(file_path));
                }
            }
        };

        loop {
            if let Some(result) = { receiver.borrow_and_update().clone() } {
                return result
                    .map(Some)
                    .map_err(|error| error.into_error(file_path));
            }

            receiver.changed().await.map_err(|_| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Equality delete load ended without publishing a result",
                )
                .with_context("file_path", file_path)
                .with_retryable(true)
            })?;
        }
    }

    /// Builds eq delete predicate for the provided task.
    pub(crate) async fn build_equality_delete_predicate(
        &self,
        file_scan_task: &FileScanTask,
    ) -> Result<Option<BoundPredicate>> {
        // * Filter the task's deletes into just the Equality deletes
        // * Retrieve the unbound predicate for each from self.state.equality_deletes
        // * Logical-AND them all together to get a single combined `Predicate`
        // * Bind the predicate to the task's schema to get a `BoundPredicate`

        let mut combined_predicate = AlwaysTrue;
        for delete in &file_scan_task.deletes {
            if !is_equality_delete(delete) {
                continue;
            }

            let Some(predicate) = self
                .get_equality_delete_predicate_for_delete_file_path(&delete.file_path)
                .await?
            else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Missing predicate for equality delete file '{}'",
                        delete.file_path
                    ),
                ));
            };

            combined_predicate = combined_predicate.and(predicate);
        }

        if combined_predicate == AlwaysTrue {
            return Ok(None);
        }

        let bound_predicate = combined_predicate
            .bind(file_scan_task.schema.clone(), file_scan_task.case_sensitive)?;
        Ok(Some(bound_predicate))
    }

    pub(crate) fn upsert_delete_vector(
        &mut self,
        data_file_path: String,
        delete_vector: DeleteVector,
    ) {
        let mut state = self.state.write().unwrap();

        let Some(entry) = state.delete_vectors.get_mut(&data_file_path) else {
            state
                .delete_vectors
                .insert(data_file_path, Arc::new(Mutex::new(delete_vector)));
            return;
        };

        *entry.lock().unwrap() |= delete_vector;
    }

    fn complete_eq_del_load(
        &self,
        delete_file_path: &str,
        sender: &watch::Sender<Option<EqDelLoadResult>>,
        result: EqDelLoadResult,
    ) {
        // This runs from `EqDelLoadGuard::drop` as well, so it must not panic on a
        // poisoned lock: panicking while unwinding would abort the process. The
        // guarded state stays consistent under poison recovery because the update
        // below is a plain map insert.
        let mut state = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match &result {
            Ok(predicate) => {
                state.equality_deletes.insert(
                    delete_file_path.to_string(),
                    EqDelState::Loaded(predicate.clone()),
                );
            }
            Err(error) => {
                state.equality_deletes.insert(
                    delete_file_path.to_string(),
                    EqDelState::Failed(error.clone()),
                );
            }
        }
        sender.send_replace(Some(result));
    }
}

pub(crate) fn is_equality_delete(f: &FileScanTaskDeleteFile) -> bool {
    matches!(f.file_type, DataContentType::EqualityDeletes)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::fs::File;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::Schema as ArrowSchema;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;
    use tempfile::TempDir;

    use super::*;
    use crate::arrow::caching_delete_file_loader::CachingDeleteFileLoader;
    use crate::expr::Reference;
    use crate::io::FileIO;
    use crate::spec::{DataFileFormat, Datum, NestedField, PrimitiveType, Schema, Type};

    type ArrowSchemaRef = Arc<ArrowSchema>;

    const FIELD_ID_POSITIONAL_DELETE_FILE_PATH: u64 = 2147483546;
    const FIELD_ID_POSITIONAL_DELETE_POS: u64 = 2147483545;

    // Regression test for the positional-delete lost-wakeup hang.
    //
    // Drives the real API through the losing interleaving: the loader fires
    // `notify_waiters()` (via `finish_pos_del_load`) *before* the waiter awaits the notifier
    // handed back by `WaitFor`. `notify_waiters()` stores no permit, so this only completes if
    // the waiter's `Notified` was created before the signal. Because `WaitFor` now carries an
    // `OwnedNotified` created under the lock in `try_start_pos_del_load`, it is; on the old
    // `WaitFor(Arc<Notify>)` contract the waiter created its `Notified` too late and hung.
    #[tokio::test]
    async fn test_wait_for_completes_when_load_finishes_before_await() {
        let filter = DeleteFilter::new(Runtime::current());
        let path = "s3://bucket/pos-delete.parquet";

        let PosDelLoadAction::Load(load_guard) = filter.try_start_pos_del_load(path) else {
            panic!("expected Load for an unclaimed file");
        };

        let PosDelLoadAction::WaitFor(notified) = filter.try_start_pos_del_load(path) else {
            panic!("expected WaitFor for an in-progress load");
        };

        // Loader completes and signals before the waiter awaits.
        load_guard.finish();

        let waited = tokio::time::timeout(
            Duration::from_secs(5),
            filter.wait_for_pos_del_load(path, notified),
        )
        .await;
        assert!(
            matches!(waited, Ok(Ok(()))),
            "WaitFor must resolve successfully after the load finishes"
        );
        assert!(matches!(
            filter.try_start_pos_del_load(path),
            PosDelLoadAction::AlreadyLoaded
        ));
    }

    fn claim_pos_del(filter: &DeleteFilter, path: &str) -> PosDelLoadGuard {
        match filter.try_start_pos_del_load(path) {
            PosDelLoadAction::Load(guard) => guard,
            _ => panic!("expected Load for {path}"),
        }
    }

    fn wait_pos_del(filter: &DeleteFilter, path: &str) -> OwnedNotified {
        match filter.try_start_pos_del_load(path) {
            PosDelLoadAction::WaitFor(notified) => notified,
            _ => panic!("expected WaitFor for {path}"),
        }
    }

    // A load that fails wakes every waiter with the load's error instead of leaving them
    // waiting forever, and a retryable failure can be reclaimed and loaded again.
    #[tokio::test]
    async fn test_positional_delete_load_failure_wakes_waiters_and_allows_retry() {
        let filter = DeleteFilter::default();
        let path = "s3://bucket/pos-delete.parquet";
        let load_guard = claim_pos_del(&filter, path);
        let waiters = [wait_pos_del(&filter, path), wait_pos_del(&filter, path)];

        let load_error =
            Error::new(ErrorKind::Unexpected, "io timeout reached").with_retryable(true);
        load_guard.fail(&load_error);

        for notified in waiters {
            let error = tokio::time::timeout(
                Duration::from_secs(5),
                filter.wait_for_pos_del_load(path, notified),
            )
            .await
            .expect("positional delete waiter hung")
            .expect_err("a failed load must not let waiters read without its deletes");
            assert_eq!(error.kind(), ErrorKind::Unexpected);
            assert_eq!(error.message(), "io timeout reached");
            assert!(error.retryable());
        }

        claim_pos_del(&filter, path).finish();
        assert!(matches!(
            filter.try_start_pos_del_load(path),
            PosDelLoadAction::AlreadyLoaded
        ));
    }

    // A non-retryable failure stays cached: later callers get the original error at once
    // instead of re-reading a file that cannot be read.
    #[tokio::test]
    async fn test_positional_delete_non_retryable_failure_is_cached() {
        let filter = DeleteFilter::default();
        let path = "s3://bucket/corrupt.parquet";
        claim_pos_del(&filter, path).fail(&Error::new(ErrorKind::DataInvalid, "bad footer"));

        let PosDelLoadAction::Failed(error) = filter.try_start_pos_del_load(path) else {
            panic!("expected the cached failure");
        };
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert_eq!(error.message(), "bad footer");
        assert!(!error.retryable());
    }

    // Dropping the guard without completing it (a cancelled load future, an error that
    // short-circuited the load stream, or a panic) fails the load and wakes the waiters.
    #[tokio::test]
    async fn test_positional_delete_dropped_guard_wakes_waiters() {
        let filter = DeleteFilter::default();
        let path = "s3://bucket/pos-delete.parquet";
        let load_guard = claim_pos_del(&filter, path);
        let notified = wait_pos_del(&filter, path);

        let loader = tokio::spawn(async move {
            let _held = load_guard;
            futures::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;
        loader.abort();

        let error = tokio::time::timeout(
            Duration::from_secs(5),
            filter.wait_for_pos_del_load(path, notified),
        )
        .await
        .expect("waiter hung after the loading task was cancelled")
        .expect_err("a cancelled load must surface as an error");
        assert!(error.retryable(), "a cancelled load may be retried");

        claim_pos_del(&filter, path).finish();
    }

    // A waiter that wakes after a failed load was already reclaimed by a retry waits for
    // the retry's outcome instead of failing on the stale failure.
    #[tokio::test]
    async fn test_positional_delete_waiter_follows_reclaimed_retry() {
        let filter = DeleteFilter::default();
        let path = "s3://bucket/pos-delete.parquet";
        let first = claim_pos_del(&filter, path);
        let notified = wait_pos_del(&filter, path);

        first.fail(&Error::new(ErrorKind::Unexpected, "throttled").with_retryable(true));
        let retry = claim_pos_del(&filter, path);

        let waiter = filter.wait_for_pos_del_load(path, notified);
        tokio::pin!(waiter);
        assert!(
            futures::poll!(&mut waiter).is_pending(),
            "the waiter must wait for the in-progress retry"
        );

        retry.finish();
        let waited = tokio::time::timeout(Duration::from_secs(5), waiter).await;
        assert!(matches!(waited, Ok(Ok(()))));
    }

    #[tokio::test]
    async fn test_equality_delete_load_failure_wakes_waiters_and_allows_retry() {
        let filter = DeleteFilter::default();
        let load_guard = filter.try_start_eq_del_load("eq-del.parquet").unwrap();

        let waiter_one =
            filter.get_equality_delete_predicate_for_delete_file_path("eq-del.parquet");
        let waiter_two =
            filter.get_equality_delete_predicate_for_delete_file_path("eq-del.parquet");
        tokio::pin!(waiter_one);
        tokio::pin!(waiter_two);

        assert!(futures::poll!(&mut waiter_one).is_pending());
        assert!(futures::poll!(&mut waiter_two).is_pending());

        let load_error =
            Error::new(ErrorKind::Unexpected, "io timeout reached").with_retryable(true);
        load_guard.fail(&load_error);

        for waiter in [waiter_one, waiter_two] {
            let error = tokio::time::timeout(Duration::from_secs(1), waiter)
                .await
                .expect("equality delete waiter hung")
                .expect_err("failed equality delete load should propagate an error");
            assert_eq!(error.kind(), ErrorKind::Unexpected);
            assert_eq!(error.message(), "io timeout reached");
            assert!(error.retryable());
        }

        let predicate = Reference::new("id").equal_to(Datum::long(10));
        filter
            .try_start_eq_del_load("eq-del.parquet")
            .expect("failed loads must be retryable")
            .finish(predicate.clone());

        assert_eq!(
            filter
                .get_equality_delete_predicate_for_delete_file_path("eq-del.parquet")
                .await
                .unwrap(),
            Some(predicate)
        );

        let cancelled_guard = filter
            .try_start_eq_del_load("cancelled-eq-del.parquet")
            .unwrap();
        drop(cancelled_guard);
        assert!(
            filter
                .try_start_eq_del_load("cancelled-eq-del.parquet")
                .is_some(),
            "dropping an in-flight load must not leave a stale Loading entry"
        );
    }

    #[tokio::test]
    async fn test_late_consumers_observe_original_error_and_non_retryable_failures_are_cached() {
        let filter = DeleteFilter::default();
        let load_guard = filter.try_start_eq_del_load("eq-del.parquet").unwrap();

        // Fail with a non-retryable error before any waiter registers.
        let load_error = Error::new(ErrorKind::DataInvalid, "malformed equality delete file");
        assert!(!load_error.retryable());
        load_guard.fail(&load_error);

        // A consumer arriving only after the failure (it never observed the
        // `Loading` state) must still receive the original error with its
        // retryable flag, not a generic "missing predicate" error.
        let error = filter
            .get_equality_delete_predicate_for_delete_file_path("eq-del.parquet")
            .await
            .expect_err("cached equality delete failure should propagate");
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert_eq!(error.message(), "malformed equality delete file");
        assert!(!error.retryable());

        // Non-retryable failures are cached: re-reading the file would fail
        // identically, so no new load may be claimed.
        assert!(
            filter.try_start_eq_del_load("eq-del.parquet").is_none(),
            "non-retryable failures must not be reloaded"
        );

        // The cached error keeps being served on subsequent lookups.
        let error = filter
            .get_equality_delete_predicate_for_delete_file_path("eq-del.parquet")
            .await
            .expect_err("cached equality delete failure should keep propagating");
        assert_eq!(error.message(), "malformed equality delete file");
    }

    #[tokio::test]
    async fn test_delete_file_filter_load_deletes() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path();
        let file_io = FileIO::new_with_fs();

        let delete_file_loader =
            CachingDeleteFileLoader::new(file_io.clone(), 10, Runtime::current());

        let file_scan_tasks = setup(table_location);

        let delete_filter = delete_file_loader
            .load_deletes(&file_scan_tasks[0].deletes, file_scan_tasks[0].schema_ref())
            .await
            .unwrap()
            .unwrap();

        let result = delete_filter
            .get_delete_vector(&file_scan_tasks[0])
            .unwrap();
        assert_eq!(result.lock().unwrap().len(), 12); // pos dels from pos del file 1 and 2

        let delete_filter = delete_file_loader
            .load_deletes(&file_scan_tasks[1].deletes, file_scan_tasks[1].schema_ref())
            .await
            .unwrap()
            .unwrap();

        let result = delete_filter
            .get_delete_vector(&file_scan_tasks[1])
            .unwrap();
        assert_eq!(result.lock().unwrap().len(), 8); // no pos dels for file 3
    }

    pub(crate) fn setup(table_location: &Path) -> Vec<FileScanTask> {
        let data_file_schema = Arc::new(Schema::builder().build().unwrap());
        let positional_delete_schema = create_pos_del_schema();

        let file_path_values = [
            vec![format!("{}/1.parquet", table_location.to_str().unwrap()); 8],
            vec![format!("{}/1.parquet", table_location.to_str().unwrap()); 8],
            vec![format!("{}/2.parquet", table_location.to_str().unwrap()); 8],
        ];
        let pos_values = [
            vec![0i64, 1, 3, 5, 6, 8, 1022, 1023],
            vec![0i64, 1, 3, 5, 20, 21, 22, 23],
            vec![0i64, 1, 3, 5, 6, 8, 1022, 1023],
        ];

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        for n in 1..=3 {
            let file_path_vals = file_path_values.get(n - 1).unwrap();
            let file_path_col = Arc::new(StringArray::from_iter_values(file_path_vals));

            let pos_vals = pos_values.get(n - 1).unwrap();
            let pos_col = Arc::new(Int64Array::from_iter_values(pos_vals.clone()));

            let positional_deletes_to_write = RecordBatch::try_new(
                positional_delete_schema.clone(),
                vec![file_path_col.clone(), pos_col.clone()],
            )
            .unwrap();

            let file = File::create(format!(
                "{}/pos-del-{}.parquet",
                table_location.to_str().unwrap(),
                n
            ))
            .unwrap();
            let mut writer = ArrowWriter::try_new(
                file,
                positional_deletes_to_write.schema(),
                Some(props.clone()),
            )
            .unwrap();

            writer
                .write(&positional_deletes_to_write)
                .expect("Writing batch");

            // writer must be closed to write footer
            writer.close().unwrap();
        }

        let pos_del_1 = FileScanTaskDeleteFile::builder()
            .with_file_path(format!(
                "{}/pos-del-1.parquet",
                table_location.to_str().unwrap()
            ))
            .with_file_size_in_bytes(
                std::fs::metadata(format!(
                    "{}/pos-del-1.parquet",
                    table_location.to_str().unwrap()
                ))
                .unwrap()
                .len(),
            )
            .with_file_type(DataContentType::PositionDeletes)
            .with_partition_spec_id(0)
            .build();

        let pos_del_2 = FileScanTaskDeleteFile::builder()
            .with_file_path(format!(
                "{}/pos-del-2.parquet",
                table_location.to_str().unwrap()
            ))
            .with_file_size_in_bytes(
                std::fs::metadata(format!(
                    "{}/pos-del-2.parquet",
                    table_location.to_str().unwrap()
                ))
                .unwrap()
                .len(),
            )
            .with_file_type(DataContentType::PositionDeletes)
            .with_partition_spec_id(0)
            .build();

        let pos_del_3 = FileScanTaskDeleteFile::builder()
            .with_file_path(format!(
                "{}/pos-del-3.parquet",
                table_location.to_str().unwrap()
            ))
            .with_file_size_in_bytes(
                std::fs::metadata(format!(
                    "{}/pos-del-3.parquet",
                    table_location.to_str().unwrap()
                ))
                .unwrap()
                .len(),
            )
            .with_file_type(DataContentType::PositionDeletes)
            .with_partition_spec_id(0)
            .build();

        let file_scan_tasks = vec![
            FileScanTask::builder()
                .with_file_size_in_bytes(0)
                .with_start(0)
                .with_length(0)
                .with_data_file_path(format!("{}/1.parquet", table_location.to_str().unwrap()))
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(data_file_schema.clone())
                .with_project_field_ids(vec![])
                .with_deletes(vec![pos_del_1.into(), pos_del_2.clone().into()])
                .with_case_sensitive(false)
                .build(),
            FileScanTask::builder()
                .with_file_size_in_bytes(0)
                .with_start(0)
                .with_length(0)
                .with_data_file_path(format!("{}/2.parquet", table_location.to_str().unwrap()))
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(data_file_schema.clone())
                .with_project_field_ids(vec![])
                .with_deletes(vec![pos_del_3.into()])
                .with_case_sensitive(false)
                .build(),
        ];

        file_scan_tasks
    }

    pub(crate) fn create_pos_del_schema() -> ArrowSchemaRef {
        let fields = vec![
            arrow_schema::Field::new("file_path", arrow_schema::DataType::Utf8, false)
                .with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    FIELD_ID_POSITIONAL_DELETE_FILE_PATH.to_string(),
                )])),
            arrow_schema::Field::new("pos", arrow_schema::DataType::Int64, false).with_metadata(
                HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    FIELD_ID_POSITIONAL_DELETE_POS.to_string(),
                )]),
            ),
        ];
        Arc::new(arrow_schema::Schema::new(fields))
    }

    #[tokio::test]
    async fn test_build_equality_delete_predicate_case_sensitive() {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "Id", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );

        // ---------- fake FileScanTask ----------
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(0)
            .with_start(0)
            .with_length(0)
            .with_data_file_path("data.parquet".to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(vec![])
            .with_deletes(vec![
                FileScanTaskDeleteFile::builder()
                    .with_file_path("eq-del.parquet".to_string())
                    .with_file_size_in_bytes(1) // never read; this test fails before opening the file
                    .with_file_type(DataContentType::EqualityDeletes)
                    .with_partition_spec_id(0)
                    .build()
                    .into(),
            ])
            .with_case_sensitive(true)
            .build();

        let filter = DeleteFilter::new(Runtime::current());

        // ---------- insert equality delete predicate ----------
        let pred = Reference::new("id").equal_to(Datum::long(10));

        filter
            .try_start_eq_del_load("eq-del.parquet")
            .unwrap()
            .finish(pred);

        // ---------- should FAIL ----------
        let result = filter.build_equality_delete_predicate(&task).await;

        assert!(
            result.is_err(),
            "case_sensitive=true should fail when column case mismatches"
        );
    }
}
