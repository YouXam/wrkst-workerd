// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! `workerd import-durable-objects`: the Durable Objects each instance kept on its disk before
//! cluster mode, into the cluster's bucket (`cluster/import.rs` does the writing).
//!
//! The config names what to import: every durable namespace (`uniqueKey`) whose worker stores
//! objects on a `durableObjectStorage.localDisk`, in that disk service's directory; and a
//! Workflow's namespace, in its `bindingService` worker's, as the server files it
//! (`workflow_namespace_key`).

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;

use capnp::message::ReaderOptions;
use cluster::Bucket;
use cluster::compose::workflow_namespace_key;
use cluster::import::Alarm;
use cluster::import::Outcome;
use workerd_capnp::config;
use workerd_capnp::service;
use workerd_capnp::worker;
use workerd_server::bridge::ffi;

use crate::deployments;

/// One namespace's objects, where an instance from before cluster mode kept them.
#[derive(Debug, PartialEq, Eq)]
pub struct Stored {
    /// The namespace's `uniqueKey`, which names its directory beneath the disk's.
    pub unique_key: String,
    /// The namespace's directory.
    pub directory: PathBuf,
}

impl Stored {
    /// The namespace as the command's lines name it: its directory, then its key.
    fn what(&self) -> String {
        format!("{} ({})", self.directory.display(), self.unique_key)
    }
}

fn error(e: impl std::fmt::Display) -> Vec<String> {
    vec![format!("import-durable-objects: {e}")]
}

fn text(value: capnp::Result<capnp::text::Reader<'_>>) -> Result<String, Vec<String>> {
    deployments::text(value).map_err(|e| error(format!("a config text: {e}")))
}

/// The namespace directories `bytes`, an encoded config, names, for `directories`' overrides of
/// the disk services' (`--directory-path`).
pub fn stored(
    bytes: &[u8],
    directories: &HashMap<String, String>,
) -> Result<Vec<Stored>, Vec<String>> {
    let mut bytes = bytes;
    let options = *ReaderOptions::new().traversal_limit_in_words(None);
    let message =
        capnp::serialize::read_message(&mut bytes, options).map_err(|e| error(format!("{e}")))?;
    let root = message
        .get_root::<config::Reader<'_>>()
        .map_err(|e| error(format!("{e}")))?;
    let services = root.get_services().map_err(|e| error(format!("{e}")))?;
    // The worker of each service, by name: a Workflow's storage is its bindingService's.
    let mut workers = HashMap::new();
    // The directory of each disk service, by name.
    let mut disks: HashMap<String, PathBuf> = HashMap::new();
    let cwd = std::env::current_dir().map_err(|e| error(format!("the current directory: {e}")))?;
    for service in services {
        let name = text(service.get_name())?;
        match service.which() {
            Ok(service::Which::Worker(worker)) => {
                let worker = worker.map_err(|e| error(format!("service \"{name}\": {e}")))?;
                workers.insert(name, worker);
            }
            Ok(service::Which::Disk(disk)) => {
                let disk = disk.map_err(|e| error(format!("service \"{name}\": {e}")))?;
                let path = match directories.get(&name) {
                    Some(path) => path.clone(),
                    None => text(disk.get_path())?,
                };
                if !path.is_empty() {
                    disks.insert(name, cwd.join(path));
                }
            }
            _ => {}
        }
    }
    let mut stored = Vec::new();
    for (name, worker) in &workers {
        // A namespace's objects in memory stay where they are: this instance's.
        if let Some(disk) = local_disk(worker)? {
            for namespace in worker
                .get_durable_object_namespaces()
                .map_err(|e| error(format!("service \"{name}\": {e}")))?
            {
                let Ok(worker::durable_object_namespace::Which::UniqueKey(unique_key)) =
                    namespace.which()
                else {
                    continue;
                };
                let unique_key = text(unique_key)?;
                stored.push(stored_namespace(unique_key, &disk, disks.get(&disk), name)?);
            }
        }
        // A Workflow's instances are a namespace of its bindingService's worker, keyed by
        // `workflow_namespace_key`.
        if worker.has_workflows_engine() {
            let engine = worker
                .get_workflows_engine()
                .map_err(|e| error(format!("service \"{name}\": {e}")))?;
            let workflows = engine
                .get_workflows()
                .map_err(|e| error(format!("service \"{name}\": {e}")))?;
            for workflow in workflows {
                let workflow_name = text(workflow.get_name())?;
                let binding = workflow
                    .get_binding_service()
                    .map_err(|e| error(format!("service \"{name}\": {e}")))?;
                let binding_name = text(binding.get_name())?;
                // The server refuses a Workflow without a name, or with a path separator in it.
                if workflow_name.is_empty() || workflow_name.contains(['/', '\\']) {
                    continue;
                }
                let Some(binding) = workers.get(&binding_name) else {
                    return Err(error(format!(
                        "service \"{name}\": Workflow \"{workflow_name}\" names service \
                         \"{binding_name}\", which the config does not define"
                    )));
                };
                let disk = local_disk(binding)?;
                stored.push(stored_namespace(
                    workflow_namespace_key(&workflow_name),
                    &binding_name,
                    disk.as_deref().and_then(|disk| disks.get(disk)),
                    name,
                )?);
            }
        }
    }
    stored.sort_by(|a, b| a.unique_key.cmp(&b.unique_key));
    // One unique key is one namespace: two directories under it would import two objects as
    // one.
    for pair in stored.windows(2) {
        if pair[0].unique_key == pair[1].unique_key && pair[0].directory != pair[1].directory {
            return Err(error(format!(
                "uniqueKey \"{}\" stores objects in two directories, {} and {}",
                pair[0].unique_key,
                pair[0].directory.display(),
                pair[1].directory.display()
            )));
        }
    }
    stored.dedup_by(|a, b| a.unique_key == b.unique_key);
    Ok(stored)
}

/// The name of `worker`'s `durableObjectStorage.localDisk` service, if it keeps objects on one.
fn local_disk(worker: &worker::Reader<'_>) -> Result<Option<String>, Vec<String>> {
    let Ok(worker::durable_object_storage::Which::LocalDisk(disk)) =
        worker.get_durable_object_storage().which()
    else {
        return Ok(None);
    };
    text(disk).map(Some)
}

/// Namespace `unique_key`, which service `what` stores on disk service `disk_name`, with the
/// `disk` directory the config gives that service.
fn stored_namespace(
    unique_key: String,
    disk_name: &str,
    disk: Option<&PathBuf>,
    what: &str,
) -> Result<Stored, Vec<String>> {
    if !cluster::compose::is_path_component(&unique_key) {
        return Err(error(format!(
            "service \"{what}\": uniqueKey \"{unique_key}\" is not one path component, so it \
             names no directory"
        )));
    }
    let Some(disk) = disk else {
        return Err(error(format!(
            "service \"{what}\": namespace \"{unique_key}\" stores objects on disk service \
             \"{disk_name}\", which the config gives no directory: pass --directory-path"
        )));
    };
    Ok(Stored {
        directory: disk.join(&unique_key),
        unique_key,
    })
}

/// Imports `stored` into the bucket `url`, with `options` as for `cluster.bucketOptions`,
/// printing each namespace's count as it goes. Errors are a line each, as are [`publish`]'s.
pub fn run(url: &str, options: &[String], stored: &[Stored]) -> Result<(), Vec<String>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| error(format!("a runtime: {e}")))?;
    let bucket = {
        let _entered = runtime.enter();
        cluster::open_bucket(url, options).map_err(|e| error(format!("{url}: {e}")))?
    };
    runtime.block_on(import_all(&bucket, stored))
}

async fn import_all(bucket: &Bucket, stored: &[Stored]) -> Result<(), Vec<String>> {
    cluster::import::assert_stopped(bucket, cluster::now_ms())
        .await
        .map_err(error)?;
    let mut errors = Vec::new();
    for namespace in stored {
        if let Err(more) = import_namespace(bucket, namespace).await {
            // A namespace that failed may have objects in the bucket: they are imported on the
            // next run, and the directory stays unmarked until every object is.
            errors.extend(more);
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

async fn import_namespace(bucket: &Bucket, namespace: &Stored) -> Result<(), Vec<String>> {
    let what = namespace.what();
    let dir = &namespace.directory;
    if !dir.is_dir() {
        println!("{what}: nothing on disk");
        return Ok(());
    }
    // The old instance's lease: held for the import so that none can be serving the namespace.
    let _lease = cluster::import::lease(dir).map_err(|e| error(format!("{what}: {e}")))?;
    let objects = cluster::import::objects(dir).map_err(|e| error(format!("{what}: {e}")))?;
    let (mut imported, mut present, mut empty) = (0, 0, 0);
    for object in objects {
        let key = object.key.clone();
        let outcome = cluster::import::object(bucket, &namespace.unique_key, object, settle)
            .await
            .map_err(|e| error(format!("{what}: {key}: {e}")))?;
        match outcome {
            Outcome::Imported => imported += 1,
            Outcome::Present => present += 1,
            Outcome::Empty => empty += 1,
        }
    }
    // The alarms once the objects are in: one adopted before its object is would open it empty.
    let alarms = import_alarms(bucket, namespace).await?;
    cluster::import::mark(dir).map_err(|e| error(format!("{what}: {e}")))?;
    println!(
        "{what}: {imported} imported, {present} already in the bucket, {empty} empty, \
         {alarms} alarm(s)"
    );
    Ok(())
}

/// Folds `path`'s WAL into it, through the C++ side's SQLite: a cluster lane holds a whole
/// database.
fn settle(path: &Path) -> std::result::Result<(), String> {
    let (Some(directory), Some(name)) = (
        path.parent().and_then(Path::to_str),
        path.file_name().and_then(|name| name.to_str()),
    ) else {
        return Err(format!(
            "{}: not a file name in a directory",
            path.display()
        ));
    };
    ffi::legacy_database_settle(directory, name).map_err(|e| e.to_string())
}

/// Indexes the namespace's alarms (`metadata.sqlite`), answering how many.
async fn import_alarms(bucket: &Bucket, namespace: &Stored) -> Result<usize, Vec<String>> {
    let dir = &namespace.directory;
    let what = namespace.what();
    if !dir.join("metadata.sqlite").is_file() {
        return Ok(0);
    }
    let Some(directory) = dir.to_str() else {
        return Err(error(format!("{what}: the directory name is not UTF-8")));
    };
    let rows = ffi::legacy_database_alarms(directory, "metadata.sqlite")
        .map_err(|e| error(format!("{what}: metadata.sqlite: {e}")))?;
    let rows: Vec<Alarm> = rows
        .into_iter()
        .map(|row| Alarm {
            actor: row.actor,
            at_ms: row.at_ms,
            name: row.name,
        })
        .collect();
    cluster::import::alarms(bucket, &namespace.unique_key, &rows)
        .await
        .map_err(|e| error(format!("{what}: indexing alarms: {e}")))
}

#[cfg(test)]
#[path = "import-test.rs"]
mod tests;
