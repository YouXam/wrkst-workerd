// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

use std::collections::HashMap;
use std::path::PathBuf;

use workerd_capnp::config;

use super::Stored;
use super::stored;

/// A disk service named `local` whose path is `path`, and the worker `main`: `namespace`, a
/// durable namespace with `uniqueKey` `counter`, stored where `storage` says.
fn one_namespace(
    path: Option<&str>,
    storage: impl FnOnce(workerd_capnp::worker::Builder<'_>),
) -> Vec<u8> {
    let mut message = capnp::message::Builder::new_default();
    {
        let mut root = message.init_root::<config::Builder<'_>>();
        let mut services = root.reborrow().init_services(2);
        {
            let mut disk = services.reborrow().get(0);
            disk.set_name("local");
            let mut disk = disk.init_disk();
            if let Some(path) = path {
                disk.set_path(path);
            }
        }
        let mut service = services.reborrow().get(1);
        service.set_name("main");
        let mut worker = service.init_worker();
        worker.reborrow().init_modules(0);
        let mut namespace = worker.reborrow().init_durable_object_namespaces(1).get(0);
        namespace.set_class_name("Counter");
        namespace.set_unique_key("counter");
        storage(worker);
    }
    capnp::serialize::write_message_to_words(&message)
}

/// `bytes`, with the worker's `durableObjectStorage` its local disk service.
fn local_disk(worker: workerd_capnp::worker::Builder<'_>) {
    worker.init_durable_object_storage().set_local_disk("local");
}

fn namespaces(stored: Result<Vec<Stored>, Vec<String>>) -> Vec<Stored> {
    stored.unwrap()
}

#[test]
fn a_local_disk_namespace_is_a_directory() {
    let bytes = one_namespace(Some("/data"), local_disk);
    assert_eq!(
        namespaces(stored(&bytes, &HashMap::new())),
        [Stored {
            unique_key: "counter".into(),
            directory: PathBuf::from("/data/counter"),
        }]
    );
}

#[test]
fn a_directory_path_overrides_the_disks() {
    let bytes = one_namespace(Some("/data"), local_disk);
    let directories = HashMap::from([("local".to_owned(), "/elsewhere".to_owned())]);
    assert_eq!(
        namespaces(stored(&bytes, &directories)),
        [Stored {
            unique_key: "counter".into(),
            directory: PathBuf::from("/elsewhere/counter"),
        }]
    );
}

#[test]
fn a_namespace_in_memory_stays_where_it_is() {
    let bytes = one_namespace(Some("/data"), |worker| {
        worker.init_durable_object_storage().set_in_memory(());
    });
    assert!(namespaces(stored(&bytes, &HashMap::new())).is_empty());
}

#[test]
fn a_disk_without_a_directory_is_refused() {
    let bytes = one_namespace(None, local_disk);
    let errors = stored(&bytes, &HashMap::new()).unwrap_err();
    assert!(errors[0].contains("--directory-path"), "{errors:?}");
}

#[test]
fn a_workflow_is_its_binding_services() {
    let mut message = capnp::message::Builder::new_default();
    {
        let mut root = message.init_root::<config::Builder<'_>>();
        let mut services = root.reborrow().init_services(3);
        {
            let mut disk = services.reborrow().get(0);
            disk.set_name("local");
            disk.init_disk().set_path("/data");
        }
        {
            let mut service = services.reborrow().get(1);
            service.set_name("main");
            let mut worker = service.init_worker();
            worker.reborrow().init_modules(0);
            let mut engine = worker.reborrow().init_workflows_engine();
            engine.reborrow().init_actor_class().set_name("engine");
            let mut workflow = engine.reborrow().init_workflows(1).get(0);
            workflow.set_class_name("Greeter");
            workflow.set_name("greet");
            workflow
                .reborrow()
                .init_binding_service()
                .set_name("engine");
        }
        {
            // The binding service's worker, whose disk the Workflow's namespace is on.
            let mut service = services.reborrow().get(2);
            service.set_name("engine");
            let mut worker = service.init_worker();
            worker.reborrow().init_modules(0);
            local_disk(worker);
        }
    }
    let bytes = capnp::serialize::write_message_to_words(&message);
    let stored = namespaces(stored(&bytes, &HashMap::new()));
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(stored[0].unique_key, "miniflare-workflows-greet");
    assert_eq!(
        stored[0].directory,
        PathBuf::from("/data/miniflare-workflows-greet")
    );
}
