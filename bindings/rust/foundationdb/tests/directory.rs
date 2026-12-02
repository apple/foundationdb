// Copyright 2018 foundationdb-rs developers, https://github.com/Clikengo/foundationdb-rs/graphs/contributors
//
// Licensed under the Apache License, Version 2.0, <LICENSE-APACHE or
// http://apache.org/licenses/LICENSE-2.0> or the MIT license <LICENSE-MIT or
// http://opensource.org/licenses/MIT>, at your option. This file may not be
// copied, modified, or distributed except according to those terms.

use foundationdb::directory::{DirectoryError, DirectoryLayer};

use foundationdb::directory::Directory;

use foundationdb::tuple::Subspace;
use foundationdb::*;

mod common;

#[tokio::test]
// testing basic features of the Directory, everything is tracked using with the BindingTester.
async fn test_directory() {
    let db = common::database().await.expect("cannot open fdb");

    // Scope the directory layer to a test-specific subspace: create() fails on
    // an already existing path, so reruns need a fresh state, and clearing only
    // our own subspace keeps the rest of the cluster untouched.
    let test_root = Subspace::from("test-directory");
    let directory = DirectoryLayer::new(
        test_root.subspace(&"node"),
        test_root.subspace(&"content"),
        false,
    );

    eprintln!("clearing the test subspace");
    let trx = db.create_trx().expect("cannot create txn");
    trx.clear_subspace_range(&test_root);
    trx.commit().await.expect("could not clear keys");

    eprintln!("creating directories");

    test_create_then_open_then_delete(&db, &directory, vec![String::from("application")])
        .await
        .expect("failed to run");

    test_create_then_open_then_delete(&db, &directory, vec![String::from("1"), String::from("2")])
        .await
        .expect("failed to run");
}

#[tokio::test]
async fn test_directory_rejects_occupied_bare_prefix() {
    test_directory_rejects_occupied_raw_prefix("test-directory-bare-prefix", &[]).await;
}

#[tokio::test]
async fn test_directory_rejects_occupied_ff_suffix() {
    test_directory_rejects_occupied_raw_prefix("test-directory-ff-suffix", &[0xff]).await;
}

#[tokio::test]
async fn test_directory_checks_manual_prefix_against_new_parent() {
    let db = common::database().await.expect("cannot open fdb");
    let root = Subspace::from("test-directory-manual-child");
    let content = root.subspace(&"content");
    let directory = DirectoryLayer::new(root.subspace(&"node"), content.clone(), true);
    let path = [String::from("parent"), String::from("child")];
    let trx = db.create_trx().expect("cannot create txn");
    trx.clear_subspace_range(&root);

    // Every possible prefix for the missing parent starts with the content prefix.
    let result = directory
        .create(&trx, &path, Some(content.bytes()), None)
        .await;
    assert!(matches!(result, Err(DirectoryError::DirectoryPrefixInUse)));
    assert!(!directory.exists(&trx, &path[..1]).await.unwrap());

    let manual = root.subspace(&"manual");
    let child = directory
        .create(&trx, &path, Some(manual.bytes()), None)
        .await
        .unwrap();
    assert_eq!(child.bytes().unwrap(), manual.bytes());
}

#[tokio::test]
async fn test_directory_concurrent_manual_and_automatic_prefixes() {
    let db = common::database().await.unwrap();
    let root = Subspace::from("test-directory-prefix-conflicts");
    let content = root.subspace(&"content");
    let directory = DirectoryLayer::new(root.subspace(&"node"), content.clone(), true);
    let seed_prefix = root.pack(&"seed");
    let disjoint_prefix = root.pack(&"before-content");

    for manual_first in [true, false] {
        for case in [
            "same",
            "ancestor",
            "ancestor after clear",
            "descendant",
            "disjoint",
        ] {
            // Initialize the version separately so it cannot cause the conflict.
            let init = db.create_trx().unwrap();
            init.clear_subspace_range(&root);
            directory
                .create(&init, &["seed".into()], Some(&seed_prefix), None)
                .await
                .unwrap();
            init.commit().await.unwrap();

            let auto = db.create_trx().unwrap();
            let manual = db.create_trx().unwrap();
            if case == "ancestor after clear" {
                // A content read served by this local clear cannot detect the
                // manual writer. Directory metadata must carry the conflict.
                auto.clear_subspace_range(&content);
            }
            let dir = directory
                .create(&auto, &["auto".into()], None, None)
                .await
                .unwrap();
            let prefix = dir.bytes().unwrap();
            let requested = match case {
                "same" => prefix.to_vec(),
                "ancestor" => content.bytes().to_vec(),
                "ancestor after clear" => prefix[..prefix.len() - 1].to_vec(),
                "descendant" => [prefix, &[0xff]].concat(),
                "disjoint" => disjoint_prefix.clone(),
                _ => unreachable!(),
            };
            directory
                .create(&manual, &["manual".into()], Some(&requested), None)
                .await
                .unwrap();

            let (first, second) = if manual_first {
                (manual, auto)
            } else {
                (auto, manual)
            };
            first.commit().await.unwrap();
            let result = second.commit().await;
            if case == "disjoint" {
                result.unwrap();
            } else {
                assert_eq!(
                    result.unwrap_err().code(),
                    1020,
                    "{case}, manual first = {manual_first}"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_directory_newer_minor_version_is_read_only() {
    let db = common::database().await.expect("cannot open fdb");
    let test_root = Subspace::from("test-directory-newer-minor");
    let nodes = test_root.subspace(&"node");
    let directory = DirectoryLayer::new(nodes.clone(), test_root.subspace(&"content"), false);
    let existing = vec![String::from("existing")];
    let missing = vec![String::from("missing")];

    let trx = db.create_trx().expect("cannot create txn");
    trx.clear_subspace_range(&test_root);
    let created = directory
        .create(&trx, &existing, None, None)
        .await
        .expect("cannot create directory");
    let version_key = nodes.subspace(&nodes.bytes()).pack(&b"version".as_slice());
    let version: Vec<_> = [1_u32, 1, 0]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    trx.set(&version_key, &version);
    trx.commit().await.expect("cannot commit directory fixture");

    let trx = db.create_trx().expect("cannot create txn");
    let opened = directory
        .open(&trx, &existing, None)
        .await
        .expect("newer minor version must allow reads");
    assert_eq!(created.bytes().unwrap(), opened.bytes().unwrap());
    assert!(directory.exists(&trx, &existing).await.unwrap());
    assert!(!directory.exists(&trx, &missing).await.unwrap());
    assert_eq!(directory.list(&trx, &[]).await.unwrap(), existing);
    assert!(
        directory
            .create_or_open(&trx, &existing, None, None)
            .await
            .is_ok()
    );

    assert!(matches!(
        directory.create(&trx, &missing, None, None).await,
        Err(DirectoryError::Version(_))
    ));
    assert!(matches!(
        directory.move_to(&trx, &existing, &missing).await,
        Err(DirectoryError::Version(_))
    ));
    assert!(matches!(
        directory.remove(&trx, &existing).await,
        Err(DirectoryError::Version(_))
    ));
}

async fn test_directory_rejects_occupied_raw_prefix(name: &str, suffix: &[u8]) {
    let db = common::database().await.expect("cannot open fdb");
    let test_root = Subspace::from(name);
    let content = test_root.subspace(&"content");
    let directory = DirectoryLayer::new(test_root.subspace(&"node"), content.clone(), false);
    let path = vec![String::from("occupied")];
    let value = b"existing application data";

    // Occupy every candidate in the initial allocator window so this does not
    // depend on which random candidate the allocator chooses.
    let keys: Vec<_> = (0..64_i64)
        .map(|candidate| {
            let mut key = content.pack(&candidate);
            key.extend_from_slice(suffix);
            key
        })
        .collect();
    let trx = db.create_trx().expect("cannot create txn");
    trx.clear_subspace_range(&test_root);
    for key in &keys {
        trx.set(key, value);
    }
    trx.commit()
        .await
        .expect("cannot populate occupied prefixes");

    let trx = db.create_trx().expect("cannot create txn");
    assert!(matches!(
        directory.create(&trx, &path, None, None).await,
        Err(DirectoryError::PrefixNotEmpty)
    ));
    drop(trx);

    let trx = db.create_trx().expect("cannot create txn");
    assert!(
        !directory
            .remove_if_exists(&trx, &path)
            .await
            .expect("cannot check rejected directory")
    );
    trx.commit().await.expect("cannot commit removal check");

    let trx = db.create_trx().expect("cannot create txn");
    for key in &keys {
        let stored = trx
            .get(key, false)
            .await
            .expect("cannot read occupied prefix")
            .expect("existing key was removed");
        assert_eq!(&*stored, value);
    }
}

async fn test_create_then_open_then_delete(
    db: &Database,
    directory: &DirectoryLayer,
    path: Vec<String>,
) -> FdbResult<()> {
    let trx = db.create_trx()?;

    eprintln!("creating {:?}", path);
    let create_output = directory.create(&trx, &path, None, None).await;
    assert!(
        create_output.is_ok(),
        "cannot create: {:?}",
        create_output.err().unwrap()
    );
    trx.commit().await.expect("cannot commit");
    let trx = db.create_trx()?;

    eprintln!("opening {:?}", path);
    let open_output = directory.open(&trx, &path, None).await;
    assert!(
        open_output.is_ok(),
        "cannot create: {:?}",
        open_output.err().unwrap()
    );

    assert_eq!(
        create_output.unwrap().bytes().unwrap(),
        open_output.unwrap().bytes().unwrap()
    );
    trx.commit().await.expect("cannot commit");

    // removing folder
    Ok(())
}
