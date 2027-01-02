// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{
    file_descriptors::{context_for_path, ProjectFileDescriptors},
    immutable_files::ImmutableFileBinding,
    immutable_object::{ImmutableObjectStore, ObjectKind, ObjectReference},
    relational::{
        overflow::publication::{
            tests::{encoded_input, unique_test_dir},
            RelationalOverflowPublicationConfig, RelationalOverflowPublisher,
        },
        RelationalScalarType,
    },
};
use std::fs;

#[test]
fn immutable_window_checks_each_neighbor_and_bounds_retention() {
    let dir = unique_test_dir("window");
    let config = RelationalOverflowPublicationConfig::default();
    let (inputs, mut refs): (Vec<_>, Vec<_>) = (b'a'..=b't')
        .map(|byte| encoded_input(RelationalScalarType::Text, &vec![byte; 4096]))
        .unzip();
    RelationalOverflowPublisher::new(config)
        .publish(&dir, 1, 10, None, inputs)
        .unwrap();
    let project = ProjectFileDescriptors::acquire_existing(&dir, 32).unwrap();
    let path = dir.join(relational_overflow_extent_file(1));
    let raw = fs::read(&path).unwrap();
    let mut objects = ImmutableObjectStore::open(dir.join("immutable")).unwrap();
    let reference = ObjectReference::for_bytes(ObjectKind::CheckpointArtifact, 1, &raw);
    objects.publish(reference, &raw).unwrap();
    fs::remove_file(&path).unwrap();
    project
        .immutable_handles
        .mount(
            &path,
            ImmutableFileBinding {
                reference,
                object_path: objects.object_path(reference),
            },
            &context_for_path(&path).unwrap(),
        )
        .unwrap();
    let reader = RelationalOverflowRootReader::open_latest(&dir, config)
        .unwrap()
        .unwrap();
    let descriptor = |r: &RelationalOverflowRef| reader.find_descriptor(r).unwrap().unwrap();
    refs.sort_by_key(|r| descriptor(r).physical_offset);
    let task = RuntimeTaskContext::default();
    let read =
        |i: usize, budget: &mut RelationalHydrationBudget, scratch: &mut OverflowReadScratch| {
            reader.hydrate_for_read(&refs[i], budget, &task, scratch)
        };
    let mut budget = RelationalHydrationBudget::default();
    let mut scratch = OverflowReadScratch::default();
    read(0, &mut budget, &mut scratch).unwrap();
    assert_eq!(
        scratch.window.bytes.len(),
        descriptor(&refs[0]).envelope_bytes as usize
    );
    read(1, &mut budget, &mut scratch).unwrap();
    let start = scratch.window.start;
    let pos = (descriptor(&refs[3]).physical_offset - start) as usize;
    scratch.window.bytes[pos] ^= 1;
    read(2, &mut budget, &mut scratch).unwrap();
    assert_eq!(scratch.window.start, start);
    let before = budget;
    assert!(matches!(
        read(3, &mut budget, &mut scratch),
        Err(Error::Corrupt(_))
    ));
    assert_eq!(budget, before);
    for i in 4..refs.len() {
        read(i, &mut budget, &mut scratch).unwrap();
    }
    assert_eq!(scratch.verified.len(), MAX_VALUES);
    assert_eq!(scratch.retained, MAX_BYTES);
    assert_eq!(scratch.verified.front().unwrap().0, descriptor(&refs[4]));
    for (i, reference) in refs.iter().enumerate().skip(4).take(2) {
        let len = descriptor(reference).envelope_bytes as usize;
        budget.max_memory_bytes = budget.memory_bytes + 4096 + len;
        read(i, &mut budget, &mut scratch).unwrap();
        assert_eq!(scratch.retained, 0);
        assert_eq!(scratch.window.bytes.len(), len);
    }
    drop(scratch);
    drop(reader);
    drop(project);
    drop(objects);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn contiguous_windows_request_each_byte_once_and_invalidate_on_failed_retry() {
    let dir = unique_test_dir("window-overlap");
    let config = RelationalOverflowPublicationConfig::default();
    let (input, reference) = encoded_input(RelationalScalarType::Text, &[b'a'; 4096]);
    RelationalOverflowPublisher::new(config)
        .publish(&dir, 1, 10, None, vec![input])
        .unwrap();
    let project = ProjectFileDescriptors::acquire_existing(&dir, 32).unwrap();
    let reader = RelationalOverflowRootReader::open_latest(&dir, config)
        .unwrap()
        .unwrap();
    let mut objects = ImmutableObjectStore::open(dir.join("immutable")).unwrap();
    let mut extent = reader.find_descriptor(&reference).unwrap().unwrap();
    for (generation, len) in [(2, 32_768usize), (3, 32_800), (4, 4_128)] {
        // Exercise the physical window independently of envelope compression.
        let raw: Vec<_> = (0..256 * len).map(|i| (i % 251) as u8).collect();
        let path = dir.join(relational_overflow_extent_file(generation));
        let object = ObjectReference::for_bytes(ObjectKind::CheckpointArtifact, 1, &raw);
        objects.publish(object, &raw).unwrap();
        project
            .immutable_handles
            .mount(
                &path,
                ImmutableFileBinding {
                    reference: object,
                    object_path: objects.object_path(object),
                },
                &context_for_path(&path).unwrap(),
            )
            .unwrap();
        extent.physical_generation = generation;
        extent.envelope_bytes = len as u64;
        let mut window = Window::default();
        let next = std::cell::Cell::new(0);
        for offset in (0..raw.len()).step_by(len) {
            extent.physical_offset = offset as u64;
            let count = |pos: u64, size: usize| {
                assert_eq!(pos, next.get());
                next.set(pos + size as u64);
            };
            let bytes = window
                .read_with(
                    &reader,
                    &extent,
                    MAX_BYTES,
                    |file, buf, pos| {
                        count(pos, buf.len());
                        crate::io::read_native_at_once(file, buf, pos)
                    },
                    |file, buf, pos| {
                        count(pos, buf.len());
                        crate::io::read_exact_at(file, buf, pos)
                    },
                )
                .unwrap();
            assert_eq!(bytes, &raw[offset..offset + len]);
        }
        assert_eq!(next.get(), raw.len() as u64);
        if len == 32_800 {
            window = Window::default();
            for offset in [0, len] {
                extent.physical_offset = offset as u64;
                window.read(&reader, &extent, MAX_BYTES).unwrap();
            }
            extent.physical_offset = (2 * len) as u64;
            let missing = (len + MAX_BYTES) as u64;
            assert!(window
                .read_with(
                    &reader,
                    &extent,
                    MAX_BYTES,
                    |_, buf, pos| {
                        assert_eq!(pos, missing);
                        buf[0] = 0;
                        Ok(1)
                    },
                    |_, buf, pos| {
                        assert_eq!((pos, buf.len()), (missing, 64));
                        Err(std::io::Error::other("failed suffix"))
                    }
                )
                .is_err());
            assert!(window.artifact.is_none());
            assert_eq!(
                window.read(&reader, &extent, MAX_BYTES).unwrap(),
                &raw[2 * len..3 * len]
            );
        }
    }
    drop(reader);
    drop(project);
    drop(objects);
    fs::remove_dir_all(dir).unwrap();
}
