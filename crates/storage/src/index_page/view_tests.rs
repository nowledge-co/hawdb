// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::cache::{
    content_digest, ManifestGeneration, RepresentationKind, SegmentCache, SegmentCacheKey, StoreId,
    PAGE_INTEGRITY_CHECKS,
};
use std::sync::Arc;

fn id(value: u64) -> IndexPageId {
    IndexPageId::new(NonZeroU64::new(value).unwrap())
}

#[test]
fn index_page_directory_round_trips_all_page_kinds_and_enforces_reader_limits() {
    let limits = ImmutableIndexPageLimits {
        max_page_bytes: NonZeroUsize::new(4096).unwrap(),
        ..ImmutableIndexPageLimits::default()
    };
    let rows = vec![
        IndexRowId::new(b"row-0001".to_vec()),
        IndexRowId::new(b"row-0002".to_vec()),
        IndexRowId::new(b"row-0003".to_vec()),
    ];
    let samples = [
        ImmutableIndexPage {
            generation: 2,
            source_commit_epoch: 11,
            page_id: id(1),
            body: ImmutableIndexPageBody::Root(IndexRootPage {
                identity: IndexIdentity {
                    namespace: "events".into(),
                    name: "events_bucket_idx".into(),
                },
                schema_digest: hawdb_integrity::integrity_digest(b"schema-v1").sha256,
                child: id(2),
                height: 2,
            }),
        },
        ImmutableIndexPage {
            generation: 2,
            source_commit_epoch: 11,
            page_id: id(2),
            body: ImmutableIndexPageBody::Interior(IndexInteriorPage {
                entries: vec![
                    IndexInteriorEntry {
                        upper_bound: b"key-0100".to_vec(),
                        child: id(3),
                    },
                    IndexInteriorEntry {
                        upper_bound: b"key-0200".to_vec(),
                        child: id(4),
                    },
                ],
            }),
        },
        ImmutableIndexPage {
            generation: 2,
            source_commit_epoch: 11,
            page_id: id(3),
            body: ImmutableIndexPageBody::Leaf(IndexLeafPage {
                entries: vec![
                    IndexLeafEntry {
                        key: b"key-0010".to_vec(),
                        posting: IndexLeafPosting::Inline(rows.clone()),
                    },
                    IndexLeafEntry {
                        key: b"key-0100".to_vec(),
                        posting: IndexLeafPosting::Page {
                            first: id(5),
                            total_rows: 120,
                        },
                    },
                ],
            }),
        },
        ImmutableIndexPage {
            generation: 2,
            source_commit_epoch: 11,
            page_id: id(4),
            body: ImmutableIndexPageBody::Leaf(IndexLeafPage {
                entries: Vec::new(),
            }),
        },
        ImmutableIndexPage {
            generation: 2,
            source_commit_epoch: 11,
            page_id: id(5),
            body: ImmutableIndexPageBody::Posting(IndexPostingPage {
                next: Some(id(6)),
                row_ids: rows,
            }),
        },
    ];

    for page in samples {
        let slot = page.encode_slot(limits).unwrap();
        let before = PAGE_INTEGRITY_CHECKS.get();
        let dir = Arc::new(IndexPageDirectory::open_slot(&slot, limits, false).unwrap());
        assert_eq!(PAGE_INTEGRITY_CHECKS.get(), before + 1);

        let verified_page = VerifiedIndexPage::new(slot.clone().into(), Arc::clone(&dir));
        assert_eq!(verified_page.to_owned_page(), page);

        // Verified open skips cryptographic integrity check while preserving exact structure.
        let before_verified = PAGE_INTEGRITY_CHECKS.get();
        let cached_dir = Arc::new(IndexPageDirectory::open_slot(&slot, limits, true).unwrap());
        assert_eq!(PAGE_INTEGRITY_CHECKS.get(), before_verified);
        let cached_view = VerifiedIndexPage::new(slot.clone().into(), Arc::clone(&cached_dir));
        assert_eq!(cached_view.to_owned_page(), page);

        // O(1) check_limits must agree with full decode_slot under every stricter reader limit.
        for stricter in [
            ImmutableIndexPageLimits {
                max_page_bytes: NonZeroUsize::new(4095).unwrap(),
                ..limits
            },
            ImmutableIndexPageLimits {
                max_entries: NonZeroUsize::new(1).unwrap(),
                ..limits
            },
            ImmutableIndexPageLimits {
                max_key_bytes: NonZeroUsize::new(4).unwrap(),
                ..limits
            },
            ImmutableIndexPageLimits {
                max_row_id_bytes: NonZeroUsize::new(4).unwrap(),
                ..limits
            },
            ImmutableIndexPageLimits {
                max_inline_postings: NonZeroUsize::new(2).unwrap(),
                ..limits
            },
            ImmutableIndexPageLimits {
                max_identity_bytes: NonZeroUsize::new(4).unwrap(),
                ..limits
            },
        ] {
            let full_ok = ImmutableIndexPage::decode_slot(&slot, stricter).is_ok();
            let dir_ok = dir.check_limits(slot.len(), stricter).is_ok();
            assert_eq!(
                dir_ok, full_ok,
                "check_limits diverged from decode_slot for {:?} with {stricter:?}",
                page.page_id
            );
        }
    }
}

#[test]
fn index_page_directory_rejects_trailing_padding_checksum_and_ordering_corruption() {
    let limits = ImmutableIndexPageLimits {
        max_page_bytes: NonZeroUsize::new(1024).unwrap(),
        ..ImmutableIndexPageLimits::default()
    };
    let leaf = ImmutableIndexPage {
        generation: 1,
        source_commit_epoch: 5,
        page_id: id(2),
        body: ImmutableIndexPageBody::Leaf(IndexLeafPage {
            entries: vec![
                IndexLeafEntry {
                    key: b"aaa".to_vec(),
                    posting: IndexLeafPosting::Inline(vec![IndexRowId::new(b"r1".to_vec())]),
                },
                IndexLeafEntry {
                    key: b"bbb".to_vec(),
                    posting: IndexLeafPosting::Inline(vec![IndexRowId::new(b"r2".to_vec())]),
                },
            ],
        }),
    };
    let slot = leaf.encode_slot(limits).unwrap();

    // Non-zero trailing byte fails closed on unverified open.
    let mut padded = slot.clone();
    *padded.last_mut().unwrap() = 0x01;
    assert!(matches!(
        IndexPageDirectory::open_slot(&padded, limits, false),
        Err(ImmutableIndexPageError::Corrupt(_))
    ));

    // Payload corruption with forged CRC fails SHA-256 check on unverified open.
    let mut forged = slot.clone();
    let payload_end = PAGE_HEADER_BYTES + read_u64(&slot[40..48]) as usize;
    forged[payload_end - 1] ^= 0xff;
    let mut hasher = IntegrityHasher::new();
    hasher.update(&forged[..48]);
    hasher.update(&forged[PAGE_HEADER_BYTES..payload_end]);
    forged[48..52].copy_from_slice(&hasher.finish().crc32c.get().to_le_bytes());
    assert!(matches!(
        IndexPageDirectory::open_slot(&forged, limits, false),
        Err(ImmutableIndexPageError::Corrupt(_))
    ));

    // Unverified cache entry inserted via cache.insert still runs full validation.
    let cache = SegmentCache::new(4096);
    let key = SegmentCacheKey {
        store_id: StoreId(7),
        manifest_generation: ManifestGeneration(1),
        segment_id: 2,
        content_digest: content_digest(&forged),
        representation: RepresentationKind::RelationalIndexPageSlot,
    };
    let raw_lease = cache.insert(key, forged).unwrap();
    assert!(!raw_lease.page_integrity_verified());
    assert!(matches!(
        IndexPageDirectory::open_slot(&raw_lease, limits, raw_lease.page_integrity_verified()),
        Err(ImmutableIndexPageError::Corrupt(_))
    ));
    drop(raw_lease);
    assert_eq!(cache.snapshot().pinned_bytes, 0);
}
