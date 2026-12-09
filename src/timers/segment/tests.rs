use super::*;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::test_segment;
use color_eyre::eyre::{self as eyre, Result};
use futures::future;
use quickcheck::QuickCheck;
use tokio::runtime::Builder;

#[tokio::test]
async fn test_get_or_create_segment_new() -> Result<()> {
    let test_segment = test_segment("test-segment", 60_u32);
    let store = memory_store(test_segment.clone());

    let (segment, _) = get_or_create_segment(&store, SegmentVersion::V4)
        .await?
        .into_parts();
    assert_eq!(segment.id, test_segment.id);
    assert_eq!(segment.name, test_segment.name);
    assert_eq!(segment.slab_size, test_segment.slab_size);
    assert_eq!(segment.version, test_segment.version);

    let retrieved = store.get_segment().await?;
    let (retrieved, _) = retrieved
        .ok_or_else(|| eyre::eyre!("Expected segment to be stored"))?
        .into_parts();
    assert_eq!(retrieved.id, test_segment.id);
    assert_eq!(retrieved.name, test_segment.name);
    assert_eq!(retrieved.version, test_segment.version);
    Ok(())
}

/// Each bootstrap raises the stored version to its own, and never lowers it.
/// The returned segment carries the stored version, and a repeat bootstrap
/// keeps the identity and the slab watermark of the segment.
#[test]
fn prop_version_never_decreases() {
    fn property(runs: Vec<bool>) -> Result<bool> {
        Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(bootstraps(runs))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Vec<bool>) -> Result<bool>);
}

async fn bootstraps(runs: Vec<bool>) -> Result<()> {
    let created = test_segment("test-segment", 60_u32);
    let store = memory_store(created.clone());
    let mut highest = created.version;
    let mut watermark = None;
    for with_runs in runs {
        let version = if with_runs {
            SegmentVersion::V5
        } else {
            SegmentVersion::V4
        };
        highest = highest.max(version);
        let (segment, read) = get_or_create_segment(&store, version).await?.into_parts();
        eyre::ensure!(
            read == watermark,
            "watermark {read:?}, expected {watermark:?}"
        );
        if watermark.is_none() {
            watermark = Some(7);
            store.set_slab_watermark(watermark).await?;
        }
        let (stored, _) = store
            .get_segment()
            .await?
            .ok_or_else(|| eyre::eyre!("the bootstrap stored no segment"))?
            .into_parts();
        eyre::ensure!(
            stored.version == highest,
            "a {version:?} bootstrap stored {:?}, expected {highest:?}",
            stored.version
        );
        eyre::ensure!(segment.version == stored.version);
        eyre::ensure!(segment.id == created.id && segment.slab_size == created.slab_size);
    }
    Ok(())
}

#[tokio::test]
async fn test_get_or_create_segment_concurrent() -> Result<()> {
    let test_segment = test_segment("test-segment", 60_u32);
    let store = memory_store(test_segment.clone());

    let futures: Vec<_> = (0_i32..10_i32)
        .map(|_| {
            let store_clone = store.clone();
            async move { get_or_create_segment(&store_clone, SegmentVersion::V4).await }
        })
        .collect();

    let results: Vec<_> = future::join_all(futures).await;
    for result in results {
        let (segment, _) = result?.into_parts();
        assert_eq!(segment.id, test_segment.id);
        assert_eq!(segment.name, test_segment.name);
        assert_eq!(segment.slab_size, test_segment.slab_size);
    }

    let stored_segment = store.get_segment().await?;
    let (stored_segment, _) = stored_segment
        .ok_or_else(|| eyre::eyre!("Expected segment to be stored"))?
        .into_parts();
    assert_eq!(stored_segment.id, test_segment.id);
    Ok(())
}
