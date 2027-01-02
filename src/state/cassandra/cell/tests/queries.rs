//! Query reads share the partition cache with ingestion.

use super::*;
use crate::state::cell::{Presence, Values};
use crate::state::fjall::CacheRead;
use crate::state::store::CellRead;
use crate::state::tests::support::{batch_of, evidence, listed};
use crate::state_reader::CommittedCellSource;
use std::future::ready;

/// Query fills share the committed cache. A late fill cannot undo a write.
#[test]
fn query_fills_follow_commits() {
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(ModelProperty(|input| {
            TEST_RUNTIME.block_on(query_fill(input))
        }));
}

async fn query_fill((x, old, delete, commit): (u8, Option<u8>, bool, bool)) -> Result<bool> {
    let store = fixture().await?.bottom_store();
    let c = collection("queries")?;
    let key = cell_in(0, x);
    let other = cell_in(0, !x);
    let old = old.map(bytes);
    store
        .write_resolved(&c, &[(key.clone(), old.clone())], &[])
        .await?;
    let cache = test_db::cache("queries")?;
    let cached = Cached::new(cache.clone(), store).with_queries();
    let reader = cached.query_cells();
    let id = c.id();
    let read = || CommittedCellSource::<Values>::load(&reader, id, key.as_ref());
    let active = cached.stripes.write(id).await;
    assert_eq!(read().await?, old);
    assert_eq!(cached.stored_expiry(id, &key).await?, None);
    drop(active);
    assert_eq!(read().await?, old);
    assert_eq!(cached.stored_expiry(id, &key).await?, Some(0));

    let probe = || cached.stripes.probe(id).ok_or_else(|| eyre!("idle stripe"));
    let batch = batch_of([x, !x, x])?;
    let hits =
        CommittedCellSource::<Presence>::load_many(&reader, id, key.section, &batch.as_ref())
            .await?;
    let present = old.as_ref().map(|_| ());
    assert_eq!(&*hits, &[present, None, present]);
    assert_eq!(cached.stored_expiry(id, &other).await?, Some(0));

    let delayed = probe()?;
    let next = (!delete).then(|| bytes(x));
    cached
        .write_resolved(
            &c,
            &[(key.clone(), next.clone()), (other.clone(), Some(bytes(x)))],
            &[],
        )
        .await?;
    cache
        .put_batch::<Values>(id, [(key.as_ref(), Committed::new(old), 0)], Some(delayed))
        .await?;
    assert_eq!(read().await?, next);

    let proposed = Some(bytes(!x));
    let writes = [(
        key.clone(),
        ProvisionalWrite::new(proposed.clone(), Committed::new(next.clone()), event(1)),
    )];
    let clear = SectionClear::frozen(key.section, &writes);
    let marker = EventMarker::frozen(event(1), &writes, vec![clear], &evidence([].into(), None));
    let delayed = probe()?;
    cached
        .write_provisional(&c, listed(&marker, &writes)?)
        .await?;
    if commit {
        // A batch must see both previous values until the section delete.
        let promote = cached.commit_provisional(&c, &marker, &writes);
        tokio::pin!(promote);
        cache.faults().pause_at_delete(promote.as_mut()).await;
        let values =
            CommittedCellSource::<Values>::load_many(&reader, id, key.section, &batch.as_ref())
                .await?;
        assert_eq!(&*values, &[next.clone(), Some(bytes(x)), next.clone()]);
        if delete {
            cache
                .faults()
                .fail_deletes()
                .store(u64::MAX, Ordering::Relaxed);
        }
        promote.await?;
        if delete {
            assert!(cache.is_disabled());
            let held = cache.get::<Values>(id, key.as_ref()).await?;
            assert!(matches!(held, CacheRead::Hit((value, _)) if value.get().is_none()));
        }
    } else {
        cache.delete_batch(id, [key.as_ref()]).await?;
        assert_eq!(read().await?, next);
        assert_eq!(cached.stored_expiry(id, &key).await?, None);
        cached.abort_provisional(&c, &writes).await?;
    }
    cache
        .put_batch::<Values>(
            id,
            [(other.as_ref(), Committed::new(Some(bytes(x))), 0)],
            Some(delayed),
        )
        .await?;
    let expected = if commit { proposed } else { next };
    let survivor = (!commit).then(|| bytes(x));
    assert_eq!(
        CommittedCellSource::<Values>::load(&reader, id, other.as_ref()).await?,
        survivor
    );
    let values =
        CommittedCellSource::<Values>::load_many(&reader, id, key.section, &batch.as_ref()).await?;
    Ok(*values == [expected.clone(), survivor, expected])
}

/// A timed-out direct write can reach Cassandra after ingestion caches an
/// earlier value. A query must bypass that entry until reassignment.
#[tokio::test]
async fn uncertain_queries_bypass_stale_entries() -> Result<()> {
    let store = fixture().await?.bottom_store();
    let collection = collection("uncertain")?;
    let id = collection.id();
    let cell = cell_in(0, 1);
    let cache = test_db::cache("uncertain")?;
    let cached = Cached::new(cache.clone(), store.clone()).with_queries();
    let reader = cached.query_cells();
    let mut guard = cached
        .stripes
        .write(id)
        .await
        .ok_or_else(|| eyre!("missing stripe"))?;
    assert!(guard.confirm(ready(Err::<(), _>(()))).await.is_err());
    drop(guard);
    assert!(cached.stripes.probe(id).is_none());
    assert!(cached.stripes.uncertain(id));

    let old = Some(bytes(1));
    store
        .write_resolved(&collection, &[(cell.clone(), old.clone())], &[])
        .await?;
    CellRead::<Values>::read(&cached, id, cell.as_ref()).await?;
    assert!(matches!(
        cache.get::<Values>(id, cell.as_ref()).await?,
        CacheRead::Hit((value, _)) if value.get() == old.as_ref()
    ));

    let new = Some(bytes(2));
    store
        .write_resolved(&collection, &[(cell.clone(), new.clone())], &[])
        .await?;

    let point = CommittedCellSource::<Values>::load(&reader, id, cell.as_ref()).await?;
    assert_eq!(point, new);
    let batch = batch_of([1, 1])?;
    let values =
        CommittedCellSource::<Values>::load_many(&reader, id, cell.section, &batch.as_ref())
            .await?;
    assert_eq!(&*values, &[new.clone(), new]);
    Ok(())
}
