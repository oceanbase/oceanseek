use super::*;

fn pin() -> Arc<Pin> {
    let id = Volume(rand::random());
    Arc::new(Pin::new(Guard::lock(id).unwrap(), View::legacy(id)))
}

impl Pin {
    fn pending(self: &Arc<Self>, mut query: Query) -> Option<(Vec<Reader>, Option<Dispatch>)> {
        let mut hits = Vec::new();
        let result = self.subscribe(&mut query, &mut hits);
        assert!(hits.is_empty());
        result
    }
}

fn small(ids: &[u64]) -> Query {
    Query::Small(ids.to_vec())
}

fn complete(job: Dispatch, ids: &[u64]) {
    let rows = ids
        .iter()
        .map(|&id| (id, Bytes::from(vec![id as u8])))
        .collect();
    drop(job.slot);
    job.send
        .send(Some(Ok(Arc::new(Fetched { rows, whole: true }))))
        .unwrap();
}

#[tokio::test]
async fn merge_ready_keys_then_only_submit_missing_keys() {
    let pin = pin();
    let a = small(&[1, 2, 3, 4]);
    let b = small(&[2, 3, 4, 5]);
    let c = small(&[3, 4, 5, 6]);
    let (first, start) = pin.pending(a.clone()).unwrap();
    let (second, another) = pin.pending(b.clone()).unwrap();
    let (third, more) = pin.pending(c.clone()).unwrap();
    assert!(another.is_none() && more.is_none());
    let job = start.unwrap();
    assert!(job.seal().0 == small(&[1, 2, 3, 4, 5, 6]));

    let late = small(&[7, 4, 3]);
    let (last, extra) = pin.pending(late.clone()).unwrap();
    let extra = extra.unwrap();
    assert!(extra.seal().0 == small(&[7]));
    complete(extra, &[7]);
    complete(job, &[5, 1, 4, 3, 6, 2]);
    assert!(pin.flights.0.lock().unwrap().active.is_empty());
    let mut buffers = vec![];
    for (readers, query) in [(first, a), (second, b), (third, c), (last, late)] {
        let mut rows = collect(readers, query.clone(), vec![]).await.unwrap();
        let Query::Small(mut ids) = query else {
            unreachable!()
        };
        rows.sort_by_key(|r| r.0);
        ids.sort_unstable();
        assert_eq!(rows.iter().map(|r| r.0).collect::<Vec<_>>(), ids);
        for (id, data) in rows {
            assert_eq!(data.as_ref(), [id as u8]);
            if id == 4 {
                buffers.push(data);
            }
        }
    }
    assert!(buffers.iter().all(|b| b.as_ptr() == buffers[0].as_ptr()));
}

#[tokio::test]
async fn cancelled_leader_does_not_own_the_query_or_deadline() {
    let pin = pin();
    let query = Query::Range(42, 10, 5);
    let (leader, start) = pin.pending(query.clone()).unwrap();
    let job = start.unwrap();
    let (other, duplicate) = pin.pending(query.clone()).unwrap();
    assert!(duplicate.is_none());
    assert!(
        timeout_at(Instant::now(), collect(leader, query.clone(), vec![]))
            .await
            .is_err()
    );
    assert!(!job.send.is_closed());
    complete(job, &[42]);
    assert_eq!(
        collect(other, query.clone(), vec![]).await.unwrap()[0].1[0],
        42
    );

    let (readers, start) = pin.pending(query.clone()).unwrap();
    let job = start.unwrap();
    drop(readers);
    job.send.closed().await;
    let (retry, next) = pin.pending(query.clone()).unwrap();
    drop(job);
    assert_eq!(pin.subscribers(), 1);
    let next = next.unwrap();
    next.send.send(Some(Err(Failure(Errno::EIO)))).unwrap();
    drop(next);
    assert!(matches!(
        collect(retry, query.clone(), vec![]).await,
        Err(Failure(Errno::EIO))
    ));
    assert!(pin.pending(query).unwrap().1.is_some());
}

#[test]
fn scope_range_and_budget_are_checked_before_admission() {
    let root = pin();
    let q = Query::Range(1, 0, 4096);
    let first = root.pending(q.clone()).unwrap();
    assert!(pin().pending(q.clone()).unwrap().1.is_some());
    for different in [
        small(&[1]),
        Query::Range(1, 1, 4096),
        Query::Range(1, 0, 4095),
    ] {
        assert!(root.pending(different).unwrap().1.is_some());
    }
    let held: Vec<_> = (1..MAX_WAITERS)
        .map(|_| root.pending(q.clone()).unwrap())
        .collect();
    assert!(root.pending(q.clone()).is_none());
    drop((first, held));
    let full = root.pending(Query::Range(1, 0, MAX_BYTES as u32)).unwrap();
    assert!(root.pending(q.clone()).is_none());
    drop(full);
    let many: Vec<_> = (1..=MAX_BATCHES)
        .map(|i| root.pending(Query::Range(i as u64, 0, 1)).unwrap())
        .collect();
    assert!(root.pending(q).is_none());
    drop(many);
    assert!(root.flights.0.lock().unwrap().active.is_empty());
}

#[tokio::test]
#[ignore = "requires a disposable MySQL-mode tenant"]
async fn last_reader_discards_a_partial_result_before_unpinning() -> anyhow::Result<()> {
    use mysql_async::{Opts, OptsBuilder, PoolConstraints, prelude::Queryable};
    let opts = Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?;
    let limits = opts
        .pool_opts()
        .clone()
        .with_constraints(PoolConstraints::new(1, 1).unwrap());
    let pool = Pool::new(OptsBuilder::from_opts(opts).pool_opts(limits));
    let pin = pin();
    let source = pin.guard.volume();
    let (reader, start) = pin.pending(small(&[1])).unwrap();
    let job = start.unwrap();
    drop(pin);
    let (header, reached) = tokio::sync::oneshot::channel();
    let fetch = job.fetch(pool.clone(), None, 0, async move |_, db, _, _| {
        let id = db.id();
        let _rows = db.exec_iter("SELECT ?", (42,)).await?;
        header.send(id).unwrap();
        std::future::pending().await
    });
    let cancel = async {
        let id = reached.await.unwrap();
        drop(reader);
        assert!(Guard::lock(source).is_err());
        id
    };
    let (result, id) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(fetch, cancel)
    })
    .await?;
    assert_eq!(result.unwrap_err().0, Errno::ECANCELED);
    drop(job);
    Guard::lock(source)?;
    let mut next = tokio::time::timeout(Duration::from_secs(10), pool.get_conn()).await??;
    assert_ne!(next.id(), id);
    assert_eq!(next.query_first::<u64, _>("SELECT 7").await?, Some(7));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable MySQL-mode tenant"]
async fn failed_batch_is_shared_once_and_never_cached() -> anyhow::Result<()> {
    use mysql_async::Opts;
    let pool = Pool::new(Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?);
    // No files table exists for this random volume. Exercise the actual
    // prepare failure twice, once per group of subscribers.
    let pin = pin();
    pin.flights.set_cache(4096);
    for expected in 1..=2 {
        let query = small(&[1, 2]);
        let (first, start) = pin.pending(query.clone()).unwrap();
        let (second, other) = pin.pending(query.clone()).unwrap();
        assert!(other.is_none());
        start.unwrap().run(pool.clone(), None, 0).await;
        for reader in [first, second] {
            assert_eq!(
                collect(reader, query.clone(), vec![]).await.unwrap_err().0,
                Errno::EIO
            );
        }
        assert_eq!(pin.checkouts.load(Ordering::Relaxed), expected);
        assert!(pin.flights.0.lock().unwrap().active.is_empty());
    }
    Ok(())
}

#[test]
fn partial_hits_join_only_missing_keys_and_never_cache_abandoned_results() {
    let pin = pin();
    pin.flights.set_cache(4096);
    let (reader, first) = pin.pending(small(&[1, 2])).unwrap();
    let mut first = first.unwrap();
    first.slot.completed = Some(Arc::new(Fetched {
        rows: vec![(1, Bytes::from_static(b"one"))],
        whole: true,
    }));
    drop(first);
    drop(reader);

    let mut query = small(&[1, 2, 3]);
    let mut hits = vec![];
    let (reader, job) = pin.subscribe(&mut query, &mut hits).unwrap();
    assert_eq!(hits, [(1, Bytes::from_static(b"one"))]);
    let mut job = job.unwrap();
    assert!(job.seal().0 == small(&[2, 3]));
    drop(reader);
    job.slot.completed = Some(Arc::new(Fetched {
        rows: vec![(2, Bytes::from_static(b"two"))],
        whole: true,
    }));
    drop(job);
    assert!(pin.pending(small(&[2])).unwrap().1.is_some());
    pin.flights.set_cache(0);
    assert!(pin.pending(small(&[1])).unwrap().1.is_some());
}
