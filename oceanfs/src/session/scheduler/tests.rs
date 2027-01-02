use super::*;
use mysql_async::Opts;
use std::{future::poll_fn, task::Poll};

fn runtime(connections: usize, local: usize) -> WorkspaceRuntime {
    WorkspaceRuntime::new(
        Pool::new(Opts::default()),
        Capacity {
            requests: 6,
            connections,
            bytes: 128 << 10,
        },
        Capacity {
            requests: 4,
            connections: local,
            bytes: 96 << 10,
        },
    )
    .unwrap()
}

fn lane(runtime: &WorkspaceRuntime, id: u8) -> Lane {
    Lane::new(&runtime.scheduler, Volume([id; 16]))
}

async fn pending<F: Future>(mut future: std::pin::Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await
}

fn empty(rt: &WorkspaceRuntime) {
    let state = rt.scheduler.state.lock().unwrap();
    assert_eq!(state.usage.running, 0);
    assert_eq!(state.usage.bytes, 0);
    assert!(state.queues.is_empty() && state.ready.is_empty());
}

#[tokio::test]
async fn one_turn_per_ready_workspace_and_fifo_within_it() {
    let rt = runtime(1, 1);
    let (a, b) = (lane(&rt, 1), lane(&rt, 2));
    let first = turn(Some(&a), 0).await.unwrap();
    let mut next = Box::pin(turn(Some(&a), 1));
    let mut scan = Box::pin(turn(Some(&a), 1));
    let mut point = Box::pin(turn(Some(&b), 1));
    pending(next.as_mut()).await;
    pending(scan.as_mut()).await;
    pending(point.as_mut()).await;
    drop(first);
    let second = next.await.unwrap();
    pending(scan.as_mut()).await;
    drop(second);
    let third = point.await.unwrap();
    pending(scan.as_mut()).await;
    drop(third);
    drop(scan.await.unwrap());
    empty(&rt);
}

#[tokio::test]
async fn cancellation_before_and_after_grant_releases_all_resources() {
    let rt = runtime(2, 1);
    let (a, b, c) = (lane(&rt, 1), lane(&rt, 2), lane(&rt, 3));
    let active = turn(Some(&a), 96 << 10).await.unwrap();
    let mut same = Box::pin(turn(Some(&a), 1));
    pending(same.as_mut()).await;
    let mut big = Box::pin(turn(Some(&b), 64 << 10));
    pending(big.as_mut()).await;
    let mut small = Box::pin(turn(Some(&c), 1024));
    pending(small.as_mut()).await;
    drop(big);
    let granted = small.await.unwrap();
    drop(active);
    drop(same); // cancelled after wake, before the owner polls again
    drop(granted);
    empty(&rt);
    assert!(matches!(
        turn(Some(&a), 97 << 10).await,
        Err(Failure(Errno::EFBIG))
    ));
    empty(&rt);
}

#[tokio::test]
async fn admission_bounds_a_hot_workspace_without_charging_subscribers_io() {
    let rt = runtime(2, 1);
    let (a, b) = (lane(&rt, 1), lane(&rt, 2));
    let readers: Vec<_> = (0..4).map(|_| a.enter().unwrap()).collect();
    assert!(matches!(a.enter(), Err(Failure(Errno::EAGAIN))));
    let rest = [b.enter().unwrap(), b.enter().unwrap()];
    assert!(matches!(b.enter(), Err(Failure(Errno::EAGAIN))));
    empty(&rt);
    drop((readers, rest));
    assert_eq!(rt.scheduler.requests.available_permits(), 6);
}

mod mixed;
