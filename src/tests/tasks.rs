use std::time::Duration;

use crate::tasks::TaskTracker;

#[tokio::test]
async fn wait_idle_returns_when_nothing_is_tracked() {
    let tracker = TaskTracker::new();
    tokio::time::timeout(Duration::from_secs(1), tracker.wait_idle())
        .await
        .expect("idle tracker should not block");
}

#[tokio::test]
async fn wait_idle_blocks_until_tracked_tasks_finish() {
    let tracker = TaskTracker::new();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tracker.spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = tx.send(());
    });
    tokio::time::timeout(Duration::from_secs(1), tracker.wait_idle())
        .await
        .expect("finished tasks should unblock the tracker");
    rx.await.expect("task should have run to completion");
}

#[tokio::test]
async fn shutdown_cancels_tracked_tasks_before_exit() {
    let tracker = TaskTracker::new();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tracker.spawn(async move {
        let _tx = tx;
        std::future::pending::<()>().await;
    });
    tracker.initiate_shutdown();
    tokio::time::timeout(Duration::from_secs(1), tracker.wait_idle())
        .await
        .expect("shutdown should release cancelled tasks");
    assert!(rx.await.is_err(), "task must not run past shutdown");
}
