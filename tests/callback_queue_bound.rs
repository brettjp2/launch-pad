//! Under a stderr flood, the callback queue must stay bounded.
//!
//! A child that prints stderr lines faster than the callback worker runs them
//! must not make the supervisor hold an unbounded number of pending callback
//! futures. Each pending future holds a clone of `live`, so
//! `Arc::strong_count(&live) - 2` is the number of futures queued or running.
//! The first callback blocks on a gate, so the worker drains nothing while
//! the child floods; the count can't depend on timing.

use launch_pad::{ProcessManager, process::Process};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

const LINES: usize = 20_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stderr_flood_does_not_enqueue_unbounded() {
    let live = Arc::new(());
    let gate = Arc::new(Notify::new());

    let pm = ProcessManager::new().await;
    let (live_cb, gate_cb) = (live.clone(), gate.clone());
    let key = pm
        .start(
            Process::new()
                .with_executable("/bin/sh")
                .with_args([
                    "-c".to_string(),
                    format!(
                        "i=0; while [ $i -lt {LINES} ]; do echo 'Protocol error 2 on object wl_shm_pool@19' >&2; i=$((i+1)); done; sleep 30"
                    ),
                ])
                .with_on_stderr(move |_, _, _line| {
                    let token = live_cb.clone();
                    let gate = gate_cb.clone();
                    async move {
                        gate.notified().await;
                        drop(token);
                    }
                }),
        )
        .await
        .expect("start flood child");

    // Wait until the supervisor has read the whole flood (the child then sleeps).
    let mut peak = 0;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        // Minus `live` itself and the clone the on_stderr closure keeps.
        peak = peak.max(Arc::strong_count(&live) - 2);
    }

    gate.notify_waiters();
    let _ = pm.stop_process(key).await;

    // Capacity 1024 queued + 1 running in the worker.
    assert!(
        peak <= 1025,
        "pending stderr callbacks grew to {peak} for a {LINES}-line flood; the queue is not bounded"
    );
    assert!(peak > 0, "expected stderr callbacks to be queued");
}
