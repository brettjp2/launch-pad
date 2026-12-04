//! Under a stderr flood, the callback queue must stay bounded.
//!
//! Reproduces the cosmic-session OOM amplifier: a child that prints many
//! short stderr lines faster than the callback worker can process them must
//! not grow an unbounded queue of futures in the supervisor.

use launch_pad::{process::Process, ProcessManager};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn flood_helper_path() -> PathBuf {
    // Built by this integration test's companion crate when present; otherwise
    // use a tiny shell one-liner via /bin/sh.
    PathBuf::from("/bin/sh")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stderr_flood_does_not_enqueue_unbounded() {
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_cb = seen.clone();

    let pm = ProcessManager::new().await;
    // Slow callback: journal-like delay so the producer outruns the worker.
    let key = pm
        .start(
            Process::new()
                .with_executable(flood_helper_path().display().to_string())
                .with_args([
                    "-c".to_string(),
                    // ~50k short lines, no sleep — fills pipes quickly
                    "i=0; while [ $i -lt 50000 ]; do echo \"Protocol error 2 on object wl_shm_pool@19\" >&2; i=$((i+1)); done".to_string(),
                ])
                .with_on_stderr(move |_, _, _line| {
                    let seen_cb = seen_cb.clone();
                    async move {
                        seen_cb.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_micros(200)).await;
                    }
                }),
        )
        .await
        .expect("start flood child");

    // Wait until the child exits (flood finished) and the worker drains what it kept.
    tokio::time::sleep(Duration::from_secs(8)).await;
    let _ = pm.stop_process(key).await;

    // Give the worker a moment to finish queued callbacks.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let n = seen.load(Ordering::Relaxed);
    // Cap is 1024; with a slow callback we must see far fewer than 50k delivered.
    // Allow some slack above the queue cap for races while draining.
    assert!(
        n < 5000,
        "expected stderr callbacks to stay near the bounded queue (got {n}; flood was 50000)"
    );
    assert!(n > 0, "expected at least some stderr callbacks to run");
}
