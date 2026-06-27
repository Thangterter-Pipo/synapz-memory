//! Micro-benchmark for the local write-ahead hot path (no cloud, no network).
//!
//! Run with: `cargo run --release --example bench`
//!
//! Measures the operations that run on every `save()` regardless of backend:
//! fsync'd enqueue (durability), dedup scan, and ranked local recall. These are the
//! numbers that matter when the cloud is slow/down — the queue is your latency floor.

use std::time::Instant;
use synapz_memory::MemoryQueue;

fn main() -> anyhow::Result<()> {
    let dir = std::env::temp_dir().join(format!("synapz_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("memory_queue.jsonl");
    let q = MemoryQueue::new(path.to_str().unwrap())?;

    const N: usize = 1_000;

    // 1. fsync'd, deduped enqueue throughput. Dominated by fsync (durable disk write) —
    // this is the price of crash-safety. Memory workloads save a handful of times per
    // minute, so per-op fsync latency is invisible in practice.
    let t = Instant::now();
    for i in 0..N {
        q.enqueue(&format!("memory entry number {i} about rust async"), "bench", Some("perf"))?;
    }
    let enq = t.elapsed();
    println!(
        "enqueue (fsync+dedup): {N} ops in {:?}  →  {:.0} µs/op  [fsync-bound]",
        enq,
        enq.as_micros() as f64 / N as f64
    );

    // 2. Ranked local recall over the full queue.
    let t = Instant::now();
    let hits = q.search_local("rust async", 10)?;
    println!(
        "search_local over {N} entries: {:?}  ({} hits, top: {:?})",
        t.elapsed(),
        hits.len(),
        hits.first().map(|h| &h.text)
    );

    // 3. Dedup rejection (worst case: scan full queue, reject).
    let t = Instant::now();
    let inserted = q.enqueue("memory entry number 0 about rust async", "bench", Some("perf"))?;
    println!("dedup reject scan over {N}: {:?}  (inserted={inserted})", t.elapsed());

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
