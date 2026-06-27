//! Local JSONL store for memory entries.
//!
//! Doubles as **(1)** a crash-safe write-ahead buffer for cloud sync and **(2)** a local
//! mirror/cache of everything ever saved, so offline recall has real data to search —
//! not an empty outbox. Entries are kept after a successful cloud flush (flagged
//! `synced`), bounded by `SYNAPZ_CACHE_MAX` (default 5000). Pending (un-synced) entries
//! are never evicted — they aren't durable in the cloud yet.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};

/// Default mirror cap; override with `SYNAPZ_CACHE_MAX`.
const DEFAULT_CACHE_MAX: usize = 5000;

fn cache_max() -> usize {
    std::env::var("SYNAPZ_CACHE_MAX")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_CACHE_MAX)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueEntry {
    pub speaker: String,
    pub text: String,
    pub context: Option<String>,
    pub timestamp: String,
    /// True once successfully pushed to the cloud. Un-synced entries are pending sync and
    /// are never evicted by the cache bound. Defaults false so pre-mirror files still load.
    #[serde(default)]
    pub synced: bool,
}

/// Manages a local JSONL file: write-ahead buffer + offline mirror.
pub struct MemoryQueue {
    queue_path: PathBuf,
}

impl MemoryQueue {
    pub fn new(config_path: &str) -> Result<Self> {
        // Queue file lives next to the config's parent (data/) → memory/memory_queue.jsonl
        let config_dir = Path::new(config_path).parent().unwrap_or(Path::new("."));
        let project_root = config_dir.parent().unwrap_or(Path::new("."));
        let queue_path = project_root.join("memory").join("memory_queue.jsonl");
        Ok(Self { queue_path })
    }

    /// Add an entry (un-synced).
    ///
    /// Crash-safe: the line is written **and `fsync`'d** before returning, so a power
    /// loss or process kill right after `enqueue` cannot lose the entry to OS buffering.
    /// Returns `Ok(false)` (skipped) if an identical (speaker, text, context) entry
    /// already exists in the mirror — cheap idempotency.
    pub fn enqueue(&self, text: &str, speaker: &str, context: Option<&str>) -> Result<bool> {
        // Dedup against the whole mirror (synced + pending) so re-saving a known memory
        // is a no-op. O(n) over a bounded file — fine.
        if self.contains(text, speaker, context)? {
            return Ok(false);
        }

        let entry = QueueEntry {
            speaker: speaker.to_string(),
            text: text.to_string(),
            context: context.map(|s| s.to_string()),
            timestamp: chrono::Utc::now().to_rfc3339(),
            synced: false,
        };

        if let Some(dir) = self.queue_path.parent() {
            fs::create_dir_all(dir)?; // đảm bảo thư mục memory/ tồn tại
        }
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.queue_path)?;

        let line = serde_json::to_string(&entry)?;
        writeln!(file, "{line}")?;
        file.sync_all()?; // fsync: durably on disk before we return (true crash-safety)
        Ok(true)
    }

    /// True if any entry (synced or pending) with the same (speaker, text, context) exists.
    fn contains(&self, text: &str, speaker: &str, context: Option<&str>) -> Result<bool> {
        if !self.queue_path.exists() {
            return Ok(false);
        }
        let ctx = context.map(|s| s.to_string());
        Ok(self.peek_all()?.iter().any(|e| {
            e.text == text && e.speaker == speaker && e.context == ctx
        }))
    }

    /// Process all pending entries, returning those that failed.
    pub fn drain(&self) -> Result<Vec<QueueEntry>> {
        if !self.queue_path.exists() {
            return Ok(vec![]);
        }

        let file = fs::File::open(&self.queue_path)?;
        let reader = std::io::BufReader::new(file);
        let mut entries = Vec::new();

        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<QueueEntry>(&line) {
                Ok(entry) => entries.push(entry),
                Err(e) => eprintln!("⚠️ Bad queue line: {e}"),
            }
        }

        // Clear the file
        if !entries.is_empty() {
            fs::remove_file(&self.queue_path)?;
        }

        Ok(entries)
    }

    /// Number of pending entries.
    pub fn pending_count(&self) -> usize {
        if !self.queue_path.exists() {
            return 0;
        }
        fs::read_to_string(&self.queue_path)
            .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count())
            .unwrap_or(0)
    }

    /// Đọc TẤT CẢ entry mà KHÔNG xoá file (an toàn: chỉ xoá/ghi đè sau khi đã xử lý cloud).
    pub fn peek_all(&self) -> Result<Vec<QueueEntry>> {
        if !self.queue_path.exists() {
            return Ok(vec![]);
        }
        let file = fs::File::open(&self.queue_path)?;
        let reader = std::io::BufReader::new(file);
        let mut entries = Vec::new();
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<QueueEntry>(&line) {
                Ok(entry) => entries.push(entry),
                Err(e) => eprintln!("⚠️ Bad queue line: {e}"),
            }
        }
        Ok(entries)
    }

    /// Ghi đè queue bằng danh sách entry còn lại (vd các entry đẩy cloud thất bại).
    /// Rỗng → xoá file. Chỉ gọi SAU khi đã xử lý cloud xong (crash-safe).
    pub fn replace_all(&self, entries: &[QueueEntry]) -> Result<()> {
        if entries.is_empty() {
            if self.queue_path.exists() {
                fs::remove_file(&self.queue_path)?;
            }
            return Ok(());
        }
        if let Some(dir) = self.queue_path.parent() {
            fs::create_dir_all(dir).ok();
        }
        let mut file = fs::File::create(&self.queue_path)?; // truncate + tạo mới
        for e in entries {
            writeln!(file, "{}", serde_json::to_string(e)?)?;
        }
        file.sync_all()?; // fsync: durable before returning (crash-safe rewrite)
        Ok(())
    }

    /// Entries not yet pushed to the cloud — what `flush` should send.
    pub fn peek_pending(&self) -> Result<Vec<QueueEntry>> {
        Ok(self.peek_all()?.into_iter().filter(|e| !e.synced).collect())
    }

    /// Count of un-synced (pending) entries.
    pub fn pending_unsynced(&self) -> usize {
        self.peek_all().map(|v| v.iter().filter(|e| !e.synced).count()).unwrap_or(0)
    }

    /// Mark all currently-pending entries as synced (call after a successful cloud push),
    /// keeping them in the local mirror for offline recall instead of deleting them.
    /// Then enforce the cache bound: evict oldest **synced** entries past `SYNAPZ_CACHE_MAX`.
    /// Pending entries are never evicted — they aren't durable in the cloud yet.
    pub fn mark_synced(&self) -> Result<()> {
        let mut all = self.peek_all()?;
        if all.is_empty() {
            return Ok(());
        }
        for e in all.iter_mut() {
            e.synced = true;
        }
        self.enforce_bound(&mut all);
        self.rewrite(&all)
    }

    /// Drop oldest synced entries until total ≤ cache_max. File order is append/oldest-first,
    /// so we evict synced entries from the front. Pending entries are retained regardless.
    fn enforce_bound(&self, all: &mut Vec<QueueEntry>) {
        let max = cache_max();
        if all.len() <= max {
            return;
        }
        let mut to_drop = all.len() - max;
        all.retain(|e| {
            if to_drop > 0 && e.synced {
                to_drop -= 1;
                false
            } else {
                true
            }
        });
    }

    /// Atomically rewrite the whole file (fsync'd). Empty → remove file.
    fn rewrite(&self, entries: &[QueueEntry]) -> Result<()> {
        self.replace_all(entries)
    }

    /// Local-only ranked read of pending entries → degraded recall when the cloud
    /// backend is unavailable. Scores each entry by query-token overlap (case-insensitive),
    /// with a bonus for a full-substring hit, breaking ties by recency (newest first).
    /// Empty query returns all, newest-first. Capped at `limit`. Zero-score entries are
    /// dropped when the query is non-empty.
    pub fn search_local(&self, query: &str, limit: usize) -> Result<Vec<QueueEntry>> {
        let mut entries = self.peek_all()?;
        entries.reverse(); // append-order file → newest first

        let q = query.to_lowercase();
        if q.trim().is_empty() {
            entries.truncate(limit);
            return Ok(entries);
        }

        let terms: Vec<&str> = q.split_whitespace().collect();
        // (recency rank = original index; smaller = newer) used as tiebreak.
        let mut scored: Vec<(i64, usize, QueueEntry)> = entries
            .into_iter()
            .enumerate()
            .filter_map(|(rank, e)| {
                let text = e.text.to_lowercase();
                let overlap = terms.iter().filter(|t| text.contains(**t)).count() as i64;
                let substring_bonus = if text.contains(&q) { 5 } else { 0 };
                let score = overlap + substring_bonus;
                (score > 0).then_some((score, rank, e))
            })
            .collect();

        // Higher score first; tie → smaller rank (newer) first.
        scored.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        Ok(scored.into_iter().take(limit).map(|(_, _, e)| e).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Queue path = <parent of config_dir>/memory/memory_queue.jsonl. Dùng tmp để cô lập.
    fn temp_queue(dir: &std::path::Path) -> MemoryQueue {
        // config_path giả: <dir>/data/cfg.json → queue ở <dir>/memory/memory_queue.jsonl
        let cfg = dir.join("data").join("cfg.json");
        MemoryQueue::new(cfg.to_str().unwrap()).unwrap()
    }

    #[test]
    fn enqueue_then_peek_does_not_delete() {
        let tmp = std::env::temp_dir().join(format!("synapz_q_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let q = temp_queue(&tmp);
        q.enqueue("hello", "Bố", Some("ctx")).unwrap();
        q.enqueue("world", "kiro", None).unwrap();
        // peek đọc cả 2 nhưng KHÔNG xoá → đọc lại vẫn còn (crash-safe).
        assert_eq!(q.peek_all().unwrap().len(), 2);
        assert_eq!(q.peek_all().unwrap().len(), 2);
        assert_eq!(q.pending_count(), 2);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn search_local_filters_and_orders_newest_first() {
        let tmp = std::env::temp_dir().join(format!("synapz_q3_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let q = temp_queue(&tmp);
        q.enqueue("alpha record", "x", None).unwrap();
        q.enqueue("beta record", "y", None).unwrap();
        q.enqueue("gamma alpha", "z", None).unwrap();
        // empty query = all, newest first
        let all = q.search_local("", 10).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].text, "gamma alpha");
        // keyword filter, case-insensitive
        let hits = q.search_local("ALPHA", 10).unwrap();
        assert_eq!(hits.len(), 2);
        // limit respected
        assert_eq!(q.search_local("", 1).unwrap().len(), 1);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn replace_all_keeps_only_failed() {
        let tmp = std::env::temp_dir().join(format!("synapz_q2_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let q = temp_queue(&tmp);
        q.enqueue("a", "x", None).unwrap();
        q.enqueue("b", "y", None).unwrap();
        let all = q.peek_all().unwrap();
        // giả lập "b" đẩy lỗi → giữ lại mình nó.
        let failed: Vec<QueueEntry> = all.into_iter().filter(|e| e.text == "b").collect();
        q.replace_all(&failed).unwrap();
        let left = q.peek_all().unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].text, "b");
        // replace_all rỗng → xoá sạch.
        q.replace_all(&[]).unwrap();
        assert_eq!(q.pending_count(), 0);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn enqueue_dedups_identical_pending() {
        let tmp = std::env::temp_dir().join(format!("synapz_q4_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let q = temp_queue(&tmp);
        assert!(q.enqueue("same", "a", Some("c")).unwrap()); // inserted
        assert!(!q.enqueue("same", "a", Some("c")).unwrap()); // duplicate → skipped
        assert!(q.enqueue("same", "a", None).unwrap()); // different context → inserted
        assert!(q.enqueue("same", "b", Some("c")).unwrap()); // different speaker → inserted
        assert_eq!(q.pending_count(), 3);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn search_local_ranks_by_overlap_then_recency() {
        let tmp = std::env::temp_dir().join(format!("synapz_q5_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let q = temp_queue(&tmp);
        q.enqueue("rust async runtime", "x", None).unwrap();
        q.enqueue("rust memory model", "y", None).unwrap();
        q.enqueue("python gil notes", "z", None).unwrap();
        // "rust memory" → row2 has both tokens (score 2), row1 has one (score 1),
        // row3 has none (dropped). Highest overlap ranks first.
        let hits = q.search_local("rust memory", 10).unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].text, "rust memory model");
        assert_eq!(hits[1].text, "rust async runtime");
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn mark_synced_keeps_mirror_and_clears_pending() {
        let tmp = std::env::temp_dir().join(format!("synapz_q6_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let q = temp_queue(&tmp);
        q.enqueue("first", "a", None).unwrap();
        q.enqueue("second", "b", None).unwrap();
        assert_eq!(q.pending_unsynced(), 2);

        // Simulate a successful cloud flush.
        q.mark_synced().unwrap();
        // Mirror retained (offline recall still works) but nothing is pending now.
        assert_eq!(q.peek_all().unwrap().len(), 2);
        assert_eq!(q.pending_unsynced(), 0);
        assert!(q.peek_pending().unwrap().is_empty());
        // Offline recall finds synced memories — the whole point of the mirror.
        assert_eq!(q.search_local("second", 5).unwrap().len(), 1);

        // A new save after sync is pending again, dedup still spans the mirror.
        assert!(q.enqueue("third", "c", None).unwrap());
        assert!(!q.enqueue("first", "a", None).unwrap()); // already in mirror
        assert_eq!(q.pending_unsynced(), 1);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn cache_bound_evicts_oldest_synced_only() {
        let tmp = std::env::temp_dir().join(format!("synapz_q7_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        // SAFETY: single-threaded test; set bound to 2.
        unsafe { std::env::set_var("SYNAPZ_CACHE_MAX", "2") };
        let q = temp_queue(&tmp);
        q.enqueue("m1", "a", None).unwrap();
        q.enqueue("m2", "a", None).unwrap();
        q.enqueue("m3", "a", None).unwrap();
        q.mark_synced().unwrap(); // 3 synced, bound 2 → drop oldest synced (m1)
        let left = q.peek_all().unwrap();
        assert_eq!(left.len(), 2);
        assert_eq!(left[0].text, "m2"); // m1 evicted
        assert_eq!(left[1].text, "m3");
        unsafe { std::env::remove_var("SYNAPZ_CACHE_MAX") };
        let _ = fs::remove_dir_all(&tmp);
    }
}
