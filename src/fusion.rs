//! Pure ranking primitives for hybrid recall — no I/O, no network, fully unit-testable.
//!
//! Two pieces compose the "smart recall" path:
//! - **Reciprocal Rank Fusion (RRF)** merges several ranked candidate lists (keyword,
//!   semantic, recency) into one robust order without needing comparable raw scores.
//! - **Maximal Marginal Relevance (MMR)** re-ranks the fused list to trade off relevance
//!   against diversity, so callers don't get 5 near-duplicate memories back.

use crate::Memory;

/// Identity for fusion/dedup: prefer the DB id, fall back to content (offline rows have no id).
fn key(m: &Memory) -> String {
    match m.id {
        Some(id) => format!("#{id}"),
        None => m.content.clone(),
    }
}

/// Lowercase whitespace tokens of a memory's content — shared by recency boost and MMR.
fn tokens(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect()
}

/// Jaccard similarity over content token sets ∈ [0,1]. Cheap, embedding-free proxy for
/// "are these two memories saying the same thing" — good enough for diversity penalty.
fn jaccard(a: &[String], b: &[String]) -> f64 {
    if a.is_empty() && b.is_empty() {
        return 0.0;
    }
    let sa: std::collections::HashSet<&String> = a.iter().collect();
    let sb: std::collections::HashSet<&String> = b.iter().collect();
    let inter = sa.intersection(&sb).count() as f64;
    let union = sa.union(&sb).count() as f64;
    if union == 0.0 { 0.0 } else { inter / union }
}

/// Weights for the fused score. Defaults are sane; override via env in `MemoryBrain`.
#[derive(Debug, Clone, Copy)]
pub struct FusionWeights {
    /// RRF dampening constant — larger flattens the contribution of top ranks.
    pub rrf_k: f64,
    /// Multiplier on normalized `importance` (0..=10 → 0..1).
    pub importance: f64,
    /// MMR tradeoff λ: 1.0 = pure relevance, 0.0 = pure diversity.
    pub mmr_lambda: f64,
}

impl Default for FusionWeights {
    fn default() -> Self {
        Self { rrf_k: 60.0, importance: 0.15, mmr_lambda: 0.7 }
    }
}

impl FusionWeights {
    /// Load weights from env, falling back to defaults per-field:
    /// `SYNAPZ_RRF_K`, `SYNAPZ_W_IMPORTANCE`, `SYNAPZ_MMR_LAMBDA` (clamped to [0,1]).
    pub fn from_env() -> Self {
        let d = Self::default();
        let parse = |k: &str, fallback: f64| {
            std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(fallback)
        };
        Self {
            rrf_k: parse("SYNAPZ_RRF_K", d.rrf_k).max(1.0),
            importance: parse("SYNAPZ_W_IMPORTANCE", d.importance).max(0.0),
            mmr_lambda: parse("SYNAPZ_MMR_LAMBDA", d.mmr_lambda).clamp(0.0, 1.0),
        }
    }
}

/// Fuse multiple ranked candidate lists into one scored list via RRF + an importance boost.
///
/// Each input list is assumed already ordered best-first. A memory's score is
/// `Σ 1/(k + rank)` across the lists it appears in, plus `importance_weight * (importance/10)`.
/// Appearing high in *several* lists beats appearing top in just one — that's the point of RRF.
/// Returns memories with their fused score, sorted descending.
pub fn fuse(lists: &[Vec<Memory>], w: FusionWeights) -> Vec<(Memory, f64)> {
    use std::collections::HashMap;
    let mut acc: HashMap<String, (Memory, f64)> = HashMap::new();

    for list in lists {
        for (rank, m) in list.iter().enumerate() {
            let contrib = 1.0 / (w.rrf_k + rank as f64 + 1.0);
            acc.entry(key(m))
                .and_modify(|(_, s)| *s += contrib)
                .or_insert_with(|| (m.clone(), contrib));
        }
    }

    let mut scored: Vec<(Memory, f64)> = acc
        .into_values()
        .map(|(m, s)| {
            let imp = (m.importance.max(0) as f64 / 10.0).min(1.0);
            (m, s + w.importance * imp)
        })
        .collect();

    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    scored
}

/// MMR re-rank: greedily pick the next memory maximizing
/// `λ * relevance − (1−λ) * max_similarity_to_already_picked`.
/// Keeps the result relevant but penalizes near-duplicates. `relevance` is the fused score.
pub fn mmr_rerank(scored: Vec<(Memory, f64)>, lambda: f64, limit: usize) -> Vec<Memory> {
    if scored.is_empty() {
        return Vec::new();
    }
    // Pre-tokenize once.
    let items: Vec<(Memory, f64, Vec<String>)> = scored
        .into_iter()
        .map(|(m, s)| {
            let t = tokens(&m.content);
            (m, s, t)
        })
        .collect();

    let max_rel = items.iter().map(|(_, s, _)| *s).fold(f64::MIN, f64::max);
    let norm = if max_rel > 0.0 { max_rel } else { 1.0 };

    let mut remaining: Vec<usize> = (0..items.len()).collect();
    let mut picked: Vec<usize> = Vec::new();

    while !remaining.is_empty() && picked.len() < limit {
        let mut best_pos = 0;
        let mut best_val = f64::MIN;
        for (pos, &i) in remaining.iter().enumerate() {
            let rel = items[i].1 / norm;
            let max_sim = picked
                .iter()
                .map(|&j| jaccard(&items[i].2, &items[j].2))
                .fold(0.0_f64, f64::max);
            let mmr = lambda * rel - (1.0 - lambda) * max_sim;
            if mmr > best_val {
                best_val = mmr;
                best_pos = pos;
            }
        }
        picked.push(remaining.remove(best_pos));
    }

    picked.into_iter().map(|i| items[i].0.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mem(id: i64, content: &str, importance: i16) -> Memory {
        Memory {
            id: Some(id),
            content: content.to_string(),
            role: "x".into(),
            agent: "x".into(),
            session_id: None,
            category: "general".into(),
            importance,
            confidence: 3,
            metadata: serde_json::json!({}),
            created_at: None,
        }
    }

    #[test]
    fn rrf_rewards_appearing_in_multiple_lists() {
        let a = mem(1, "alpha rust async", 3);
        let b = mem(2, "beta python gil", 3);
        // a is rank-2 in both lists; b is rank-1 in only one.
        let l1 = vec![b.clone(), a.clone()];
        let l2 = vec![mem(3, "gamma", 3), a.clone()];
        let fused = fuse(&[l1, l2], FusionWeights::default());
        assert_eq!(fused[0].0.id, Some(1)); // a wins: present in both lists
    }

    #[test]
    fn importance_breaks_ties() {
        let lo = mem(1, "same topic one", 1);
        let hi = mem(2, "same topic two", 10);
        // Each appears once at rank 0 in its own list → equal RRF; importance decides.
        let fused = fuse(&[vec![lo], vec![hi]], FusionWeights::default());
        assert_eq!(fused[0].0.id, Some(2));
    }

    #[test]
    fn mmr_drops_near_duplicates() {
        let scored = vec![
            (mem(1, "rust async runtime tokio", 5), 1.0),
            (mem(2, "rust async runtime tokio", 5), 0.9), // near-dup of #1
            (mem(3, "postgres vector index", 5), 0.8),    // diverse
        ];
        let out = mmr_rerank(scored, 0.5, 2);
        // With diversity weight, the 2nd pick should be the diverse one, not the dup.
        assert_eq!(out[0].id, Some(1));
        assert_eq!(out[1].id, Some(3));
    }

    #[test]
    fn mmr_pure_relevance_keeps_order() {
        let scored = vec![
            (mem(1, "a", 5), 1.0),
            (mem(2, "b", 5), 0.9),
            (mem(3, "c", 5), 0.8),
        ];
        let out = mmr_rerank(scored, 1.0, 3); // λ=1 → ignore diversity
        assert_eq!(out.iter().map(|m| m.id.unwrap()).collect::<Vec<_>>(), vec![1, 2, 3]);
    }
}
