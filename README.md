# synapz-memory

Crash-safe shared memory for AI agents — **Supabase cloud** backend with a **local
write-ahead queue** fallback. Every save is persisted to disk *before* the cloud push,
so a crash mid-operation never loses data. Built for multi-agent teams sharing one
memory pool, but usable by any single agent.

> Extracted from [SynapzCore](https://github.com/Thangterter-Pipo/SynapzCore) — the brain
> of the Antigravity AI coding assistant.

## Why synapz-memory

Most memory engines optimize for recall quality and treat durability as the database's
problem. synapz-memory makes the opposite bet: **a save you might lose is worse than a
slightly slower save.** Every write is `fsync`'d to a local write-ahead log before the
cloud push, so a power loss or process kill never drops a memory — and reads keep working
offline by falling back to a ranked local scan.

- **Crash-safe by construction** — `fsync`'d write-ahead queue; cloud push is best-effort
  and retried. No other open memory engine guarantees this.
- **Hybrid recall** — keyword + semantic + recency fused with Reciprocal Rank Fusion, then
  MMR-reranked for diversity. Any retriever can fail and the rest still rank. Embedding-free
  tag-linking for associative jumps.
- **Native Rust** — single dependency-light crate, no Python/Node runtime, no GC pauses.
- **Offline-first reads** — ranked keyword recall (token-overlap + recency) straight from
  the local queue when the backend is unreachable.
- **Idempotent writes** — identical pending entries are deduped before they hit disk.
- **Batched flush** — the queue drains to Supabase in one request, not N.
- **Configurable** — embeddings (`EMBEDDING_DIM`/`EMBEDDING_MODEL`) and fusion weights
  (`SYNAPZ_RRF_K`/`SYNAPZ_W_IMPORTANCE`/`SYNAPZ_MMR_LAMBDA`) tune without code changes.

## Architecture

```mermaid
graph TB
    APP["Your AI agent / app"]

    subgraph CRATE["synapz-memory"]
        MB["MemoryBrain<br/>save · save_as · recall<br/>fetch_recent · recall_team"]
        SB["SupabaseMemory<br/>from_config · remember<br/>remember_as · recall"]
        MQ["MemoryQueue<br/>write-ahead JSONL<br/>enqueue · peek_all · replace_all"]
        MB -->|cloud push| SB
        MB -->|persist first| MQ
        MQ -.flush retry.-> SB
    end

    CFG["env: SUPABASE_URL / SUPABASE_KEY<br/>or JSON config file"]
    CLOUD["Supabase<br/>memories table + pgvector<br/>match_memories() RPC"]
    DISK["local disk<br/>memory_queue.jsonl"]

    APP -->|MemoryBrain::new| MB
    APP -.direct cloud.-> SB
    CFG -->|from_config| SB
    SB <-->|REST| CLOUD
    MQ <--> DISK
```

**Crash-safe flow:** `save()` writes to the local queue (disk) **first**, then pushes to
Supabase. If the cloud push fails, the entry stays queued and `flush()` retries later —
a crash mid-operation never loses data. `recall()` falls back to the local queue when the
cloud is unreachable, so reads keep working offline.

## Setup / Cài đặt

<details open>
<summary><b>🇬🇧 English</b></summary>

**Prerequisites:** Rust 2024 (toolchain ≥ 1.85), a Supabase project, and `git` (the crate
is consumed as a git dependency).

1. **Create the Supabase table.** Run this in the Supabase SQL editor:
   ```sql
   create extension if not exists vector;

   create table memories (
     id          bigint generated always as identity primary key,
     content     text not null,
     role        text not null default 'user',
     agent       text default 'antigravity',
     session_id  text,
     category    text default 'general',
     importance  smallint default 3,
     confidence  smallint default 3,
     metadata    jsonb default '{}'::jsonb,
     embedding   vector(1536),
     created_at  timestamptz default now()
   );
   ```
   (Optional) add the `match_memories()` RPC for pgvector semantic search.

2. **Add the dependency** to your `Cargo.toml` (see [Install](#install) below).

3. **Provide credentials** — pick ONE:
   - **Env vars (recommended, keeps secrets out of files):**
     ```bash
     export SUPABASE_URL="https://xxx.supabase.co"
     export SUPABASE_KEY="your-service-role-or-anon-key"
     ```
   - **JSON file** at any path you pass to `from_config`:
     ```json
     { "supabase_url": "https://xxx.supabase.co", "supabase_key": "..." }
     ```

   *(Optional)* for semantic search, point at an OpenAI-compatible embeddings endpoint and
   match the dim to your `vector(N)` column:
   ```bash
   export EMBEDDING_DIM=1536                      # must equal your memories.embedding column
   export EMBEDDING_MODEL="text-embedding-3-small"
   export EMBEDDING_API_URL="http://localhost:20128"
   ```

4. **Build & test:**
   ```bash
   cargo build
   cargo test                               # integration test self-skips if no creds
   cargo run --release --example bench      # local hot-path micro-benchmark
   ```

</details>

<details>
<summary><b>🇻🇳 Tiếng Việt</b></summary>

**Yêu cầu:** Rust 2024 (toolchain ≥ 1.85), một project Supabase, và `git` (crate dùng
dưới dạng git dependency).

1. **Tạo bảng Supabase.** Chạy SQL sau trong Supabase SQL editor:
   ```sql
   create extension if not exists vector;

   create table memories (
     id          bigint generated always as identity primary key,
     content     text not null,
     role        text not null default 'user',
     agent       text default 'antigravity',
     session_id  text,
     category    text default 'general',
     importance  smallint default 3,
     confidence  smallint default 3,
     metadata    jsonb default '{}'::jsonb,
     embedding   vector(1536),
     created_at  timestamptz default now()
   );
   ```
   (Tùy chọn) thêm RPC `match_memories()` để semantic search bằng pgvector.

2. **Thêm dependency** vào `Cargo.toml` của bạn (xem mục [Install](#install) bên dưới).

3. **Cấp credentials** — chọn MỘT cách:
   - **Biến môi trường (khuyến nghị, không để lộ secret trong file):**
     ```bash
     export SUPABASE_URL="https://xxx.supabase.co"
     export SUPABASE_KEY="service-role-hoặc-anon-key"
     ```
   - **File JSON** đặt ở đường dẫn bất kỳ rồi truyền vào `from_config`:
     ```json
     { "supabase_url": "https://xxx.supabase.co", "supabase_key": "..." }
     ```

   *(Tùy chọn)* để semantic search, trỏ tới endpoint embeddings OpenAI-compatible và
   đặt dim **khớp** cột `vector(N)`:
   ```bash
   export EMBEDDING_DIM=1536                      # phải bằng cột memories.embedding
   export EMBEDDING_MODEL="text-embedding-3-small"
   export EMBEDDING_API_URL="http://localhost:20128"
   ```

4. **Build & test:**
   ```bash
   cargo build
   cargo test                               # test tích hợp tự bỏ qua nếu thiếu creds
   cargo run --release --example bench      # micro-benchmark hot-path local
   ```

> ⚠️ Env var được ưu tiên hơn file. Nếu cả hai đều có, env thắng. Đừng commit key
> vào git — thêm file config vào `.gitignore`.

</details>

## Install

```toml
[dependencies]
synapz-memory = { git = "https://github.com/Thangterter-Pipo/synapz-memory.git", branch = "main" }
```

## Config

Credentials resolve **env-first** (`SUPABASE_URL` + `SUPABASE_KEY`), with the JSON file
passed to `from_config` as fallback. See [Setup](#setup--cài-đặt) for the full steps.

## Usage

```rust
use synapz_memory::MemoryBrain;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Path is only read if env vars are absent.
    let mut brain = MemoryBrain::new("data/supabase_config.json")?;

    // Write-ahead save: fsync'd to local queue, then pushed to cloud.
    // Returns false if an identical entry was already pending (deduped).
    let saved = brain.save("Chose X over Y because Z", "antigravity", Some("decision")).await?;
    println!("stored new memory: {saved}");

    // Keyword recall (falls back to ranked local queue if cloud is unreachable).
    let hits = brain.recall("why X", 5).await?;
    for m in hits { println!("[{}] {}", m.category, m.content); }

    // Semantic recall via pgvector (falls back to keyword recall on error).
    let similar = brain.semantic_search("trade-off decisions", 5, 0.7).await?;
    println!("{} semantically similar memories", similar.len());

    // Hybrid recall: keyword + semantic + recency, RRF-fused and MMR-diversified.
    // The recommended default — robust even if one retriever is down.
    let best = brain.hybrid_recall("why did we pick X", 5).await?;
    for m in &best { println!("→ {}", m.content); }

    // Embedding-free associative jump: memories sharing a category.
    let related = brain.recall_linked("decision", 5).await?;
    println!("{} linked decisions", related.len());
    Ok(())
}
```

### Two entry points

- **`MemoryBrain`** — high-level: combines `SupabaseMemory` + write-ahead `MemoryQueue`.
  Use `save` / `save_as` / `hybrid_recall` / `recall` / `semantic_search` / `recall_linked` /
  `fetch_recent` / `recall_by_agent` / `recall_team` / `stats`.
- **`SupabaseMemory`** — direct cloud client (`from_config`, `remember`, `remember_as`, `remember_many`,
  `recall`, `fetch_recent`, `fetch_active_goals`, ...). No local durability.

## Schema

Supabase table `memories`:

```
id | content | role | agent | session_id | category | importance | confidence | metadata | embedding | created_at
```

Semantic search uses the `match_memories()` pgvector RPC. `importance`/`confidence` are
`i16` (default 3); `category` defaults to `general`.

## How it compares

Different tools, different bets. synapz-memory is the only one whose core promise is
*durability*, and the only native-Rust option.

| | **synapz-memory** | mem0 | neural-memory | supermemory |
|---|---|---|---|---|
| Language | **Rust** | Python | Python | TypeScript |
| Crash-safe writes (`fsync` WAL) | **✅ core guarantee** | — | — | — |
| Offline reads | ✅ ranked local scan | partial | ✅ fully | local mode |
| Cloud backend | Supabase + pgvector | pluggable | none (graph file) | Cloudflare + PG |
| Recall | **hybrid RRF + MMR** (keyword+semantic+recency) | hybrid+entity | spreading activation | graph |
| Fault-tolerant recall | **✅ retrievers degrade independently** | — | — | — |
| Footprint | **1 small crate** | platform | 63 tools + UI | engine + app |
| Best when | you can't afford to lose a write | rich extraction/entity graph | offline, no embedding bill | scale + app/UX |

This is not "synapz-memory beats them at everything" — mem0 and supermemory are full
platforms with far more surface. The claim is narrower and real: **if losing a save is
unacceptable, this is the engine that's built for it**, with the lowest footprint of the four.

## Benchmark

Local hot-path (no network), via `cargo run --release --example bench`. These are the
operations on every `save()`, independent of backend latency:

| Operation (1000 entries) | Cost | Note |
|---|---|---|
| `enqueue` (fsync + dedup) | ~fsync-bound per op | durable disk write — the cost of crash-safety |
| `search_local` (ranked recall) | single-digit ms | token-overlap + recency, full scan |
| dedup reject (worst case) | sub-ms | full-queue scan, no write |

`enqueue` latency is dominated by `fsync` (a durable disk flush), not by synapz-memory's
own logic — that's the deliberate trade for never losing a write. Memory workloads save a
handful of times per minute, so it's invisible in practice. Run the example on your own
disk for real numbers.

## Tests

```bash
cargo test
```

The integration test self-skips (passes as no-op) when no `SUPABASE_URL`/`SUPABASE_KEY`
env vars and no config file are present — so a clone with no secrets stays green.

## License

MIT
