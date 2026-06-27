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
- **Real local mirror** — saved memories are kept on disk after the cloud push (flagged
  `synced`, capacity-bounded), so offline recall searches everything you've ever stored —
  not an empty outbox.
- **Realtime team sync** — subscribe to Supabase Realtime and every agent gets new
  memories pushed over a WebSocket the instant they're saved, no polling.
- **Hybrid recall** — full-text (`ts_rank`) + semantic + recency fused with Reciprocal Rank
  Fusion, then MMR-reranked for diversity. Any retriever can fail and the rest still rank.
  Embedding-free tag-linking for associative jumps.
- **Native Rust** — single dependency-light crate, no Python/Node runtime, no GC pauses.
- **Idempotent writes** — identical entries are deduped against the whole mirror before disk.
- **Batched flush** — the queue drains to Supabase in one request, not N.
- **Configurable** — embeddings (`EMBEDDING_DIM`/`EMBEDDING_MODEL`), fusion weights
  (`SYNAPZ_RRF_K`/`SYNAPZ_W_IMPORTANCE`/`SYNAPZ_MMR_LAMBDA`), and mirror cap
  (`SYNAPZ_CACHE_MAX`) all tune without code changes.

## Architecture

```mermaid
graph TB
    APP["🤖 Your AI agent / app"]

    subgraph CRATE["🧠 synapz-memory"]
        MB["<b>MemoryBrain</b> (high-level)<br/>save · save_as · flush<br/>recall · recall_text · semantic_search<br/>hybrid_recall · recall_linked<br/>fetch_recent · recall_team · stats"]
        FU["⚖️ <b>fusion</b><br/>RRF + MMR rerank"]
        SB["☁️ <b>SupabaseMemory</b> (cloud)<br/>remember · remember_many<br/>recall · recall_text · semantic_search<br/>recall_by_category · stats"]
        MQ["📄 <b>MemoryQueue</b> (WAL + mirror)<br/>enqueue(fsync+dedup)<br/>peek_pending · mark_synced<br/>search_local(ranked)"]
        RT["📡 <b>RealtimeClient</b><br/>connect · next_insert"]
        MB -->|cloud push| SB
        MB -->|persist first| MQ
        MB -->|rank| FU
        MQ -.flush retry.-> SB
    end

    CFG["⚙️ env / config<br/>SUPABASE_URL · SUPABASE_KEY<br/>EMBEDDING_* · SYNAPZ_*<br/>or JSON config file"]
    CLOUD["🗄️ Supabase (cloud)<br/>memories + pgvector<br/>match_memories() · search_memories() RPC<br/>Realtime (Postgres CDC)"]
    DISK["📄 local disk<br/>memory_queue.jsonl (durable mirror)"]
    EMB["🔌 embeddings endpoint<br/>(OpenAI-compatible)"]

    APP -->|MemoryBrain::new| MB
    APP -.direct cloud.-> SB
    APP -.live subscribe.-> RT
    CFG -->|from_config| SB
    SB <-->|REST| CLOUD
    SB -.embed query.-> EMB
    RT <-.WebSocket push.-> CLOUD
    MQ <--> DISK

    classDef brain fill:#dcfce7,stroke:#16a34a,color:#14532d;
    classDef fusion fill:#fef9c3,stroke:#ca8a04,color:#713f12;
    classDef cloud fill:#dbeafe,stroke:#2563eb,color:#1e3a8a;
    classDef queue fill:#f3e8ff,stroke:#9333ea,color:#581c87;
    classDef cfg fill:#fef3c7,stroke:#d97706,color:#78350f;
    classDef db fill:#dcfce7,stroke:#16a34a,color:#14532d;
    classDef disk fill:#fff7ed,stroke:#ea580c,color:#7c2d12;
    classDef ext fill:#f5f3ff,stroke:#7c3aed,color:#4c1d95;
    classDef app fill:#f3e8ff,stroke:#9333ea,color:#581c87;
    classDef rt fill:#ccfbf1,stroke:#0d9488,color:#134e4a;
    class APP app;
    class MB brain;
    class FU fusion;
    class SB cloud;
    class MQ queue;
    class RT rt;
    class CFG cfg;
    class CLOUD db;
    class DISK disk;
    class EMB ext;
```

**Legend:** solid arrow = main flow · dashed blue = optional/direct · dashed purple = retry/async · dashed teal = live WebSocket.

**Crash-safe flow:** `save()` writes to the local queue (disk) **first**, then pushes to
Supabase. If the cloud push fails, the entry stays queued and `flush()` retries later —
a crash mid-operation never loses data. `recall()` falls back to the local queue when the
cloud is unreachable, so reads keep working offline.

## Setup / Cài đặt

<details open>
<summary><b>🇬🇧 English</b></summary>

**Prerequisites:** Rust 2024 (toolchain ≥ 1.85), a [Supabase](https://supabase.com) project
(free tier is enough), and `git` (the crate is consumed as a git dependency).

#### Step 1 — Get your Supabase credentials

1. Open your project at [app.supabase.com](https://app.supabase.com).
2. Go to **Project Settings → API**.
3. Copy two values:
   - **Project URL** → this is your `SUPABASE_URL` (e.g. `https://abcd1234.supabase.co`).
   - **API key** → `service_role` for full server-side access, or `anon` if your Row-Level
     Security policies allow it. This is your `SUPABASE_KEY`.

> ⚠️ The `service_role` key bypasses RLS — keep it server-side only, never ship it to a client.

#### Step 2 — Create the table (and optional semantic search)

Open **SQL Editor** in Supabase and run:

```sql
-- Core table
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
  embedding   vector(1536),               -- must match EMBEDDING_DIM
  created_at  timestamptz default now()
);

-- Helpful indexes
create index on memories (created_at desc);
create index on memories (category);
create index on memories (agent);
```

*(Optional — only if you want `semantic_search`/`hybrid_recall` to use vectors)* add the
pgvector similarity RPC and an ANN index:

```sql
create index on memories using ivfflat (embedding vector_cosine_ops) with (lists = 100);

create or replace function match_memories(
  query_embedding vector(1536),
  match_threshold float,
  match_count int
)
returns setof memories
language sql stable
as $$
  select *
  from memories
  where embedding is not null
    and 1 - (embedding <=> query_embedding) > match_threshold
  order by embedding <=> query_embedding
  limit match_count;
$$;
```

*(Optional — for stronger keyword recall via `ts_rank` instead of `ilike`)* add a full-text
index and the `search_memories()` RPC:

```sql
create index on memories using gin (to_tsvector('english', content));

create or replace function search_memories(query_text text, match_count int)
returns setof memories
language sql stable
as $$
  select *
  from memories
  where to_tsvector('english', content) @@ websearch_to_tsquery('english', query_text)
  order by ts_rank(to_tsvector('english', content),
                   websearch_to_tsquery('english', query_text)) desc
  limit match_count;
$$;
```

*(Optional — push new memories to all agents in real time)* enable Realtime on the table:

```sql
alter publication supabase_realtime add table memories;
```

#### Step 3 — Configure credentials (pick ONE)

- **Env vars (recommended — keeps secrets out of files):**
  ```bash
  export SUPABASE_URL="https://abcd1234.supabase.co"
  export SUPABASE_KEY="your-service-role-or-anon-key"
  ```
- **JSON file** at any path you pass to `from_config`:
  ```json
  { "supabase_url": "https://abcd1234.supabase.co", "supabase_key": "..." }
  ```
  Env vars win if both are set. Add the JSON file to `.gitignore`.

#### Step 4 — (Optional) configure embeddings + recall tuning

Only needed for semantic/hybrid recall. Point at any OpenAI-compatible embeddings endpoint
and **match the dim to your `vector(N)` column**:

```bash
export EMBEDDING_DIM=1536                       # MUST equal memories.embedding dim
export EMBEDDING_MODEL="text-embedding-3-small"
export EMBEDDING_API_URL="http://localhost:20128"   # or https://api.openai.com
export NINEROUTER_KEY="sk-..."                  # bearer token for the embeddings endpoint
```

Hybrid-recall ranking is tunable without code changes:

```bash
export SYNAPZ_RRF_K=60            # RRF dampening (larger = flatter rank weighting)
export SYNAPZ_W_IMPORTANCE=0.15   # how much the importance field boosts score
export SYNAPZ_MMR_LAMBDA=0.7      # 1.0 = pure relevance, 0.0 = pure diversity
```

#### Step 5 — Add the dependency & verify

Add to your `Cargo.toml` (see [Install](#install)), then:

```bash
cargo build
cargo test                               # integration test self-skips if no creds
cargo run --release --example bench      # local hot-path micro-benchmark
```

</details>

<details>
<summary><b>🇻🇳 Tiếng Việt</b></summary>

**Yêu cầu:** Rust 2024 (toolchain ≥ 1.85), một project [Supabase](https://supabase.com)
(bản free là đủ), và `git` (crate dùng dưới dạng git dependency).

#### Bước 1 — Lấy credentials Supabase

1. Mở project tại [app.supabase.com](https://app.supabase.com).
2. Vào **Project Settings → API**.
3. Copy 2 giá trị:
   - **Project URL** → chính là `SUPABASE_URL` (vd `https://abcd1234.supabase.co`).
   - **API key** → dùng `service_role` để toàn quyền phía server, hoặc `anon` nếu policy
     Row-Level Security của bạn cho phép. Đây là `SUPABASE_KEY`.

> ⚠️ Key `service_role` bỏ qua RLS — chỉ giữ phía server, KHÔNG nhúng vào client.

#### Bước 2 — Tạo bảng (và semantic search tùy chọn)

Mở **SQL Editor** trong Supabase và chạy:

```sql
-- Bảng lõi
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
  embedding   vector(1536),               -- phải khớp EMBEDDING_DIM
  created_at  timestamptz default now()
);

-- Index hữu ích
create index on memories (created_at desc);
create index on memories (category);
create index on memories (agent);
```

*(Tùy chọn — chỉ khi muốn `semantic_search`/`hybrid_recall` dùng vector)* thêm RPC
similarity của pgvector + ANN index:

```sql
create index on memories using ivfflat (embedding vector_cosine_ops) with (lists = 100);

create or replace function match_memories(
  query_embedding vector(1536),
  match_threshold float,
  match_count int
)
returns setof memories
language sql stable
as $$
  select *
  from memories
  where embedding is not null
    and 1 - (embedding <=> query_embedding) > match_threshold
  order by embedding <=> query_embedding
  limit match_count;
$$;
```

*(Tùy chọn — keyword recall mạnh hơn bằng `ts_rank` thay `ilike`)* thêm full-text index +
RPC `search_memories()`:

```sql
create index on memories using gin (to_tsvector('english', content));

create or replace function search_memories(query_text text, match_count int)
returns setof memories
language sql stable
as $$
  select *
  from memories
  where to_tsvector('english', content) @@ websearch_to_tsquery('english', query_text)
  order by ts_rank(to_tsvector('english', content),
                   websearch_to_tsquery('english', query_text)) desc
  limit match_count;
$$;
```

*(Tùy chọn — đẩy memory mới tới mọi agent tức thì)* bật Realtime cho bảng:

```sql
alter publication supabase_realtime add table memories;
```

#### Bước 3 — Cấu hình credentials (chọn MỘT)

- **Biến môi trường (khuyến nghị — không lẫn secret vào file):**
  ```bash
  export SUPABASE_URL="https://abcd1234.supabase.co"
  export SUPABASE_KEY="service-role-hoặc-anon-key"
  ```
- **File JSON** đặt ở đường dẫn bất kỳ rồi truyền vào `from_config`:
  ```json
  { "supabase_url": "https://abcd1234.supabase.co", "supabase_key": "..." }
  ```
  Env var thắng nếu cả hai cùng có. Thêm file JSON vào `.gitignore`.

#### Bước 4 — (Tùy chọn) cấu hình embeddings + tinh chỉnh recall

Chỉ cần cho semantic/hybrid recall. Trỏ tới endpoint embeddings OpenAI-compatible bất kỳ
và **đặt dim KHỚP cột `vector(N)`**:

```bash
export EMBEDDING_DIM=1536                       # PHẢI bằng dim cột memories.embedding
export EMBEDDING_MODEL="text-embedding-3-small"
export EMBEDDING_API_URL="http://localhost:20128"   # hoặc https://api.openai.com
export NINEROUTER_KEY="sk-..."                  # bearer token cho endpoint embeddings
```

Xếp hạng hybrid-recall tinh chỉnh được không cần sửa code:

```bash
export SYNAPZ_RRF_K=60            # giảm chấn RRF (lớn = trọng số rank phẳng hơn)
export SYNAPZ_W_IMPORTANCE=0.15   # mức importance boost điểm
export SYNAPZ_MMR_LAMBDA=0.7      # 1.0 = thuần relevance, 0.0 = thuần đa dạng
```

#### Bước 5 — Thêm dependency & kiểm tra

Thêm vào `Cargo.toml` (xem [Install](#install)), rồi:

```bash
cargo build
cargo test                               # test tích hợp tự bỏ qua nếu thiếu creds
cargo run --release --example bench      # micro-benchmark hot-path local
```

</details>

## Install

```toml
[dependencies]
synapz-memory = { git = "https://github.com/Thangterter-Pipo/synapz-memory.git", branch = "main" }
```

## Configuration reference

All configuration is via environment variables (preferred) or the JSON config file for
the two Supabase fields. Env always wins over the file.

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `SUPABASE_URL` | ✅ (or file) | — | Supabase project URL |
| `SUPABASE_KEY` | ✅ (or file) | — | `service_role` or `anon` API key |
| `EMBEDDING_DIM` | for semantic | `1536` | Embedding size — **must equal** `memories.embedding` |
| `EMBEDDING_MODEL` | for semantic | `text-embedding-3-small` | Model name sent to the endpoint |
| `EMBEDDING_API_URL` | for semantic | `http://localhost:20128` | OpenAI-compatible `/v1/embeddings` host |
| `NINEROUTER_KEY` | if endpoint needs auth | — | Bearer token for the embeddings endpoint |
| `SYNAPZ_RRF_K` | no | `60` | RRF dampening for `hybrid_recall` |
| `SYNAPZ_W_IMPORTANCE` | no | `0.15` | Importance boost in fusion score |
| `SYNAPZ_MMR_LAMBDA` | no | `0.7` | MMR relevance↔diversity tradeoff (clamped 0–1) |
| `SYNAPZ_CACHE_MAX` | no | `5000` | Max entries kept in the local mirror (synced evicted first) |

JSON config file (only `SUPABASE_*` are read from it):

```json
{ "supabase_url": "https://abcd1234.supabase.co", "supabase_key": "..." }
```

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

### Realtime team sync

Push new memories to every agent the instant they're saved (requires `alter publication`
from setup step 2):

```rust
use synapz_memory::{SupabaseMemory, realtime::RealtimeClient};

let mem = SupabaseMemory::from_config("data/supabase_config.json")?;
let mut stream = RealtimeClient::connect(&mem).await?;
while let Some(memory) = stream.next_insert().await? {
    println!("new memory from {}: {}", memory.agent, memory.content);
}
```

### Two entry points

- **`MemoryBrain`** — high-level: combines `SupabaseMemory` + write-ahead `MemoryQueue` /
  local mirror. Use `save` / `save_as` / `flush` / `hybrid_recall` / `recall` / `recall_text` /
  `semantic_search` / `recall_linked` / `fetch_recent` / `recall_by_agent` / `recall_team` / `stats`.
- **`SupabaseMemory`** — direct cloud client (`from_config`, `remember`, `remember_many`,
  `recall`, `recall_text`, `semantic_search`, `recall_by_category`, `realtime_endpoint`, ...).
  No local durability.
- **`realtime::RealtimeClient`** — live WebSocket subscription to new memories.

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
| Offline reads | ✅ full local mirror, ranked | partial | ✅ fully | local mode |
| Realtime push (no polling) | ✅ Supabase WS | — | — | ✅ |
| Cloud backend | Supabase + pgvector | pluggable | none (graph file) | Cloudflare + PG |
| Recall | **hybrid RRF + MMR** (FTS+semantic+recency) | hybrid+entity | spreading activation | graph |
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
