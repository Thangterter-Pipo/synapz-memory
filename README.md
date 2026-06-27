# synapz-memory

Crash-safe shared memory for AI agents — **Supabase cloud** backend with a **local
write-ahead queue** fallback. Every save is persisted to disk *before* the cloud push,
so a crash mid-operation never loses data. Built for multi-agent teams sharing one
memory pool, but usable by any single agent.

> Extracted from [SynapzCore](https://github.com/Thangterter-Pipo/SynapzCore) — the brain
> of the Antigravity AI coding assistant.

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

4. **Build & test:**
   ```bash
   cargo build
   cargo test   # integration test self-skips if no creds — stays green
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

4. **Build & test:**
   ```bash
   cargo build
   cargo test   # test tích hợp tự bỏ qua nếu thiếu creds — vẫn xanh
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

    // Write-ahead save: persists to local queue, then pushes to cloud.
    brain.save("Chose X over Y because Z", "antigravity", Some("decision")).await?;

    // Semantic recall (falls back to local queue if cloud is unreachable).
    let hits = brain.recall("why X", 5).await?;
    for m in hits { println!("[{}] {}", m.category, m.content); }
    Ok(())
}
```

### Two entry points

- **`MemoryBrain`** — high-level: combines `SupabaseMemory` + write-ahead `MemoryQueue`.
  Use `save` / `save_as` / `recall` / `fetch_recent` / `recall_by_agent` / `recall_team`.
- **`SupabaseMemory`** — direct cloud client (`from_config`, `remember`, `remember_as`,
  `recall`, `fetch_recent`, `fetch_active_goals`, ...). No local durability.

## Schema

Supabase table `memories`:

```
id | content | role | agent | session_id | category | importance | confidence | metadata | embedding | created_at
```

Semantic search uses the `match_memories()` pgvector RPC. `importance`/`confidence` are
`i16` (default 3); `category` defaults to `general`.

## Tests

```bash
cargo test
```

The integration test self-skips (passes as no-op) when no `SUPABASE_URL`/`SUPABASE_KEY`
env vars and no config file are present — so a clone with no secrets stays green.

## License

MIT
