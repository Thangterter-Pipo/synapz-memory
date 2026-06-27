//! Supabase Realtime — live push of new memories to every connected agent.
//!
//! This is what makes "shared team memory" real: when agent A `save`s a memory, agent B
//! gets it pushed over a WebSocket instantly, instead of polling the table. Built on
//! Supabase's Phoenix-channel Realtime protocol (Postgres CDC), reusing `tokio-tungstenite`.
//!
//! ```no_run
//! # use synapz_memory::{SupabaseMemory, realtime::RealtimeClient};
//! # async fn demo() -> anyhow::Result<()> {
//! let mem = SupabaseMemory::from_config("data/supabase_config.json")?;
//! let mut stream = RealtimeClient::connect(&mem).await?;
//! while let Some(memory) = stream.next_insert().await? {
//!     println!("new memory from {}: {}", memory.agent, memory.content);
//! }
//! # Ok(()) }
//! ```

use crate::{Memory, SupabaseMemory};
use anyhow::{Result, anyhow};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message,
};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// A live subscription to `INSERT`s on the `memories` table.
pub struct RealtimeClient {
    ws: Ws,
    join_ref: u64,
}

impl RealtimeClient {
    /// Open a Realtime WebSocket and subscribe to inserts on `public.memories`.
    pub async fn connect(mem: &SupabaseMemory) -> Result<Self> {
        Self::connect_table(mem, "memories").await
    }

    /// Subscribe to inserts on a specific table.
    pub async fn connect_table(mem: &SupabaseMemory, table: &str) -> Result<Self> {
        let (base, key) = mem.realtime_endpoint();
        let url = format!("{base}/realtime/v1/websocket?apikey={key}&vsn=1.0.0");

        let (mut ws, _) = connect_async(&url)
            .await
            .map_err(|e| anyhow!("Realtime connect failed: {e}"))?;

        // Phoenix join on the postgres_changes topic, filtered to INSERT on the table.
        let join_ref = 1;
        let join = serde_json::json!({
            "topic": format!("realtime:public:{table}"),
            "event": "phx_join",
            "payload": {
                "config": {
                    "postgres_changes": [
                        { "event": "INSERT", "schema": "public", "table": table }
                    ]
                }
            },
            "ref": join_ref.to_string()
        });
        ws.send(Message::Text(join.to_string())).await?;

        Ok(Self { ws, join_ref })
    }

    /// Await the next inserted `Memory`. Returns `Ok(None)` when the socket closes.
    /// Non-insert frames (join replies, heartbeats, other events) are skipped internally.
    pub async fn next_insert(&mut self) -> Result<Option<Memory>> {
        while let Some(frame) = self.ws.next().await {
            let msg = frame.map_err(|e| anyhow!("Realtime stream error: {e}"))?;
            let text = match msg {
                Message::Text(t) => t,
                Message::Ping(p) => {
                    self.ws.send(Message::Pong(p)).await.ok();
                    continue;
                }
                Message::Close(_) => return Ok(None),
                _ => continue,
            };

            let v: serde_json::Value = match serde_json::from_str(&text) {
                Ok(v) => v,
                Err(_) => continue,
            };

            // postgres_changes INSERT payload → payload.data.record is the new row.
            if v.get("event").and_then(|e| e.as_str()) == Some("postgres_changes")
                && let Some(record) = v
                    .pointer("/payload/data/record")
                    .filter(|_| {
                        v.pointer("/payload/data/type").and_then(|t| t.as_str()) == Some("INSERT")
                    })
                && let Ok(memory) = serde_json::from_value::<Memory>(record.clone())
            {
                return Ok(Some(memory));
            }
        }
        Ok(None)
    }

    /// Send a Phoenix heartbeat to keep the connection alive (call ~every 30s if idle).
    pub async fn heartbeat(&mut self) -> Result<()> {
        let hb = serde_json::json!({
            "topic": "phoenix",
            "event": "heartbeat",
            "payload": {},
            "ref": self.join_ref.to_string()
        });
        self.ws.send(Message::Text(hb.to_string())).await?;
        Ok(())
    }
}
