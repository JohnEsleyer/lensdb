use anyhow::{Context, Result};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use clap::Parser;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use tokio::sync::{mpsc, oneshot};
use wasmtime::component::*;
use wasmtime::{Config, Engine, Store};
use wasmtime_wasi::{ResourceTable, WasiCtx, WasiCtxBuilder, WasiView};

bindgen!({
    path: "../../wit/lens.wit",
    world: "lens",
});

// --- DATA STRUCTURES ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequencedEvent {
    pub sequence: u64,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProductResponse {
    pub sku: String,
    pub name: String,
    pub price_cents: u32,
    pub current_stock: i32,
}

// Actor messages to bridge Tokio multi-threading to single-threaded Wasm Store
enum DbMessage {
    Commit {
        payload: serde_json::Value,
        responder: oneshot::Sender<Result<u64, String>>,
    },
    SyncBatch {
        events: Vec<SequencedEvent>,
        responder: oneshot::Sender<Result<u64, String>>,
    },
    Query {
        sku: String,
        responder: oneshot::Sender<Option<ProductResponse>>,
    },
    GetEventsSince {
        since: u64,
        responder: oneshot::Sender<Vec<SequencedEvent>>,
    },
    CurrentSequence {
        responder: oneshot::Sender<u64>,
    },
}

// --- WASI DATABASE CORE ---

struct HostState {
    ctx: WasiCtx,
    table: ResourceTable,
}

impl WasiView for HostState {
    fn ctx(&mut self) -> &mut WasiCtx {
        &mut self.ctx
    }

    fn table(&mut self) -> &mut ResourceTable {
        &mut self.table
    }
}

struct DatabaseCore {
    lens: Lens,
    store: Store<HostState>,
    log_file: File,
    sequence: u64,
    events: Vec<SequencedEvent>,
}

impl DatabaseCore {
    fn new(wasm_path: &str, log_path: &str) -> Result<Self> {
        let mut config = Config::new();
        config.wasm_component_model(true);

        let engine = Engine::new(&config)?;
        let component = Component::from_file(&engine, wasm_path)
            .with_context(|| format!("failed to load lens component at {wasm_path}"))?;
        let mut linker = Linker::new(&engine);

        // Make the WASI 0.2 imports available to the guest (e.g. random for
        // HashMap's random seed and other std facilities).
        wasmtime_wasi::add_to_linker_sync(&mut linker)?;

        let mut store = Store::new(
            &engine,
            HostState {
                ctx: WasiCtxBuilder::new().inherit_stdio().build(),
                table: ResourceTable::new(),
            },
        );
        let lens = Lens::instantiate(&mut store, &component, &linker)?;

        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(log_path)?;

        let mut core = Self {
            lens,
            store,
            log_file,
            sequence: 0,
            events: Vec::new(),
        };

        core.replay_log(log_path)?;
        Ok(core)
    }

    fn replay_log(&mut self, log_path: &str) -> Result<()> {
        let file = File::open(log_path)?;
        let reader = BufReader::new(file);

        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let seq_event: SequencedEvent = serde_json::from_str(&line)
                .with_context(|| format!("corrupt ledger line: {line}"))?;
            let event = Self::convert_event(&seq_event.payload)?;

            // Replay directly into the lens. Validation already happened when
            // this event was first committed.
            self.lens.call_apply_event(&mut self.store, &event)?;
            self.sequence = seq_event.sequence;
            self.events.push(seq_event);
        }
        println!(
            "✔ Replayed {} events. Current Sequence: {}",
            self.events.len(),
            self.sequence
        );
        Ok(())
    }

    fn convert_event(val: &serde_json::Value) -> Result<crate::lensdb::inventory::types::Event> {
        use crate::lensdb::inventory::types::{Event, ItemRegistered, StockAdjusted};

        let t = val.get("type").and_then(|v| v.as_str()).unwrap_or_default();
        match t {
            "registered" => Ok(Event::Registered(ItemRegistered {
                sku: val["sku"]
                    .as_str()
                    .context("registered event is missing string `sku`")?
                    .into(),
                name: val["name"]
                    .as_str()
                    .context("registered event is missing string `name`")?
                    .into(),
                price_cents: val["price_cents"]
                    .as_u64()
                    .context("registered event is missing integer `price_cents`")?
                    as u32,
            })),
            "adjusted" => Ok(Event::Adjusted(StockAdjusted {
                sku: val["sku"]
                    .as_str()
                    .context("adjusted event is missing string `sku`")?
                    .into(),
                delta: val["delta"]
                    .as_i64()
                    .context("adjusted event is missing integer `delta`")?
                    as i32,
            })),
            _ => Err(anyhow::anyhow!("Invalid event schema: unknown `type`")),
        }
    }

    fn commit(&mut self, payload: serde_json::Value) -> Result<u64, String> {
        let event = Self::convert_event(&payload).map_err(|e| e.to_string())?;

        // 1. EXECUTE WASI INVARIANT VALIDATION
        self.lens
            .call_validate_event(&mut self.store, &event)
            .map_err(|e| e.to_string())?
            .map_err(|err| format!("Invariant Violation: {}", err))?;

        // 2. COMMIT TO LOG FILE
        self.sequence += 1;
        let seq_event = SequencedEvent {
            sequence: self.sequence,
            payload,
        };

        let line = serde_json::to_string(&seq_event).unwrap();
        writeln!(self.log_file, "{}", line).map_err(|e| e.to_string())?;
        self.log_file.flush().map_err(|e| e.to_string())?;

        // 3. APPLY TO VIEW
        self.lens
            .call_apply_event(&mut self.store, &event)
            .map_err(|e| e.to_string())?;

        self.events.push(seq_event);
        Ok(self.sequence)
    }

    fn apply_synced_batch(&mut self, batch: Vec<SequencedEvent>) -> Result<u64, String> {
        for seq_event in batch {
            if seq_event.sequence > self.sequence {
                let event = Self::convert_event(&seq_event.payload).map_err(|e| e.to_string())?;

                // Validate remote events too: a peer must never be able to
                // corrupt our local projection.
                self.lens
                    .call_validate_event(&mut self.store, &event)
                    .map_err(|e| e.to_string())?
                    .map_err(|err| format!("Peer event rejected: {}", err))?;

                self.lens
                    .call_apply_event(&mut self.store, &event)
                    .map_err(|e| e.to_string())?;

                let line = serde_json::to_string(&seq_event).unwrap();
                writeln!(self.log_file, "{}", line).map_err(|e| e.to_string())?;
                self.log_file.flush().map_err(|e| e.to_string())?;

                self.sequence = seq_event.sequence;
                self.events.push(seq_event);
            }
        }
        Ok(self.sequence)
    }

    fn query(&mut self, sku: &str) -> Option<ProductResponse> {
        self.lens
            .call_get_product(&mut self.store, sku)
            .ok()?
            .map(|p| ProductResponse {
                sku: p.sku,
                name: p.name,
                price_cents: p.price_cents,
                current_stock: p.current_stock,
            })
    }
}

// --- ACTOR RUNTIME ---

#[derive(Clone)]
pub struct DbHandle {
    sender: mpsc::Sender<DbMessage>,
}

impl DbHandle {
    pub async fn commit(&self, payload: serde_json::Value) -> Result<u64, String> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(DbMessage::Commit {
                payload,
                responder: tx,
            })
            .await
            .map_err(|_| "engine actor stopped".to_string())?;
        rx.await.map_err(|_| "engine actor stopped".to_string())?
    }

    pub async fn query(&self, sku: String) -> Option<ProductResponse> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(DbMessage::Query { sku, responder: tx })
            .await
            .ok()?;
        rx.await.ok()?
    }

    pub async fn get_events_since(&self, since: u64) -> Vec<SequencedEvent> {
        let (tx, rx) = oneshot::channel();
        if self
            .sender
            .send(DbMessage::GetEventsSince {
                since,
                responder: tx,
            })
            .await
            .is_err()
        {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    pub async fn sync_batch(&self, events: Vec<SequencedEvent>) -> Result<u64, String> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(DbMessage::SyncBatch {
                events,
                responder: tx,
            })
            .await
            .map_err(|_| "engine actor stopped".to_string())?;
        rx.await.map_err(|_| "engine actor stopped".to_string())?
    }

    pub async fn current_sequence(&self) -> u64 {
        let (tx, rx) = oneshot::channel();
        if self
            .sender
            .send(DbMessage::CurrentSequence { responder: tx })
            .await
            .is_err()
        {
            return 0;
        }
        rx.await.unwrap_or(0)
    }
}

fn start_db_actor(wasm_path: &str, log_path: &str) -> Result<DbHandle> {
    let (tx, mut rx) = mpsc::channel::<DbMessage>(100);
    let mut core = DatabaseCore::new(wasm_path, log_path)?;

    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            match msg {
                DbMessage::Commit { payload, responder } => {
                    let res = core.commit(payload);
                    let _ = responder.send(res);
                }
                DbMessage::Query { sku, responder } => {
                    let res = core.query(&sku);
                    let _ = responder.send(res);
                }
                DbMessage::GetEventsSince { since, responder } => {
                    let slice = core
                        .events
                        .iter()
                        .filter(|e| e.sequence > since)
                        .cloned()
                        .collect();
                    let _ = responder.send(slice);
                }
                DbMessage::SyncBatch { events, responder } => {
                    let res = core.apply_synced_batch(events);
                    let _ = responder.send(res);
                }
                DbMessage::CurrentSequence { responder } => {
                    let _ = responder.send(core.sequence);
                }
            }
        }
    });

    Ok(DbHandle { sender: tx })
}

// --- P2P EDGE SYNC WORKER ---

fn spawn_p2p_sync(db: DbHandle, peer_url: String) {
    tokio::spawn(async move {
        let client = reqwest::Client::new();
        // Resume from our own head so a restarted node does not re-pull the
        // whole peer log.
        let mut last_known_seq = db.current_sequence().await;

        loop {
            tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;

            // Poll peer for events we haven't seen yet
            let url = format!("{}/sync/events?since={}", peer_url, last_known_seq);
            if let Ok(res) = client.get(&url).send().await {
                if res.status().is_success() {
                    if let Ok(events) = res.json::<Vec<SequencedEvent>>().await {
                        if !events.is_empty() {
                            println!(
                                "📡 [P2P Sync] Pulled {} new event(s) from peer {}",
                                events.len(),
                                peer_url
                            );
                            if let Some(highest) = events.last().map(|e| e.sequence) {
                                match db.sync_batch(events).await {
                                    Ok(seq) => {
                                        last_known_seq = highest.max(seq);
                                        println!("   local sequence is now {}", last_known_seq);
                                    }
                                    Err(err) => {
                                        eprintln!("⚠️  [P2P Sync] rejected peer batch: {}", err);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    });
}

// --- HTTP API ---

#[derive(Parser, Debug)]
struct Cli {
    #[arg(short, long, default_value = "5000")]
    port: u16,
    #[arg(short, long, default_value = "ledger.log")]
    log: String,
    #[arg(short, long)]
    peer: Option<String>,
    #[arg(
        long,
        default_value = "target/wasm32-wasip2/release/inventory_lens.wasm"
    )]
    wasm: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let args = Cli::parse();

    let db = start_db_actor(&args.wasm, &args.log)?;

    // If a peer node is configured, launch the P2P synchronization loop
    if let Some(peer) = args.peer {
        println!("🌐 Starting P2P mesh link to: {}", peer);
        spawn_p2p_sync(db.clone(), peer);
    }

    let app = Router::new()
        .route("/events", post(append_event))
        .route("/query/{sku}", get(query_product))
        .route("/sync/events", get(get_sync_events))
        .with_state(db);

    let addr = format!("0.0.0.0:{}", args.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    println!("🚀 LensDB running on http://{}", addr);

    axum::serve(listener, app).await?;
    Ok(())
}

async fn append_event(
    State(db): State<DbHandle>,
    Json(payload): Json<serde_json::Value>,
) -> impl IntoResponse {
    match db.commit(payload).await {
        Ok(seq) => (
            StatusCode::CREATED,
            Json(serde_json::json!({ "status": "committed", "sequence": seq })),
        ),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": err })),
        ),
    }
}

async fn query_product(State(db): State<DbHandle>, Path(sku): Path<String>) -> impl IntoResponse {
    match db.query(sku).await {
        Some(product) => (StatusCode::OK, Json(serde_json::json!(product))),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Product not found" })),
        ),
    }
}

#[derive(Deserialize)]
struct SyncQuery {
    since: Option<u64>,
}

async fn get_sync_events(
    State(db): State<DbHandle>,
    axum::extract::Query(q): axum::extract::Query<SyncQuery>,
) -> impl IntoResponse {
    let since = q.since.unwrap_or(0);
    let events = db.get_events_since(since).await;
    Json(events)
}
