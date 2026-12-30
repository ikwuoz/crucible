use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Variant {
    Baseline,
    Buggy,
    Optimized,
}

impl Variant {
    pub fn from_env() -> Self {
        match std::env::var("DEMO_VARIANT")
            .unwrap_or_else(|_| "baseline".to_string())
            .to_lowercase()
            .as_str()
        {
            "buggy" => Self::Buggy,
            "optimized" | "fast" => Self::Optimized,
            _ => Self::Baseline,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Buggy => "buggy",
            Self::Optimized => "optimized",
        }
    }
}

#[derive(Debug, Clone)]
pub struct DemoConfig {
    pub db_path: PathBuf,
    pub variant: Variant,
    pub report_delay_ms: u64,
}

impl DemoConfig {
    pub fn from_env() -> Self {
        let variant = Variant::from_env();
        let default_delay = match variant {
            Variant::Baseline => 40,
            Variant::Buggy | Variant::Optimized => 0,
        };
        let report_delay_ms = std::env::var("DEMO_REPORT_DELAY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(default_delay);
        let db_path = std::env::var("DEMO_DB_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("demo.db"));

        Self {
            db_path,
            variant,
            report_delay_ms,
        }
    }
}

#[derive(Clone)]
struct AppState {
    db: Arc<Mutex<Connection>>,
    variant: Variant,
    report_delay_ms: u64,
}

#[derive(Debug, Deserialize)]
pub struct TransferRequest {
    pub from: String,
    pub to: String,
    pub amount: i64,
}

#[derive(Debug, Serialize)]
struct AccountSummary {
    name: String,
    balance: i64,
}

pub fn init_db(db_path: &Path) -> Result<Connection> {
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    let conn = Connection::open(db_path)
        .with_context(|| format!("failed to open SQLite DB at {}", db_path.display()))?;

    // Use DELETE journal mode so all committed state lives directly in the single `.db` file,
    // avoiding WAL sidecar tearing during mock CoW snapshots.
    conn.execute_batch(
        "
        PRAGMA journal_mode = DELETE;
        PRAGMA synchronous = FULL;
        PRAGMA busy_timeout = 5000;

        CREATE TABLE IF NOT EXISTS accounts (
            name TEXT PRIMARY KEY,
            balance INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS ledger_entries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            from_acct TEXT NOT NULL,
            to_acct TEXT NOT NULL,
            amount INTEGER NOT NULL,
            created_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        ",
    )?;

    let seeded: Option<String> = conn
        .query_row(
            "SELECT value FROM metadata WHERE key = 'expected_total'",
            [],
            |row| row.get(0),
        )
        .optional()?;

    if seeded.is_none() {
        let tx = conn.unchecked_transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO accounts (name, balance) VALUES ('alice', 10000), ('bob', 10000), ('charlie', 10000)",
            [],
        )?;
        tx.execute(
            "INSERT INTO metadata (key, value) VALUES ('expected_total', '30000')",
            [],
        )?;
        tx.commit()?;
    }

    Ok(conn)
}

pub fn build_router(config: DemoConfig) -> Result<Router> {
    let conn = init_db(&config.db_path)?;
    let state = AppState {
        db: Arc::new(Mutex::new(conn)),
        variant: config.variant,
        report_delay_ms: config.report_delay_ms,
    };

    Ok(Router::new()
        .route("/health", get(health))
        .route("/balance/{account}", get(get_balance))
        .route("/transfer", post(transfer))
        .route("/report", get(report))
        .route("/__invariant", get(invariant))
        .with_state(state))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

async fn health(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "status": "ok",
        "service": "demo-service",
        "variant": state.variant.as_str(),
    }))
}

async fn get_balance(
    State(state): State<AppState>,
    AxumPath(account): AxumPath<String>,
) -> (StatusCode, Json<Value>) {
    let db = Arc::clone(&state.db);
    let acct_clone = account.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<Option<i64>> {
        let conn = db.lock().map_err(|e| anyhow::anyhow!("db lock poisoned: {e}"))?;
        let bal = conn
            .query_row(
                "SELECT balance FROM accounts WHERE name = ?1",
                params![acct_clone],
                |row| row.get(0),
            )
            .optional()?;
        Ok(bal)
    })
    .await;

    match res {
        Ok(Ok(Some(balance))) => (
            StatusCode::OK,
            Json(json!({
                "account": account,
                "balance": balance,
                "timestamp": now_ms(),
            })),
        ),
        Ok(Ok(None)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "account not found", "account": account })),
        ),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "database error" })),
        ),
    }
}

async fn transfer(
    State(state): State<AppState>,
    Json(req): Json<TransferRequest>,
) -> (StatusCode, Json<Value>) {
    if req.amount <= 0 || req.from == req.to {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid transfer parameters" })),
        );
    }

    let db = Arc::clone(&state.db);
    let variant = state.variant;
    let from = req.from.clone();
    let to = req.to.clone();
    let amount = req.amount;
    let ts = now_ms();

    let res = tokio::task::spawn_blocking(move || -> Result<Result<(i64, i64), &'static str>> {
        let mut conn = db.lock().map_err(|e| anyhow::anyhow!("db lock poisoned: {e}"))?;
        let tx = conn.transaction()?;

        let from_bal: Option<i64> = tx
            .query_row(
                "SELECT balance FROM accounts WHERE name = ?1",
                params![from],
                |row| row.get(0),
            )
            .optional()?;
        let to_bal: Option<i64> = tx
            .query_row(
                "SELECT balance FROM accounts WHERE name = ?1",
                params![to],
                |row| row.get(0),
            )
            .optional()?;

        let (Some(from_bal), Some(to_bal)) = (from_bal, to_bal) else {
            return Ok(Err("account not found"));
        };

        // Buggy variant intentionally leaks 1 unit per transfer to trigger both diff oracle
        // mismatches and balance-conservation invariant violations.
        let debit = match variant {
            Variant::Buggy => amount + 1,
            Variant::Baseline | Variant::Optimized => amount,
        };

        if from_bal < debit {
            return Ok(Err("insufficient funds"));
        }

        let new_from = from_bal - debit;
        let new_to = to_bal + amount;

        tx.execute(
            "UPDATE accounts SET balance = ?1 WHERE name = ?2",
            params![new_from, from],
        )?;
        tx.execute(
            "UPDATE accounts SET balance = ?1 WHERE name = ?2",
            params![new_to, to],
        )?;
        tx.execute(
            "INSERT INTO ledger_entries (from_acct, to_acct, amount, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![from, to, amount, ts as i64],
        )?;

        tx.commit()?;
        Ok(Ok((new_from, new_to)))
    })
    .await;

    match res {
        Ok(Ok(Ok((from_balance, to_balance)))) => (
            StatusCode::OK,
            Json(json!({
                "status": "ok",
                "from": req.from,
                "to": req.to,
                "amount": req.amount,
                "from_balance": from_balance,
                "to_balance": to_balance,
                "request_id": Uuid::new_v4().to_string(),
                "timestamp": ts,
            })),
        ),
        Ok(Ok(Err(msg))) => (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "database error" })),
        ),
    }
}

async fn report(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    if state.report_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(state.report_delay_ms)).await;
    }

    let db = Arc::clone(&state.db);
    let res = tokio::task::spawn_blocking(move || -> Result<(i64, i64, i64, Vec<AccountSummary>)> {
        let conn = db.lock().map_err(|e| anyhow::anyhow!("db lock poisoned: {e}"))?;
        let (total_accounts, total_balance): (i64, i64) = conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(balance), 0) FROM accounts",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let transfer_count: i64 =
            conn.query_row("SELECT COUNT(*) FROM ledger_entries", [], |row| row.get(0))?;

        let mut stmt =
            conn.prepare("SELECT name, balance FROM accounts ORDER BY balance DESC, name ASC")?;
        let top_accounts = stmt
            .query_map([], |row| {
                Ok(AccountSummary {
                    name: row.get(0)?,
                    balance: row.get(1)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok((total_accounts, total_balance, transfer_count, top_accounts))
    })
    .await;

    match res {
        Ok(Ok((total_accounts, total_balance, transfer_count, top_accounts))) => (
            StatusCode::OK,
            Json(json!({
                "total_accounts": total_accounts,
                "total_balance": total_balance,
                "transfer_count": transfer_count,
                "top_accounts": top_accounts,
                "timestamp": now_ms(),
            })),
        ),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "database error" })),
        ),
    }
}

async fn invariant(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let db = Arc::clone(&state.db);
    let res = tokio::task::spawn_blocking(move || -> Result<(i64, i64, i64)> {
        let conn = db.lock().map_err(|e| anyhow::anyhow!("db lock poisoned: {e}"))?;
        let total_balance: i64 = conn.query_row(
            "SELECT COALESCE(SUM(balance), 0) FROM accounts",
            [],
            |row| row.get(0),
        )?;
        let expected_str: String = conn.query_row(
            "SELECT value FROM metadata WHERE key = 'expected_total'",
            [],
            |row| row.get(0),
        )?;
        let expected_total: i64 = expected_str.parse()?;
        let negative_accounts: i64 = conn.query_row(
            "SELECT COUNT(*) FROM accounts WHERE balance < 0",
            [],
            |row| row.get(0),
        )?;
        Ok((total_balance, expected_total, negative_accounts))
    })
    .await;

    match res {
        Ok(Ok((total_balance, expected_total, negative_accounts))) => {
            let ok = total_balance == expected_total && negative_accounts == 0;
            let status = if ok {
                StatusCode::OK
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            (
                status,
                Json(json!({
                    "ok": ok,
                    "total_balance": total_balance,
                    "expected_total": expected_total,
                    "negative_accounts": negative_accounts,
                })),
            )
        }
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": "database error" })),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    async fn start_demo(variant: Variant, report_delay_ms: u64) -> (String, TempDir) {
        let dir = TempDir::new().unwrap();
        let router = build_router(DemoConfig {
            db_path: dir.path().join("demo.db"),
            variant,
            report_delay_ms,
        })
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (format!("http://{addr}"), dir)
    }

    #[tokio::test]
    async fn baseline_transfer_conserves_balance_and_passes_invariant() {
        let (url, _dir) = start_demo(Variant::Baseline, 0).await;
        let client = reqwest::Client::new();

        let resp = client
            .post(format!("{url}/transfer"))
            .json(&json!({ "from": "alice", "to": "bob", "amount": 250 }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["from_balance"], 9750);
        assert_eq!(body["to_balance"], 10250);

        let inv = client
            .get(format!("{url}/__invariant"))
            .send()
            .await
            .unwrap();
        assert_eq!(inv.status(), StatusCode::OK);
        let inv_json: Value = inv.json().await.unwrap();
        assert_eq!(inv_json["ok"], true);
        assert_eq!(inv_json["total_balance"], 30000);
    }

    #[tokio::test]
    async fn buggy_variant_leaks_balance_and_fails_invariant() {
        let (url, _dir) = start_demo(Variant::Buggy, 0).await;
        let client = reqwest::Client::new();

        let resp = client
            .post(format!("{url}/transfer"))
            .json(&json!({ "from": "alice", "to": "bob", "amount": 100 }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["from_balance"], 9899); // leaked 1 unit!

        let inv = client
            .get(format!("{url}/__invariant"))
            .send()
            .await
            .unwrap();
        assert_eq!(inv.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let inv_json: Value = inv.json().await.unwrap();
        assert_eq!(inv_json["ok"], false);
        assert_eq!(inv_json["total_balance"], 29999);
    }
}
