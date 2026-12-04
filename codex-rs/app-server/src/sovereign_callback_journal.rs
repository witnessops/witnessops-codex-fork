//! Local, cleanup-only storage shared by the foreground read-head server and owner.
//! Every transition commits before its caller may dispatch, spawn or acknowledge.
use codex_app_server_protocol::DynamicToolCallResponse;
use codex_app_server_protocol::DynamicToolCleanupIdentity;
use codex_app_server_protocol::RequestId;
use sha2::Digest;
use sha2::Sha256;
use sqlx::SqlitePool;
use std::io;
use std::path::Path;
use uuid::Uuid;

#[derive(Clone)]
pub struct CallbackJournal(SqlitePool);

/// Operator-visible readback of one persisted attempt. Contains no bearer token or digest.
#[derive(serde::Serialize)]
pub struct CallbackRecoveryReport {
    pub thread_id: String,
    pub turn_id: String,
    pub call_id: String,
    pub server_generation: Uuid,
    pub request_id: RequestId,
    pub state: String,
    pub cleanup_result: Option<DynamicToolCallResponse>,
}

#[derive(serde::Serialize)]
pub struct CallbackReference {
    pub turn_id: String,
    pub call_id: String,
    pub state: String,
}

fn held() -> io::Error {
    io::Error::other("Sovereign callback recovery is on HOLD")
}

/// The private subdirectory also protects SQLite's rollback journal. The database
/// never contains the bearer capability, only its digest.
#[cfg(unix)]
fn journal_path(home: &Path, create: bool) -> io::Result<std::path::PathBuf> {
    use std::fs;
    use std::os::unix::fs::DirBuilderExt;
    use std::os::unix::fs::MetadataExt;
    // The operator's Codex home owns the registry. A group-writable parent
    // would allow replacing the entire private directory between connections.
    let parent = fs::metadata(home)?;
    // SAFETY: geteuid has no preconditions.
    let owner = unsafe { libc::geteuid() };
    if !home.is_absolute()
        || !parent.is_dir()
        || parent.uid() != owner
        || parent.mode() & 0o022 != 0
    {
        return Err(held());
    }
    let dir = home.join("sovereign-callbacks");
    if create {
        match fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => fs::File::open(home)?.sync_all()?,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e),
        }
    }
    let metadata = fs::symlink_metadata(&dir)?;
    if !metadata.is_dir() || metadata.mode() & 0o077 != 0 || metadata.uid() != owner {
        return Err(held());
    }
    let db = dir.join("recovery.sqlite");
    if let Ok(meta) = fs::symlink_metadata(&db)
        && (!meta.is_file() || meta.nlink() != 1 || meta.uid() != metadata.uid())
    {
        return Err(held());
    }
    Ok(db)
}

#[cfg(not(unix))]
fn journal_path(_: &Path, _: bool) -> io::Result<std::path::PathBuf> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "read_head requires Linux",
    ))
}

impl CallbackJournal {
    pub async fn open(home: &Path) -> io::Result<Self> {
        let db = journal_path(home, /*create*/ true)?;
        let pool = codex_state::SqliteConfig::open_callback_journal(&db, /*create*/ true)
            .await
            .map_err(|_| held())?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS callback_v1 (
                thread TEXT NOT NULL,
                turn TEXT NOT NULL,
                call TEXT NOT NULL,
                generation TEXT NOT NULL,
                request TEXT NOT NULL,
                digest BLOB UNIQUE NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('issued', 'claimed', 'cleaned', 'accepted')),
                response TEXT,
                PRIMARY KEY(thread, turn, call),
                UNIQUE(generation, request)
            )",
        )
        .execute(&pool)
        .await
        .map_err(|_| held())?;
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS callback_v1_recovery ON callback_v1(generation,state)",
        )
        .execute(&pool)
        .await
        .map_err(|_| held())?;
        Ok(Self(pool))
    }

    /// Attach the native owner to the journal already initialized by its local
    /// server. A different Codex home or an older server must fail before execution.
    pub async fn open_for_owner(home: &Path) -> io::Result<Self> {
        let db = journal_path(home, /*create*/ false)?;
        let pool = codex_state::SqliteConfig::open_callback_journal(&db, /*create*/ false)
            .await
            .map_err(|_| held())?;
        sqlx::query("SELECT generation, request, digest, state, response FROM callback_v1 LIMIT 0")
            .execute(&pool)
            .await
            .map_err(|_| held())?;
        Ok(Self(pool))
    }

    /// Open an existing journal read-only. This works independently of the original
    /// processes, and never reconstructs an owner, delivers a result or claims a call.
    pub async fn inspect(
        home: &Path,
        thread: &str,
        turn: &str,
        call: &str,
    ) -> io::Result<CallbackRecoveryReport> {
        let pool = inspection_pool(home).await?;
        let row: Option<(String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT generation, request, state, response FROM callback_v1
             WHERE thread = ? AND turn = ? AND call = ?",
        )
        .bind(thread)
        .bind(turn)
        .bind(call)
        .fetch_optional(&pool)
        .await
        .map_err(|_| held())?;
        let (generation, request, state, result) = row.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "no such Sovereign callback attempt",
            )
        })?;
        let cleanup_result = decode_receipt(result)?;
        match (state.as_str(), cleanup_result.is_some()) {
            ("issued" | "claimed", false) | ("cleaned" | "accepted", true) => (),
            _ => return Err(held()),
        }
        Ok(CallbackRecoveryReport {
            thread_id: thread.into(),
            turn_id: turn.into(),
            call_id: call.into(),
            server_generation: Uuid::parse_str(&generation).map_err(|_| held())?,
            request_id: serde_json::from_str(&request).map_err(|_| held())?,
            state,
            cleanup_result,
        })
    }

    pub async fn list_thread(home: &Path, thread: &str) -> io::Result<Vec<CallbackReference>> {
        let pool = inspection_pool(home).await?;
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT turn, call, state FROM callback_v1 WHERE thread = ? ORDER BY rowid DESC LIMIT 100"
        ).bind(thread).fetch_all(&pool).await.map_err(|_| held())?;
        Ok(rows
            .into_iter()
            .map(|(turn_id, call_id, state)| CallbackReference {
                turn_id,
                call_id,
                state,
            })
            .collect())
    }

    pub(crate) async fn reserve(
        &self,
        generation: Uuid,
        id: &DynamicToolCleanupIdentity,
    ) -> io::Result<()> {
        // Serialize admission across processes. Unconfirmed callbacks from a previous
        // generation keep this thread on HOLD. A logical call ID is consumed forever.
        let rows = sqlx::query(
            "INSERT INTO callback_v1(thread, turn, call, generation, request, digest, state)
             SELECT ?, ?, ?, ?, ?, ?, 'issued'
             WHERE NOT EXISTS (
                 SELECT 1 FROM callback_v1 WHERE thread = ? AND generation <> ?
                     AND state IN ('issued', 'claimed')
             ) AND (SELECT count(*) FROM callback_v1 WHERE state <> 'accepted') < ?",
        )
        .bind(&id.thread_id)
        .bind(&id.turn_id)
        .bind(&id.call_id)
        .bind(generation.to_string())
        .bind(request_key(id)?)
        .bind(digest(id))
        .bind(&id.thread_id)
        .bind(generation.to_string())
        .bind(crate::DYNAMIC_TOOL_RECOVERY_RECORD_LIMIT as i64)
        .execute(&self.0)
        .await
        .map_err(|_| held())?
        .rows_affected();
        applied(rows)
    }

    /// Claim once before execution; opening a journal confers no execution authority.
    pub async fn claim(&self, id: &DynamicToolCleanupIdentity) -> io::Result<()> {
        let rows = sqlx::query(
            "UPDATE callback_v1 SET state = 'claimed'
             WHERE thread = ? AND turn = ? AND call = ? AND request = ? AND digest = ?
                 AND state = 'issued'",
        )
        .bind(&id.thread_id)
        .bind(&id.turn_id)
        .bind(&id.call_id)
        .bind(request_key(id)?)
        .bind(digest(id))
        .execute(&self.0)
        .await
        .map_err(|_| held())?
        .rows_affected();
        applied(rows)
    }

    pub async fn record_cleanup(
        &self,
        id: &DynamicToolCleanupIdentity,
        response: &DynamicToolCallResponse,
    ) -> io::Result<()> {
        let value = encode_receipt(response)?;
        // The first complete result is immutable, including after acknowledgement.
        let rows = sqlx::query(
            "UPDATE callback_v1
             SET response = ?, state = CASE WHEN state = 'accepted' THEN state ELSE 'cleaned' END
             WHERE thread = ? AND turn = ? AND call = ? AND request = ? AND digest = ?
                 AND (response IS NULL OR response = ?)",
        )
        .bind(&value)
        .bind(&id.thread_id)
        .bind(&id.turn_id)
        .bind(&id.call_id)
        .bind(request_key(id)?)
        .bind(digest(id))
        .bind(&value)
        .execute(&self.0)
        .await
        .map_err(|_| held())?
        .rows_affected();
        applied(rows)
    }

    pub(crate) async fn accept(
        &self,
        generation: Uuid,
        id: &DynamicToolCleanupIdentity,
    ) -> io::Result<()> {
        let rows = sqlx::query(
            "UPDATE callback_v1 SET state = 'accepted'
             WHERE generation = ? AND thread = ? AND turn = ? AND call = ? AND request = ?
                 AND digest = ? AND state IN ('cleaned', 'accepted')",
        )
        .bind(generation.to_string())
        .bind(&id.thread_id)
        .bind(&id.turn_id)
        .bind(&id.call_id)
        .bind(request_key(id)?)
        .bind(digest(id))
        .execute(&self.0)
        .await
        .map_err(|_| held())?
        .rows_affected();
        applied(rows)
    }

    pub(crate) async fn receipt(
        &self,
        generation: Uuid,
        id: &DynamicToolCleanupIdentity,
    ) -> io::Result<Option<DynamicToolCallResponse>> {
        let value: Option<String> = sqlx::query_scalar(
            "SELECT response FROM callback_v1
             WHERE generation = ? AND thread = ? AND turn = ? AND call = ?
                 AND request = ? AND digest = ?",
        )
        .bind(generation.to_string())
        .bind(&id.thread_id)
        .bind(&id.turn_id)
        .bind(&id.call_id)
        .bind(request_key(id)?)
        .bind(digest(id))
        .fetch_one(&self.0)
        .await
        .map_err(|_| held())?;
        decode_receipt(value)
    }

    pub(crate) async fn ready_requests(&self, generation: Uuid) -> io::Result<Vec<RequestId>> {
        let requests: Vec<String> = sqlx::query_scalar(
            "SELECT request FROM callback_v1 WHERE generation = ? AND state = 'cleaned'
             ORDER BY rowid",
        )
        .bind(generation.to_string())
        .fetch_all(&self.0)
        .await
        .map_err(|_| held())?;
        requests
            .iter()
            .map(|value| serde_json::from_str(value).map_err(|_| held()))
            .collect()
    }

    pub(crate) async fn previous(&self, current: Uuid) -> io::Result<(i64, i64)> {
        sqlx::query_as(
            "SELECT count(*) FILTER(WHERE state IN ('issued','claimed')),
                    count(*) FILTER(WHERE state = 'cleaned')
             FROM callback_v1 WHERE generation <> ?",
        )
        .bind(current.to_string())
        .fetch_one(&self.0)
        .await
        .map_err(|_| held())
    }
}

async fn inspection_pool(home: &Path) -> io::Result<SqlitePool> {
    let db = journal_path(home, /*create*/ false)?;
    let absolute_home = codex_utils_absolute_path::AbsolutePathBuf::from_absolute_path(home)?;
    let config = codex_state::SqliteConfig::from_sqlite_home_with_nfs_enforcement(
        absolute_home,
        /*enforce_delete_on_nfs*/ false,
    );
    config
        .open_read_only_pool(&db, Some(std::time::Duration::from_secs(3)))
        .await
        .map_err(|_| held())
}

fn decode_receipt(value: Option<String>) -> io::Result<Option<DynamicToolCallResponse>> {
    value
        .map(|s| {
            let response = serde_json::from_str(&s).map_err(|_| held())?;
            encode_receipt(&response)?;
            Ok(response)
        })
        .transpose()
}

// A recovered receipt passes the same content checks as a live protocol response.
fn encode_receipt(response: &DynamicToolCallResponse) -> io::Result<String> {
    if !response.cleanup_complete {
        return Err(held());
    }
    let value = serde_json::to_value(response).map_err(|_| held())?;
    let encoded = serde_json::to_string(response).map_err(|_| held())?;
    if encoded.len() > 16_384 || crate::dynamic_tools::decode_response(value).1.is_some() {
        return Err(held());
    }
    Ok(encoded)
}

fn digest(id: &DynamicToolCleanupIdentity) -> Vec<u8> {
    Sha256::digest(id.capability.as_bytes()).to_vec()
}
fn request_key(id: &DynamicToolCleanupIdentity) -> io::Result<String> {
    serde_json::to_string(&id.request_id).map_err(|_| held())
}
fn applied(rows: u64) -> io::Result<()> {
    if rows == 1 { Ok(()) } else { Err(held()) }
}

#[cfg(test)]
mod tests;
