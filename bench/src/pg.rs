//! The engine's Postgres work, from `pg_stat_statements` and the table
//! statistics.
//!
//! Each scenario starts from reset statistics and reads them when it ends,
//! so what is reported is the work that scenario made the engine do: per
//! statement, the calls, rows returned or written, shared buffers hit and
//! read, and WAL written; per table, the tuples read by sequential and index
//! scans and the tuples written. Statements are grouped into classes by verb
//! and main table (`select workflow_execution_journal`), which is stable
//! across engine versions where the exact SQL is not.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio_postgres::{Client, NoTls};

/// The table the engine keeps run journals in.
pub const JOURNAL_TABLE: &str = "workflow_execution_journal";

/// What one statement, or one class of statements, cost.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StatementStats {
    pub calls: u64,
    /// Rows returned or written.
    pub rows: u64,
    pub shared_blks_hit: u64,
    pub shared_blks_read: u64,
    pub shared_blks_dirtied: u64,
    pub shared_blks_written: u64,
    pub wal_bytes: u64,
    /// Server time spent executing, recorded but not compared: it is a laptop's.
    pub exec_ms: f64,
}

impl StatementStats {
    fn add(&mut self, other: &StatementStats) {
        self.calls += other.calls;
        self.rows += other.rows;
        self.shared_blks_hit += other.shared_blks_hit;
        self.shared_blks_read += other.shared_blks_read;
        self.shared_blks_dirtied += other.shared_blks_dirtied;
        self.shared_blks_written += other.shared_blks_written;
        self.wal_bytes += other.wal_bytes;
        self.exec_ms += other.exec_ms;
    }

    /// Shared buffers touched: hit plus read.
    pub fn blocks(&self) -> u64 {
        self.shared_blks_hit + self.shared_blks_read
    }
}

/// What one table saw.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableStats {
    pub seq_scan: u64,
    pub seq_tup_read: u64,
    pub idx_scan: u64,
    pub idx_tup_fetch: u64,
    pub n_tup_ins: u64,
    pub n_tup_upd: u64,
    pub n_tup_del: u64,
}

/// Everything read from Postgres for a scenario.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PgStats {
    /// Every statement, together.
    pub total: StatementStats,
    /// By class (verb and main table).
    pub classes: BTreeMap<String, StatementStats>,
    /// By table, only tables that saw something.
    pub tables: BTreeMap<String, TableStats>,
    /// The costliest statements by buffers touched, with their text, to
    /// see what a class is made of.
    pub top_statements: Vec<(String, StatementStats)>,
}

impl PgStats {
    /// Statements that read the journal.
    pub fn journal_reads(&self) -> StatementStats {
        self.classes
            .get(&format!("select {JOURNAL_TABLE}"))
            .cloned()
            .unwrap_or_default()
    }

    /// Statements that wrote anything (insert, update, delete).
    pub fn writes(&self) -> StatementStats {
        let mut total = StatementStats::default();
        for (class, stats) in &self.classes {
            if class.starts_with("insert ")
                || class.starts_with("update ")
                || class.starts_with("delete ")
            {
                total.add(stats);
            }
        }
        total
    }
}

/// A latency distribution, in milliseconds.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct Percentiles {
    pub count: u64,
    pub p50_ms: f64,
    pub p99_ms: f64,
    /// Absent from results written before it was measured.
    #[serde(default)]
    pub p999_ms: f64,
    pub max_ms: f64,
}

impl Percentiles {
    /// The distribution of `samples`, in milliseconds.
    pub fn of(mut samples: Vec<f64>) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        samples.sort_by(|a, b| a.total_cmp(b));
        let at = |q: f64| samples[((samples.len() - 1) as f64 * q).round() as usize];
        Self {
            count: samples.len() as u64,
            p50_ms: at(0.5),
            p99_ms: at(0.99),
            p999_ms: at(0.999),
            max_ms: samples[samples.len() - 1],
        }
    }
}

/// A connection to the bench's Postgres.
///
/// An engine that shards its runs over several databases has every one
/// given: latencies are read from all of them together, and the statement
/// and table statistics from the first.
pub struct Pg {
    client: Client,
    /// Every database, the first included.
    shards: Vec<Client>,
}

impl Pg {
    /// Connects to every database in `urls`; the first is the one whose
    /// statistics are read.
    pub async fn connect_all(urls: &[String]) -> Result<Self, String> {
        let mut shards = Vec::new();
        for url in urls {
            let (client, connection) = tokio_postgres::connect(url, NoTls)
                .await
                .map_err(|e| format!("could not connect to the bench database: {e}"))?;
            tokio::spawn(connection);
            client
                .batch_execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
                .await
                .map_err(|e| format!("pg_stat_statements is not available: {e}"))?;
            shards.push(client);
        }
        let first = urls.first().ok_or("no database given")?;
        let (client, connection) = tokio_postgres::connect(first, NoTls)
            .await
            .map_err(|e| format!("could not connect to the bench database: {e}"))?;
        tokio::spawn(connection);
        Ok(Self { client, shards })
    }

    /// The distribution of what `sql`, run on every database with
    /// `params`, returns as its one float8 column of milliseconds.
    async fn sampled(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Percentiles, String> {
        let mut samples = Vec::new();
        for shard in &self.shards {
            let rows = shard.query(sql, params).await.map_err(|e| e.to_string())?;
            samples.extend(rows.iter().filter_map(|row| row.get::<_, Option<f64>>(0)));
        }
        Ok(Percentiles::of(samples))
    }

    /// From each run of `task_queue` being submitted to its first
    /// activation, from the engine's rows on every database.
    pub async fn first_activations(&self, task_queue: &str) -> Result<Percentiles, String> {
        self.sampled(
            "SELECT (EXTRACT(EPOCH FROM (started_at - submitted_at)) * 1000)::float8 \
             FROM workflow_executions WHERE task_queue = $1 AND started_at IS NOT NULL",
            &[&task_queue],
        )
        .await
        .map_err(|e| format!("could not read first-activation waits: {e}"))
    }

    /// Forgets every statistic, so what is read next is only what follows.
    pub async fn reset(&self) -> Result<(), String> {
        // Table statistics reach the shared counters when a backend's
        // transaction ends, at most a second or so later: let the engine's
        // last statements land before forgetting them.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        for shard in &self.shards {
            shard
                .batch_execute("SELECT pg_stat_statements_reset(); SELECT pg_stat_reset();")
                .await
                .map_err(|e| format!("could not reset the statistics: {e}"))?;
        }
        Ok(())
    }

    /// How long the tasks of `task_queue` waited from being scheduled to being
    /// started, from the engine's own timestamps: what a worker sees as
    /// queueing delay.
    pub async fn schedule_to_start(&self, task_queue: &str) -> Result<Percentiles, String> {
        self.sampled(
            "SELECT (EXTRACT(EPOCH FROM (started_at - scheduled_at)) * 1000)::float8 \
             FROM task_executions WHERE task_queue = $1 AND started_at IS NOT NULL",
            &[&task_queue],
        )
        .await
        .map_err(|e| format!("could not read schedule-to-start times: {e}"))
    }

    /// For the runs of `fairness_key` on `task_queue`: how long their tasks
    /// waited from scheduled to started, and how long the runs waited from
    /// their start request to their first activation, from the engine's
    /// rows.
    pub async fn waits_of_key(
        &self,
        task_queue: &str,
        fairness_key: &str,
    ) -> Result<(Percentiles, Percentiles), String> {
        let percentiles = |row: tokio_postgres::Row| Percentiles {
            count: row.get::<_, i64>(0).max(0) as u64,
            p50_ms: row.get(1),
            p99_ms: row.get(2),
            max_ms: row.get(3),
            ..Default::default()
        };
        let summary = "SELECT COUNT(*)::bigint, \
                COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), 0)::float8, \
                COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), 0)::float8, \
                COALESCE(MAX(ms), 0)::float8 FROM ";
        let tasks = self
            .client
            .query_one(
                &format!(
                    "{summary}(SELECT EXTRACT(EPOCH FROM (started_at - scheduled_at)) * 1000 AS ms \
                     FROM task_executions \
                     WHERE task_queue = $1 AND fairness_key = $2 AND started_at IS NOT NULL) t"
                ),
                &[&task_queue, &fairness_key],
            )
            .await
            .map_err(|e| format!("could not read the key's task waits: {e}"))?;
        let first = self
            .client
            .query_one(
                &format!(
                    "{summary}(SELECT EXTRACT(EPOCH FROM (started_at - submitted_at)) * 1000 AS ms \
                     FROM workflow_executions \
                     WHERE task_queue = $1 AND fairness_key = $2 AND started_at IS NOT NULL) t"
                ),
                &[&task_queue, &fairness_key],
            )
            .await
            .map_err(|e| format!("could not read the key's first-activation waits: {e}"))?;
        Ok((percentiles(tasks), percentiles(first)))
    }

    /// For the runs of `fairness_key` on `task_queue`: from the start
    /// request to the run's completion, and from its last task's completion
    /// to the run's, from the engine's rows.
    pub async fn run_ends_of_key(
        &self,
        task_queue: &str,
        fairness_key: &str,
    ) -> Result<(Percentiles, Percentiles), String> {
        let summary = "SELECT COUNT(*)::bigint, \
                COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), 0)::float8, \
                COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), 0)::float8, \
                COALESCE(MAX(ms), 0)::float8 FROM ";
        let read = |sql: String| async move {
            let row = self
                .client
                .query_one(&sql, &[&task_queue, &fairness_key])
                .await
                .map_err(|e| format!("could not read the key's run ends: {e}"))?;
            Ok::<_, String>(Percentiles {
                count: row.get::<_, i64>(0).max(0) as u64,
                p50_ms: row.get(1),
                p99_ms: row.get(2),
                max_ms: row.get(3),
                ..Default::default()
            })
        };
        let whole = read(format!(
            "{summary}(SELECT EXTRACT(EPOCH FROM (completed_at - submitted_at)) * 1000 AS ms \
             FROM workflow_executions \
             WHERE task_queue = $1 AND fairness_key = $2 AND completed_at IS NOT NULL) t"
        ))
        .await?;
        let last = read(format!(
            "{summary}(SELECT EXTRACT(EPOCH FROM (w.completed_at - \
                 (SELECT MAX(te.completed_at) FROM task_executions te \
                  WHERE te.workflow_id = w.id))) * 1000 AS ms \
             FROM workflow_executions w \
             WHERE w.task_queue = $1 AND w.fairness_key = $2 AND w.completed_at IS NOT NULL) t \
             WHERE ms IS NOT NULL"
        ))
        .await?;
        Ok((whole, last))
    }

    /// For the runs of `fairness_key` on `task_queue`: from each task's
    /// completion to the run's next task being scheduled, which is the
    /// activation in between, from its wait for a claim or a fence slot to
    /// its completion.
    pub async fn activation_gaps_of_key(
        &self,
        task_queue: &str,
        fairness_key: &str,
    ) -> Result<Percentiles, String> {
        let row = self
            .client
            .query_one(
                "SELECT COUNT(*)::bigint, \
                        COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), 0)::float8, \
                        COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), 0)::float8, \
                        COALESCE(MAX(ms), 0)::float8 \
                 FROM (SELECT EXTRACT(EPOCH FROM (LEAD(scheduled_at) OVER w - completed_at)) * 1000 AS ms \
                       FROM task_executions \
                       WHERE task_queue = $1 AND fairness_key = $2 \
                       WINDOW w AS (PARTITION BY workflow_id ORDER BY scheduled_at)) t \
                 WHERE ms IS NOT NULL",
                &[&task_queue, &fairness_key],
            )
            .await
            .map_err(|e| format!("could not read the key's activation gaps: {e}"))?;
        Ok(Percentiles {
            count: row.get::<_, i64>(0).max(0) as u64,
            p50_ms: row.get(1),
            p99_ms: row.get(2),
            max_ms: row.get(3),
            ..Default::default()
        })
    }

    /// Reads what the engine did since the last reset.
    pub async fn read(&self) -> Result<PgStats, String> {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let rows = self
            .client
            .query(
                "SELECT s.query, s.calls, s.rows, s.shared_blks_hit, s.shared_blks_read, \
                        s.shared_blks_dirtied, s.shared_blks_written, s.wal_bytes::bigint, \
                        s.total_exec_time \
                 FROM pg_stat_statements s \
                 JOIN pg_database d ON d.oid = s.dbid \
                 WHERE d.datname = current_database() \
                   AND s.query NOT ILIKE '%pg_stat%' \
                   AND s.query NOT ILIKE '%pg_database%'",
                &[],
            )
            .await
            .map_err(|e| format!("could not read pg_stat_statements: {e}"))?;
        let mut stats = PgStats::default();
        let mut all = Vec::new();
        for row in rows {
            let query: String = row.get(0);
            let n = |i: usize| row.get::<_, i64>(i).max(0) as u64;
            let statement = StatementStats {
                calls: n(1),
                rows: n(2),
                shared_blks_hit: n(3),
                shared_blks_read: n(4),
                shared_blks_dirtied: n(5),
                shared_blks_written: n(6),
                wal_bytes: row.get::<_, Option<i64>>(7).unwrap_or(0).max(0) as u64,
                exec_ms: row.get(8),
            };
            stats.total.add(&statement);
            stats
                .classes
                .entry(classify(&query))
                .or_default()
                .add(&statement);
            all.push((query, statement));
        }
        all.sort_by_key(|(_, s)| std::cmp::Reverse(s.blocks()));
        stats.top_statements = all
            .into_iter()
            .take(8)
            .map(|(query, s)| (shorten(&query), s))
            .collect();

        let tables = self
            .client
            .query(
                "SELECT relname, seq_scan, seq_tup_read, COALESCE(idx_scan, 0), \
                        COALESCE(idx_tup_fetch, 0), n_tup_ins, n_tup_upd, n_tup_del \
                 FROM pg_stat_user_tables",
                &[],
            )
            .await
            .map_err(|e| format!("could not read the table statistics: {e}"))?;
        for row in tables {
            let n = |i: usize| row.get::<_, i64>(i).max(0) as u64;
            let table = TableStats {
                seq_scan: n(1),
                seq_tup_read: n(2),
                idx_scan: n(3),
                idx_tup_fetch: n(4),
                n_tup_ins: n(5),
                n_tup_upd: n(6),
                n_tup_del: n(7),
            };
            let touched = table.seq_scan
                + table.idx_scan
                + table.n_tup_ins
                + table.n_tup_upd
                + table.n_tup_del;
            if touched > 0 {
                stats.tables.insert(row.get(0), table);
            }
        }
        Ok(stats)
    }
}

/// A statement's class: its verb and the first table it names.
pub fn classify(query: &str) -> String {
    let lower = query.to_ascii_lowercase();
    let words: Vec<&str> = lower
        .split(|c: char| c.is_whitespace() || c == '(' || c == ')' || c == ',' || c == ';')
        .filter(|w| !w.is_empty())
        .collect();
    let verb = words
        .iter()
        .find(|w| {
            matches!(
                **w,
                "select" | "insert" | "update" | "delete" | "begin" | "commit" | "rollback"
            )
        })
        .copied()
        .unwrap_or_else(|| words.first().copied().unwrap_or("other"));
    let target = match verb {
        "insert" => after(&words, "into"),
        "update" => after(&words, "update"),
        "delete" | "select" => after(&words, "from"),
        _ => None,
    };
    match target {
        Some(table) => format!("{verb} {}", table.trim_matches('"')),
        None => verb.to_string(),
    }
}

fn after<'a>(words: &[&'a str], keyword: &str) -> Option<&'a str> {
    let position = words.iter().position(|w| *w == keyword)?;
    words
        .get(position + 1)
        .copied()
        .map(|table| table.rsplit('.').next().unwrap_or(table))
        .filter(|table| {
            table
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '"')
        })
}

fn shorten(query: &str) -> String {
    let flat: String = query.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.len() > 160 {
        let mut end = 160;
        while !flat.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}…", &flat[..end])
    } else {
        flat
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn percentiles_of_samples() {
        let p = super::Percentiles::of((1..=100).map(f64::from).collect());
        assert_eq!(p.count, 100);
        assert_eq!(p.p50_ms, 51.0);
        assert_eq!(p.p99_ms, 99.0);
        assert_eq!(p.max_ms, 100.0);
        assert_eq!(super::Percentiles::of(Vec::new()).count, 0);
    }

    use super::classify;

    #[test]
    fn statements_are_classed_by_verb_and_table() {
        assert_eq!(
            classify("SELECT entry_id, x FROM workflow_execution_journal WHERE a = $1"),
            "select workflow_execution_journal"
        );
        assert_eq!(
            classify("INSERT INTO public.task_executions (a) VALUES ($1)"),
            "insert task_executions"
        );
        assert_eq!(
            classify("UPDATE workflow_executions SET a = $1"),
            "update workflow_executions"
        );
        assert_eq!(
            classify("WITH c AS (SELECT id FROM task_executions) UPDATE task_executions SET x = 1"),
            "select task_executions"
        );
        assert_eq!(classify("BEGIN"), "begin");
    }
}
