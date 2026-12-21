//! The suite's results: the JSON file, its markdown summary, and the
//! comparison of two results.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::scenarios::ScenarioResult;

/// One run of the suite.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Results {
    pub label: String,
    /// Where it ran and on what: the engine image and revision, this
    /// checkout's revision, the machine.
    pub meta: BTreeMap<String, String>,
    pub scenarios: Vec<Scenario>,
}

/// A scenario's measurements, and the numbers derived from them that are
/// compared.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Scenario {
    /// The headline numbers, each named for what it counts and per what.
    pub derived: BTreeMap<String, f64>,
    #[serde(flatten)]
    pub result: ScenarioResult,
}

fn ratio(a: u64, b: u64) -> f64 {
    if b == 0 {
        0.0
    } else {
        a as f64 / b as f64
    }
}

/// The numbers compared across runs, from a scenario's measurements.
pub fn derive(result: &ScenarioResult) -> BTreeMap<String, f64> {
    let mut d = BTreeMap::new();
    let busy = &result.busy;
    let worker = &busy.worker;
    let rpc = &busy.rpc;
    let pg = &result.pg;
    let activations = worker.activations;
    // A scenario with several worker processes measures one; the others'
    // activations count towards what the engine did per activation.
    let peers = result.peers_rpc.clone().unwrap_or_default();
    let all_activations = activations + peers.activations_claimed();
    let tasks = worker.tasks;
    let journal = pg.journal_reads();
    let writes = pg.writes();
    let polls = rpc.workflow_polls();
    let all_polls = polls.plus(&peers.workflow_polls());
    let heartbeats = rpc.method("RecordTaskHeartbeat");

    d.insert("success_rate".into(), result.success_rate);
    d.insert("activations".into(), activations as f64);
    d.insert("tasks".into(), tasks as f64);
    d.insert("rpc_calls".into(), rpc.total_calls() as f64);
    // Of every worker process: one process's share of a scenario's
    // activations varies from run to run, and its empty polls with it.
    d.insert(
        "rpc_per_activation".into(),
        ratio(rpc.total_calls() + peers.total_calls(), all_activations),
    );
    d.insert("rpc_per_task".into(), ratio(rpc.total_calls(), tasks));
    d.insert(
        "rpc_errors".into(),
        rpc.methods.values().map(|m| m.errors).sum::<u64>() as f64,
    );
    d.insert(
        "empty_polls".into(),
        rpc.methods
            .iter()
            .filter(|(name, _)| name.starts_with("Poll"))
            .map(|(_, m)| m.calls - m.with_work)
            .sum::<u64>() as f64,
    );
    d.insert(
        "worker_connections".into(),
        rpc.peak_open_connections as f64,
    );
    d.insert("pg_rows".into(), pg.total.rows as f64);
    d.insert("pg_blocks".into(), pg.total.blocks() as f64);
    d.insert("pg_calls".into(), pg.total.calls as f64);
    d.insert("pg_wal_bytes".into(), pg.total.wal_bytes as f64);
    d.insert("pg_write_rows".into(), writes.rows as f64);
    d.insert("journal_rows_read".into(), journal.rows as f64);
    d.insert("journal_blocks".into(), journal.blocks() as f64);
    d.insert(
        "journal_rows_per_activation".into(),
        ratio(journal.rows, all_activations),
    );
    d.insert(
        "pg_blocks_per_activation".into(),
        ratio(pg.total.blocks(), all_activations),
    );
    d.insert(
        "pg_wal_bytes_per_activation".into(),
        ratio(pg.total.wal_bytes, all_activations),
    );
    d.insert(
        "activation_bytes".into(),
        ratio(all_polls.response_bytes, all_polls.items),
    );
    d.insert(
        "journal_entries_per_activation".into(),
        ratio(all_polls.journal_entries, all_polls.items),
    );
    d.insert(
        "partial_activation_share".into(),
        ratio(all_polls.partial, all_polls.items),
    );
    d.insert(
        "worker_cpu_us_per_activation".into(),
        ratio(worker.cpu_us, activations),
    );
    d.insert("worker_cpu_us_per_task".into(), ratio(worker.cpu_us, tasks));
    // Allocations, the live heap and tokio tasks are counted by the Rust
    // worker alone; a worker in another language reports none, and a 0
    // would read as a measurement.
    if worker.allocations > 0 {
        d.insert(
            "worker_allocs_per_activation".into(),
            ratio(worker.allocations, activations),
        );
        d.insert(
            "worker_alloc_bytes_per_activation".into(),
            ratio(worker.allocated_bytes, activations),
        );
        d.insert(
            "worker_allocs_per_task".into(),
            ratio(worker.allocations, tasks),
        );
        d.insert(
            "worker_peak_heap_bytes".into(),
            worker.peak_live_heap_bytes as f64,
        );
        d.insert(
            "worker_peak_tokio_tasks".into(),
            worker.peak_tokio_alive_tasks as f64,
        );
    }
    d.insert("worker_max_rss_bytes".into(), worker.max_rss_bytes as f64);
    d.insert(
        "claimed_waiting_peak_tasks".into(),
        result.claimed_waiting.peak_tasks as f64,
    );
    d.insert(
        "claimed_waiting_peak_activations".into(),
        result.claimed_waiting.peak_activations as f64,
    );
    d.insert("heartbeat_rpcs".into(), heartbeats.calls as f64);
    if busy.secs > 0.0 {
        d.insert(
            "heartbeat_rpcs_per_s".into(),
            heartbeats.calls as f64 / busy.secs,
        );
    }
    if heartbeats.calls > 0 {
        let task_writes: u64 = pg
            .classes
            .iter()
            .filter(|(class, _)| class.as_str() == "update task_executions")
            .map(|(_, s)| s.calls)
            .sum();
        d.insert(
            "task_updates_per_heartbeat".into(),
            ratio(task_writes, heartbeats.calls),
        );
    }
    if let Some(idle) = &result.idle {
        if idle.secs > 0.0 {
            d.insert(
                "idle_rpc_per_s".into(),
                idle.rpc.total_calls() as f64 / idle.secs,
            );
            d.insert(
                "idle_cpu_us_per_s".into(),
                idle.worker.cpu_us as f64 / idle.secs,
            );
        }
        d.insert("idle_heap_bytes".into(), idle.worker.live_heap_bytes as f64);
        d.insert(
            "idle_tokio_tasks".into(),
            idle.worker.tokio_alive_tasks as f64,
        );
        if let Some(last) = result.idle_windows.last().filter(|w| w.rss_bytes > 0) {
            d.insert("idle_rss_bytes".into(), last.rss_bytes as f64);
        }
        if !result.idle_windows.is_empty() {
            d.insert("idle_climbing".into(), result.idle_climbing.len() as f64);
        }
    }
    if let Some(startup) = &result.startup {
        d.insert("startup_cpu_ms".into(), startup.cpu_us as f64 / 1000.0);
        d.insert("startup_secs".into(), startup.secs);
    }
    if let Some(t) = &result.throughput {
        d.insert("runs_per_s".into(), t.runs_per_s);
        d.insert("tasks_per_s".into(), t.tasks_per_s);
        d.insert("worker_processes".into(), f64::from(t.worker_processes));
        d.insert("end_to_end_p50_ms".into(), t.end_to_end.p50_ms);
        d.insert("end_to_end_p99_ms".into(), t.end_to_end.p99_ms);
        d.insert(
            "schedule_to_start_p50_ms".into(),
            t.schedule_to_start.p50_ms,
        );
        d.insert(
            "schedule_to_start_p99_ms".into(),
            t.schedule_to_start.p99_ms,
        );
        // Measured from when p99.9 and first activations were: a count of
        // 0 is a result from before.
        if t.end_to_end.count > 0 {
            d.insert("end_to_end_p999_ms".into(), t.end_to_end.p999_ms);
        }
        if t.schedule_to_start.count > 0 && t.schedule_to_start.p999_ms > 0.0 {
            d.insert(
                "schedule_to_start_p999_ms".into(),
                t.schedule_to_start.p999_ms,
            );
        }
        if t.first_activation.count > 0 {
            d.insert("first_activation_p50_ms".into(), t.first_activation.p50_ms);
            d.insert("first_activation_p99_ms".into(), t.first_activation.p99_ms);
            d.insert(
                "first_activation_p999_ms".into(),
                t.first_activation.p999_ms,
            );
        }
    }
    if let Some(f) = &result.fairness {
        d.insert("busy_p50_ms".into(), f.busy.p50_ms);
        d.insert("busy_p99_ms".into(), f.busy.p99_ms);
        d.insert("quiet_p50_ms".into(), f.quiet.p50_ms);
        d.insert("quiet_p99_ms".into(), f.quiet.p99_ms);
        d.insert("quiet_slowdown".into(), f.quiet_slowdown);
        d.insert("busy_task_wait_p50_ms".into(), f.busy_task_wait.p50_ms);
        d.insert("quiet_task_wait_p50_ms".into(), f.quiet_task_wait.p50_ms);
        d.insert(
            "busy_first_activation_p50_ms".into(),
            f.busy_first_activation.p50_ms,
        );
        d.insert(
            "quiet_first_activation_p50_ms".into(),
            f.quiet_first_activation.p50_ms,
        );
        d.insert(
            "busy_activation_gap_p50_ms".into(),
            f.busy_activation_gap.p50_ms,
        );
        d.insert(
            "quiet_activation_gap_p50_ms".into(),
            f.quiet_activation_gap.p50_ms,
        );
        d.insert("quiet_run_p50_ms".into(), f.quiet_run.p50_ms);
        d.insert(
            "quiet_last_activation_p50_ms".into(),
            f.quiet_last_activation.p50_ms,
        );
    }
    d.retain(|_, v| v.is_finite());
    d
}

/// How close a sustained load on several worker processes comes to growing
/// with them: its runs/s over the processes times the runs/s of the
/// one-process scenario it scales from, when that one ran in the same suite.
/// 1.0 is linear scaling.
pub fn add_scaling(results: &mut Results) {
    let rates: BTreeMap<String, f64> = results
        .scenarios
        .iter()
        .filter_map(|s| {
            Some((
                s.result.name.clone(),
                s.result.throughput.as_ref()?.runs_per_s,
            ))
        })
        .collect();
    for scenario in &mut results.scenarios {
        let Some(t) = &scenario.result.throughput else {
            continue;
        };
        let Some(base) = t.scales_from.as_ref().and_then(|b| rates.get(b)) else {
            continue;
        };
        let linear = base * f64::from(t.worker_processes);
        if linear > 0.0 {
            scenario
                .derived
                .insert("scaling_efficiency".into(), t.runs_per_s / linear);
        }
    }
}

/// The columns of the summary, per scenario.
const SUMMARY: &[(&str, &str)] = &[
    ("success_rate", "success"),
    ("activations", "activations"),
    ("tasks", "tasks"),
    ("rpc_per_activation", "RPCs/activation"),
    ("journal_rows_read", "journal rows read"),
    ("journal_rows_per_activation", "journal rows/activation"),
    ("pg_blocks_per_activation", "PG blocks/activation"),
    ("activation_bytes", "bytes/activation"),
    ("partial_activation_share", "partial activations"),
    ("worker_cpu_us_per_activation", "worker CPU µs/activation"),
    ("worker_allocs_per_activation", "allocs/activation"),
];

const TASK_SUMMARY: &[(&str, &str)] = &[
    ("success_rate", "success"),
    ("tasks", "tasks"),
    ("rpc_per_task", "RPCs/task"),
    ("heartbeat_rpcs_per_s", "heartbeat RPCs/s"),
    ("task_updates_per_heartbeat", "task row updates/heartbeat"),
    ("claimed_waiting_peak_tasks", "peak claimed-not-started"),
    ("worker_cpu_us_per_task", "worker CPU µs/task"),
    ("worker_allocs_per_task", "allocs/task"),
    ("worker_peak_heap_bytes", "peak heap bytes"),
    ("worker_peak_tokio_tasks", "peak tokio tasks"),
];

/// The markdown summary of one run of the suite.
pub fn summary(results: &Results) -> String {
    let mut out = format!("# Benchmark: {}\n\n", results.label);
    for (key, value) in &results.meta {
        out.push_str(&format!("- {key}: `{value}`\n"));
    }
    let workflow: Vec<&Scenario> = results
        .scenarios
        .iter()
        .filter(|s| s.result.busy.worker.activations > 0 && s.result.throughput.is_none())
        .collect();
    let sustained: Vec<&Scenario> = results
        .scenarios
        .iter()
        .filter(|s| s.result.throughput.is_some())
        .collect();
    let task_only: Vec<&Scenario> = results
        .scenarios
        .iter()
        .filter(|s| s.result.busy.worker.activations == 0)
        .collect();
    out.push_str("\n## Workflow workloads\n\n");
    out.push_str(&table(&workflow, SUMMARY));
    if !sustained.is_empty() {
        out.push_str("\n## Sustained load\n\n");
        out.push_str(&table(
            &sustained,
            &[
                ("success_rate", "success"),
                ("runs_per_s", "runs/s"),
                ("tasks_per_s", "tasks/s"),
                ("worker_processes", "processes"),
                ("scaling_efficiency", "scaling efficiency"),
                ("end_to_end_p50_ms", "end-to-end p50 ms"),
                ("end_to_end_p99_ms", "end-to-end p99 ms"),
                ("end_to_end_p999_ms", "end-to-end p99.9 ms"),
                ("first_activation_p50_ms", "first activation p50 ms"),
                ("first_activation_p99_ms", "first activation p99 ms"),
                ("first_activation_p999_ms", "first activation p99.9 ms"),
                ("schedule_to_start_p50_ms", "schedule-to-start p50 ms"),
                ("schedule_to_start_p99_ms", "schedule-to-start p99 ms"),
                ("schedule_to_start_p999_ms", "schedule-to-start p99.9 ms"),
                ("pg_blocks_per_activation", "PG blocks/activation"),
            ],
        ));
    }
    let shared: Vec<&Scenario> = results
        .scenarios
        .iter()
        .filter(|s| s.result.fairness.is_some())
        .collect();
    if !shared.is_empty() {
        out.push_str("\n## Two tenants on one queue\n\n");
        out.push_str(&table(
            &shared,
            &[
                ("success_rate", "success"),
                ("busy_p50_ms", "busy p50 ms"),
                ("busy_p99_ms", "busy p99 ms"),
                ("quiet_p50_ms", "quiet p50 ms"),
                ("quiet_p99_ms", "quiet p99 ms"),
                ("quiet_slowdown", "quiet slowdown"),
                ("busy_task_wait_p50_ms", "busy task wait p50 ms"),
                ("quiet_task_wait_p50_ms", "quiet task wait p50 ms"),
                (
                    "busy_first_activation_p50_ms",
                    "busy first activation p50 ms",
                ),
                (
                    "quiet_first_activation_p50_ms",
                    "quiet first activation p50 ms",
                ),
                ("busy_activation_gap_p50_ms", "busy activation gap p50 ms"),
                ("quiet_activation_gap_p50_ms", "quiet activation gap p50 ms"),
                ("quiet_run_p50_ms", "quiet run in engine p50 ms"),
                (
                    "quiet_last_activation_p50_ms",
                    "quiet last activation p50 ms",
                ),
            ],
        ));
    }
    out.push_str("\n## Task-only, idle and heartbeat workloads\n\n");
    out.push_str(&table(&task_only, TASK_SUMMARY));
    let idle: Vec<&Scenario> = results
        .scenarios
        .iter()
        .filter(|s| s.result.idle.is_some())
        .collect();
    if !idle.is_empty() {
        out.push_str("\n## Idle\n\n");
        out.push_str(&table(
            &idle,
            &[
                ("startup_cpu_ms", "start-up CPU ms"),
                ("startup_secs", "start-up s"),
                ("idle_rpc_per_s", "RPCs/s"),
                ("idle_cpu_us_per_s", "CPU µs/s"),
                ("idle_rss_bytes", "RSS bytes"),
                ("idle_heap_bytes", "heap bytes"),
                ("idle_tokio_tasks", "tokio tasks"),
                ("worker_connections", "connections"),
            ],
        ));
        out.push_str("\nCPU µs/s by idle window:\n\n");
        for s in &idle {
            let rates: Vec<String> = s
                .result
                .idle_windows
                .iter()
                .map(|w| format_number(w.cpu_us_per_s()))
                .collect();
            let unsettled = match &s.result.startup {
                Some(startup) if !startup.settled => {
                    " (did not settle before the cap: the idle numbers include start-up)"
                }
                _ => "",
            };
            out.push_str(&format!(
                "- **{}**: {}{unsettled}\n",
                s.result.name,
                rates.join(", ")
            ));
        }
    }
    out.push_str("\n## Postgres by statement class (rows / blocks touched)\n\n");
    for scenario in &results.scenarios {
        let mut classes: Vec<_> = scenario.result.pg.classes.iter().collect();
        classes.sort_by_key(|(_, s)| std::cmp::Reverse(s.blocks()));
        let top: Vec<String> = classes
            .iter()
            .take(4)
            .map(|(class, s)| format!("{class} {} / {}", s.rows, s.blocks()))
            .collect();
        out.push_str(&format!(
            "- **{}**: {}\n",
            scenario.result.name,
            top.join("; ")
        ));
    }
    let failed: Vec<_> = results
        .scenarios
        .iter()
        .filter(|s| {
            s.result.error.is_some()
                || s.result.success_rate < 1.0
                || !s.result.idle_climbing.is_empty()
        })
        .collect();
    if !failed.is_empty() {
        out.push_str("\n## Not clean\n\n");
        for s in failed {
            let r = &s.result;
            out.push_str(&format!(
                "- **{}**: {} of {} runs completed, {} failed, {} unfinished{}{}\n",
                r.name,
                r.runs_completed,
                r.runs_started,
                r.runs_failed,
                r.runs_unfinished,
                r.error
                    .as_ref()
                    .map(|e| format!("; error: {e}"))
                    .unwrap_or_default(),
                if r.idle_climbing.is_empty() {
                    String::new()
                } else {
                    format!(
                        "; kept climbing across the idle windows: {}",
                        r.idle_climbing.join(", ")
                    )
                }
            ));
        }
    }
    out
}

fn table(scenarios: &[&Scenario], columns: &[(&str, &str)]) -> String {
    if scenarios.is_empty() {
        return "(none)\n".to_string();
    }
    let mut out = String::from("| scenario |");
    for (_, title) in columns {
        out.push_str(&format!(" {title} |"));
    }
    out.push_str("\n|---|");
    for _ in columns {
        out.push_str("---:|");
    }
    out.push('\n');
    for scenario in scenarios {
        out.push_str(&format!("| {} |", scenario.result.name));
        for (key, _) in columns {
            let value = scenario.derived.get(*key).copied();
            out.push_str(&format!(
                " {} |",
                value.map(format_number).unwrap_or_default()
            ));
        }
        out.push('\n');
    }
    out
}

/// A number as the summary shows it.
pub fn format_number(value: f64) -> String {
    if value == value.trunc() && value.abs() < 1e15 {
        let digits = format!("{}", value as i64);
        group(&digits)
    } else if value.abs() >= 100.0 {
        group(&format!("{}", value.round() as i64))
    } else if value.abs() >= 1.0 {
        format!("{value:.2}")
    } else {
        format!("{value:.3}")
    }
}

fn group(digits: &str) -> String {
    let (sign, digits) = match digits.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", digits),
    };
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    format!("{sign}{out}")
}

/// The differences between two runs of the suite, scenario by scenario.
pub fn compare(a: &Results, b: &Results) -> String {
    let mut out = format!("# {} → {}\n", a.label, b.label);
    for scenario in &b.scenarios {
        let Some(before) = a
            .scenarios
            .iter()
            .find(|s| s.result.name == scenario.result.name)
        else {
            out.push_str(&format!(
                "\n## {} (only in {})\n",
                scenario.result.name, b.label
            ));
            continue;
        };
        out.push_str(&format!(
            "\n## {}\n\n| metric | {} | {} | change |\n|---|---:|---:|---:|\n",
            scenario.result.name, a.label, b.label
        ));
        let mut keys: Vec<&String> = before.derived.keys().collect();
        for key in scenario.derived.keys() {
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        for key in keys {
            let x = before.derived.get(key).copied();
            let y = scenario.derived.get(key).copied();
            let change = match (x, y) {
                (Some(x), Some(y)) if x != 0.0 => format!("{:+.1}%", (y - x) / x * 100.0),
                (Some(x), Some(y)) if x == y => "=".to_string(),
                (Some(_), Some(_)) => "new".to_string(),
                _ => "-".to_string(),
            };
            out.push_str(&format!(
                "| {key} | {} | {} | {change} |\n",
                x.map(format_number).unwrap_or_else(|| "-".into()),
                y.map(format_number).unwrap_or_else(|| "-".into()),
            ));
        }
        if scenario.result.success_rate < 1.0 || before.result.success_rate < 1.0 {
            out.push_str(
                "\nNot every run succeeded on one side: read the per-activation numbers with that in mind.\n",
            );
        }
    }
    for scenario in &a.scenarios {
        if !b
            .scenarios
            .iter()
            .any(|s| s.result.name == scenario.result.name)
        {
            out.push_str(&format!(
                "\n## {} (only in {})\n",
                scenario.result.name, a.label
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::idle::{IdleWindow, Startup};
    use crate::scenarios::{Phase, Throughput};

    /// Results written before the idle phase was measured in windows still
    /// read, and compare with new ones.
    #[test]
    fn earlier_results_still_read() {
        let old: Results =
            serde_json::from_str(include_str!("../results/baseline-2026-10-18.json")).unwrap();
        let idle = old
            .scenarios
            .iter()
            .find(|s| s.result.name == "idle")
            .unwrap();
        assert!(idle.result.idle_windows.is_empty() && idle.result.startup.is_none());
        assert!(idle.derived.contains_key("idle_cpu_us_per_s"));
        assert!(!summary(&old).contains("kept climbing"));
    }

    /// Start-up is its own metric, and a climbing idle worker is not clean.
    #[test]
    fn startup_and_a_climbing_idle_worker_are_reported() {
        let mut result = ScenarioResult {
            name: "idle".into(),
            success_rate: 1.0,
            idle: Some(Phase {
                secs: 60.0,
                ..Default::default()
            }),
            startup: Some(Startup {
                secs: 21.0,
                cpu_us: 48_000,
                settled: true,
                ..Default::default()
            }),
            idle_windows: vec![
                IdleWindow {
                    secs: 10.0,
                    cpu_us: 1000,
                    ..Default::default()
                };
                6
            ],
            ..Default::default()
        };
        let d = derive(&result);
        assert_eq!(d["startup_cpu_ms"], 48.0);
        assert_eq!(d["idle_climbing"], 0.0);
        let clean = Results {
            scenarios: vec![Scenario {
                derived: d,
                result: result.clone(),
            }],
            ..Default::default()
        };
        assert!(!summary(&clean).contains("Not clean"));
        result.idle_climbing = vec!["cpu_us_per_s".into()];
        let leaking = Results {
            scenarios: vec![Scenario {
                derived: derive(&result),
                result,
            }],
            ..Default::default()
        };
        assert_eq!(leaking.scenarios[0].derived["idle_climbing"], 1.0);
        assert!(summary(&leaking).contains("kept climbing across the idle windows: cpu_us_per_s"));
    }

    /// A load on several processes is measured against the one-process
    /// scenario it scales from, when that one ran too.
    #[test]
    fn scaling_is_measured_against_one_process() {
        let sustained = |name: &str, processes: u32, runs_per_s: f64| {
            let result = ScenarioResult {
                name: name.into(),
                success_rate: 1.0,
                throughput: Some(Throughput {
                    worker_processes: processes,
                    scales_from: Some("scaling-1".into()),
                    runs_per_s,
                    ..Default::default()
                }),
                ..Default::default()
            };
            Scenario {
                derived: derive(&result),
                result,
            }
        };
        let mut results = Results {
            scenarios: vec![sustained("scaling-2", 2, 150.0)],
            ..Default::default()
        };
        add_scaling(&mut results);
        assert!(!results.scenarios[0]
            .derived
            .contains_key("scaling_efficiency"));

        results
            .scenarios
            .insert(0, sustained("scaling-1", 1, 100.0));
        results.scenarios.push(sustained("scaling-4", 4, 360.0));
        add_scaling(&mut results);
        let efficiency = |i: usize| results.scenarios[i].derived["scaling_efficiency"];
        assert_eq!(efficiency(0), 1.0);
        assert_eq!(efficiency(1), 0.75);
        assert_eq!(efficiency(2), 0.9);
        assert_eq!(results.scenarios[2].derived["worker_processes"], 4.0);
        assert!(summary(&results).contains("scaling efficiency"));
    }

    #[test]
    fn numbers_are_grouped() {
        assert_eq!(format_number(1_004_002.0), "1,004,002");
        assert_eq!(format_number(0.5), "0.500");
        assert_eq!(format_number(12.345), "12.35");
        assert_eq!(format_number(1234.6), "1,235");
    }
}
