//! How an idle worker is measured: when it has settled after start-up, and
//! whether its cost keeps climbing while it does nothing.
//!
//! A worker's first seconds are not idle. A runtime with a garbage collector
//! (V8 under the TypeScript SDK) spends them collecting what loading the
//! program left behind, which is a one-off start-up cost, not a cost of
//! waiting. So the idle phase waits until the worker's CPU rate is flat, up
//! to a cap, reports what it spent until then as start-up, and only then
//! measures, in several consecutive windows. A cost that rises from window to
//! window is a leak, not a start-up transient, and is flagged.

use serde::{Deserialize, Serialize};

/// The length of each warm-up window the CPU rate is measured over.
pub const SETTLE_WINDOW_SECS: u64 = 5;
/// The warm-up ends when this many consecutive windows agree...
pub const SETTLE_WINDOWS: usize = 3;
/// ...or after this long, settled or not.
pub const SETTLE_MAX_SECS: u64 = 60;
/// Windows agree when their CPU rates are within this many µs/s of each
/// other...
const FLAT_US_PER_S: f64 = 250.0;
/// ...or within this fraction of the highest of them, whichever is larger.
const FLAT_SHARE: f64 = 0.10;

/// The number of consecutive windows the idle phase is measured in.
pub const IDLE_WINDOWS: u64 = 6;

/// What the worker spent from saying it was ready until it settled.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Startup {
    /// From the worker saying it was ready to the end of the warm-up.
    pub secs: f64,
    /// The worker's CPU time over the same span.
    pub cpu_us: u64,
    /// The worker's CPU time before it said it was ready: loading its
    /// runtime, its SDK and its code, and connecting.
    pub before_ready_cpu_us: u64,
    /// Whether the CPU rate went flat before the cap. When it did not, the
    /// idle windows were measured anyway, and the idle numbers include what
    /// was still settling.
    pub settled: bool,
    /// The CPU rate of each warm-up window, in µs per second.
    pub warmup_cpu_us_per_s: Vec<f64>,
}

/// One of the consecutive windows of the idle phase.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct IdleWindow {
    pub secs: f64,
    pub cpu_us: u64,
    /// The worker's resident set at the end of the window, read with `ps`;
    /// 0 when it could not be read.
    pub rss_bytes: u64,
    /// Live heap and tokio tasks at the end of the window (the Rust worker
    /// alone counts them; 0 elsewhere).
    pub live_heap_bytes: u64,
    pub tokio_alive_tasks: u64,
}

impl IdleWindow {
    pub fn cpu_us_per_s(&self) -> f64 {
        if self.secs > 0.0 {
            self.cpu_us as f64 / self.secs
        } else {
            0.0
        }
    }
}

/// Whether the last [`SETTLE_WINDOWS`] warm-up rates agree.
pub fn settled(rates: &[f64]) -> bool {
    if rates.len() < SETTLE_WINDOWS {
        return false;
    }
    let last = &rates[rates.len() - SETTLE_WINDOWS..];
    let high = last.iter().copied().fold(f64::MIN, f64::max);
    let low = last.iter().copied().fold(f64::MAX, f64::min);
    high - low <= FLAT_US_PER_S.max(FLAT_SHARE * high)
}

/// Whether `series`, one value per window, keeps climbing: it rises in at
/// least four of every five steps, and its last value is above its first by
/// more than `min_growth` and more than `min_share` of the first. Noise rises
/// and falls; a leak rises.
pub fn climbing(series: &[f64], min_growth: f64, min_share: f64) -> bool {
    if series.len() < 3 {
        return false;
    }
    let steps = series.len() - 1;
    let rises = series.windows(2).filter(|w| w[1] > w[0]).count();
    let (first, last) = (series[0], series[steps]);
    rises * 5 >= steps * 4 && last - first > min_growth.max(min_share * first.abs())
}

/// The names of what kept climbing across `windows`: CPU rate, resident
/// set, live heap, tokio tasks. Each has a floor below which growth over a
/// minute is noise: a doubling of the CPU rate and at least 200 µs/s, 2 MiB
/// and 5% of the resident set, 256 KiB and 5% of the heap, 8 tokio tasks.
pub fn climbing_metrics(windows: &[IdleWindow]) -> Vec<String> {
    let series = |f: fn(&IdleWindow) -> f64| windows.iter().map(f).collect::<Vec<_>>();
    let known = |values: &[f64]| values.iter().all(|v| *v > 0.0);
    let mut climbed = Vec::new();
    if climbing(&series(IdleWindow::cpu_us_per_s), 200.0, 1.0) {
        climbed.push("cpu_us_per_s".to_string());
    }
    let rss = series(|w| w.rss_bytes as f64);
    if known(&rss) && climbing(&rss, 2.0 * 1024.0 * 1024.0, 0.05) {
        climbed.push("rss_bytes".to_string());
    }
    let heap = series(|w| w.live_heap_bytes as f64);
    if known(&heap) && climbing(&heap, 256.0 * 1024.0, 0.05) {
        climbed.push("live_heap_bytes".to_string());
    }
    let tasks = series(|w| w.tokio_alive_tasks as f64);
    if known(&tasks) && climbing(&tasks, 8.0, 0.0) {
        climbed.push("tokio_alive_tasks".to_string());
    }
    climbed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn windows(cpu_us_per_s: &[u64], rss_mib: &[u64]) -> Vec<IdleWindow> {
        cpu_us_per_s
            .iter()
            .zip(rss_mib)
            .map(|(cpu, rss)| IdleWindow {
                secs: 10.0,
                cpu_us: cpu * 10,
                rss_bytes: rss << 20,
                ..Default::default()
            })
            .collect()
    }

    /// A start-up collection is not settled; the quiet that follows is.
    #[test]
    fn the_warm_up_ends_when_the_rate_is_flat() {
        assert!(!settled(&[5491.0, 4800.0]));
        assert!(!settled(&[5491.0, 4800.0, 300.0]));
        assert!(!settled(&[4800.0, 300.0, 120.0]));
        assert!(settled(&[5491.0, 300.0, 120.0, 200.0]));
        // A steady busy rate settles too: flat is what is asked, not low.
        assert!(settled(&[3000.0, 2900.0, 3100.0]));
    }

    /// The negative control: a series that rises window after window is
    /// flagged, for the CPU rate and for memory alike.
    #[test]
    fn a_climbing_series_is_flagged() {
        let leak = windows(&[100, 250, 400, 550, 700, 850], &[50, 53, 56, 59, 62, 65]);
        assert_eq!(climbing_metrics(&leak), ["cpu_us_per_s", "rss_bytes"]);
        // One dip in five steps is still a climb.
        let dip = windows(&[100, 300, 250, 500, 700, 900], &[50, 50, 50, 50, 50, 50]);
        assert_eq!(climbing_metrics(&dip), ["cpu_us_per_s"]);
        let heap: Vec<IdleWindow> = (0..6)
            .map(|i| IdleWindow {
                secs: 10.0,
                live_heap_bytes: (1 << 20) + i * (200 << 10),
                tokio_alive_tasks: 249 + i * 10,
                ..Default::default()
            })
            .collect();
        assert_eq!(
            climbing_metrics(&heap),
            ["live_heap_bytes", "tokio_alive_tasks"]
        );
    }

    /// Noise, a flat cost, and growth too small to matter are not flagged.
    #[test]
    fn noise_and_small_growth_are_not_flagged() {
        let noise = windows(&[90, 200, 120, 210, 100, 180], &[50, 52, 50, 51, 50, 52]);
        assert!(climbing_metrics(&noise).is_empty());
        let flat = windows(&[55, 55, 55, 55, 55, 55], &[50, 50, 50, 50, 50, 50]);
        assert!(climbing_metrics(&flat).is_empty());
        // Rising every window, but by 80 µs/s and 1 MiB in all.
        let small = windows(&[100, 110, 130, 150, 170, 180], &[50, 50, 50, 51, 51, 51]);
        let small: Vec<IdleWindow> = small
            .into_iter()
            .enumerate()
            .map(|(i, w)| IdleWindow {
                rss_bytes: (50 << 20) + i as u64 * (200 << 10),
                ..w
            })
            .collect();
        assert!(climbing_metrics(&small).is_empty());
        // Unknown memory (0) is not judged.
        let unknown = windows(&[55, 55, 55, 55, 55, 55], &[0, 0, 0, 0, 0, 0]);
        assert!(climbing_metrics(&unknown).is_empty());
    }
}
