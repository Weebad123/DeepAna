//! Prometheus text for `GET /metrics`, and the health-probe cache it reads.
//!
//! The text is the 0.0.4 exposition format PRISM's renderer writes
//! (`prism::metrics::prometheus`): every family has `# HELP` and `# TYPE`,
//! counters end in `_total`, durations are in seconds, label values come
//! from fixed sets and a value that is not known is left out, never written
//! as `0`. ORACLE uses the same helpers, so every service's text is spelled
//! the same way.
//!
//! # Never a query on a scrape
//!
//! A health check reads things outside the process (LENS, SQLite). A scrape
//! must not: Prometheus scrapes every few seconds, and a scrape that waits on
//! LENS would report LENS's latency as its own. So the outside reads of a
//! check, its *probes*, are kept in a [`HealthCache`]. `/health` refreshes it
//! on every call, and [`spawn_refresher`] refreshes it every
//! [`HEALTH_REFRESH_INTERVAL`]. `/metrics` assembles the verdict from
//! the cached probes and the in-memory state with the same function `/health`
//! uses, so the two can only differ by how old the probes are, which
//! `/metrics` reports as `*_health_check_age_seconds`.

use std::fmt::Write as _;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// `Content-Type` of every `/metrics` answer.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// How often [`spawn_refresher`] re-reads the probes: the scrape interval
/// of `deploy/prometheus/prometheus.yml`.
pub const HEALTH_REFRESH_INTERVAL: Duration = Duration::from_secs(5);

/// The three health verdicts every service uses, as `status` label values.
pub const HEALTH_STATUSES: [&str; 3] = ["healthy", "degraded", "unhealthy"];

/// `# HELP` and `# TYPE` lines for one family.
pub fn header(o: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(o, "# HELP {name} {help}");
    let _ = writeln!(o, "# TYPE {name} {kind}");
}

/// One sample line. Label values are escaped.
pub fn sample(o: &mut String, name: &str, labels: &[(&str, &str)], value: u64) {
    o.push_str(name);
    write_labels(o, labels);
    let _ = writeln!(o, " {value}");
}

/// One sample line of a duration held in milliseconds, in exact decimal
/// seconds: `1500` is `1.5`.
pub fn sample_millis_as_seconds(o: &mut String, name: &str, labels: &[(&str, &str)], ms: u64) {
    o.push_str(name);
    write_labels(o, labels);
    let (secs, frac) = (ms / 1_000, ms % 1_000);
    if frac == 0 {
        let _ = writeln!(o, " {secs}");
    } else {
        let frac = format!("{frac:03}");
        let _ = writeln!(o, " {secs}.{}", frac.trim_end_matches('0'));
    }
}

/// A whole gauge family of one unlabelled sample.
pub fn gauge(o: &mut String, name: &str, help: &str, value: u64) {
    header(o, name, "gauge", help);
    sample(o, name, &[], value);
}

/// A whole gauge family of one unlabelled duration, in seconds.
pub fn gauge_millis_as_seconds(o: &mut String, name: &str, help: &str, ms: u64) {
    header(o, name, "gauge", help);
    sample_millis_as_seconds(o, name, &[], ms);
}

/// A whole counter family of one unlabelled sample. `name` ends in `_total`.
pub fn counter(o: &mut String, name: &str, help: &str, value: u64) {
    header(o, name, "counter", help);
    sample(o, name, &[], value);
}

/// `name{key="..."}` for every value of `all`: `1` for `current`, `0` for the
/// rest, so a state change never makes a series appear or vanish.
pub fn one_hot(o: &mut String, name: &str, help: &str, key: &str, all: &[&str], current: &str) {
    header(o, name, "gauge", help);
    for &value in all {
        sample(o, name, &[(key, value)], u64::from(value == current));
    }
}

/// `{prefix}_health_status{status=...}` for `current`, one of
/// [`HEALTH_STATUSES`].
pub fn health_status(o: &mut String, prefix: &str, current: &str) {
    one_hot(
        o,
        &format!("{prefix}_health_status"),
        "1 for the verdict GET /health gives now, 0 otherwise.",
        "status",
        &HEALTH_STATUSES,
        current,
    );
}

fn write_labels(o: &mut String, labels: &[(&str, &str)]) {
    if labels.is_empty() {
        return;
    }
    o.push('{');
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            o.push(',');
        }
        let _ = write!(o, "{k}=\"");
        for c in v.chars() {
            match c {
                '\\' => o.push_str("\\\\"),
                '"' => o.push_str("\\\""),
                '\n' => o.push_str("\\n"),
                c => o.push(c),
            }
        }
        o.push('"');
    }
    o.push('}');
}

/// The last probes of a health check, and when they were taken.
#[derive(Debug)]
pub struct HealthCache<T> {
    last: Mutex<Option<(Instant, T)>>,
}

impl<T> Default for HealthCache<T> {
    fn default() -> Self {
        Self { last: Mutex::new(None) }
    }
}

impl<T: Clone> HealthCache<T> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Keep `probes`, taken now.
    pub fn store(&self, probes: T) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some((Instant::now(), probes));
    }

    /// The last probes and how old they are; `None` before the first.
    pub fn get(&self) -> Option<(T, Duration)> {
        let last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        last.as_ref().map(|(at, probes)| (probes.clone(), at.elapsed()))
    }
}

/// Run `probe` now and then every [`HEALTH_REFRESH_INTERVAL`] until `token`
/// is cancelled, keeping each result in `cache`.
pub fn spawn_refresher<T, F, Fut>(cache: Arc<HealthCache<T>>, token: CancellationToken, mut probe: F) -> JoinHandle<()>
where
    T: Clone + Send + 'static,
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = T> + Send,
{
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(HEALTH_REFRESH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = token.cancelled() => return,
                _ = ticker.tick() => {}
            }
            tokio::select! {
                () = token.cancelled() => return,
                probes = probe() => cache.store(probes),
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn millis_render_as_exact_seconds() {
        let mut o = String::new();
        for ms in [0, 1, 10, 1_500, 2_000, 61_999] {
            sample_millis_as_seconds(&mut o, "x_seconds", &[], ms);
        }
        assert_eq!(o, "x_seconds 0\nx_seconds 0.001\nx_seconds 0.01\nx_seconds 1.5\nx_seconds 2\nx_seconds 61.999\n");
    }

    #[test]
    fn label_values_are_escaped() {
        let mut o = String::new();
        sample(&mut o, "x", &[("id", "a\"b\\c\nd")], 1);
        assert_eq!(o, "x{id=\"a\\\"b\\\\c\\nd\"} 1\n");
    }

    #[test]
    fn health_status_is_one_hot_over_every_verdict() {
        let mut o = String::new();
        health_status(&mut o, "forge", "degraded");
        assert!(o.contains("forge_health_status{status=\"healthy\"} 0\n"));
        assert!(o.contains("forge_health_status{status=\"degraded\"} 1\n"));
        assert!(o.contains("forge_health_status{status=\"unhealthy\"} 0\n"));
    }

    #[test]
    fn the_cache_is_empty_until_stored_and_ages() {
        let cache = HealthCache::new();
        assert!(cache.get().is_none());
        cache.store(7u8);
        let (value, age) = cache.get().unwrap();
        assert_eq!(value, 7);
        assert!(age < Duration::from_secs(5));
    }
}
