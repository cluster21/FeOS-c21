//! System-level metrics via OTel observable gauge callbacks.
//!
//! Reads `/proc/stat`, `/proc/meminfo`, and `/proc/uptime` to populate
//! system resource utilization gauges.

use opentelemetry::metrics::{Meter, ObservableGauge};
use std::sync::Mutex;

/// System-level observable gauge metrics.
///
/// The gauge handles must be kept alive to prevent deregistration.
/// The actual values are collected by callbacks registered with each gauge.
pub struct SystemMetrics {
    _cpu_utilization: ObservableGauge<f64>,
    _memory_usage: ObservableGauge<u64>,
    _memory_total: ObservableGauge<u64>,
    _uptime: ObservableGauge<f64>,
}

impl SystemMetrics {
    /// Create all system metric observable gauges.
    pub fn new(meter: &Meter) -> Self {
        let prev_cpu = Mutex::new((0u64, 0u64)); // (prev_total, prev_idle)

        let cpu_utilization = meter
            .f64_observable_gauge("feos.system.cpu.utilization")
            .with_description("Host CPU utilization ratio")
            .with_callback(move |observer| {
                if let Some((total, idle)) = read_cpu_times() {
                    let mut prev = prev_cpu.lock().unwrap();
                    let (prev_total, prev_idle) = *prev;

                    let delta_total = total.saturating_sub(prev_total);
                    let delta_idle = idle.saturating_sub(prev_idle);

                    let utilization = if delta_total > 0 {
                        1.0 - (delta_idle as f64 / delta_total as f64)
                    } else {
                        0.0
                    };

                    *prev = (total, idle);
                    observer.observe(utilization, &[]);
                }
            })
            .build();

        let memory_usage = meter
            .u64_observable_gauge("feos.system.memory.usage")
            .with_unit("By")
            .with_description("Host memory usage in bytes")
            .with_callback(|observer| {
                if let Some((total, available)) = read_meminfo() {
                    observer.observe(total.saturating_sub(available), &[]);
                }
            })
            .build();

        let memory_total = meter
            .u64_observable_gauge("feos.system.memory.total")
            .with_unit("By")
            .with_description("Host total memory in bytes")
            .with_callback(|observer| {
                if let Some((total, _)) = read_meminfo() {
                    observer.observe(total, &[]);
                }
            })
            .build();

        let uptime = meter
            .f64_observable_gauge("feos.system.uptime")
            .with_unit("s")
            .with_description("Host uptime in seconds")
            .with_callback(|observer| {
                if let Some(seconds) = read_uptime() {
                    observer.observe(seconds, &[]);
                }
            })
            .build();

        Self {
            _cpu_utilization: cpu_utilization,
            _memory_usage: memory_usage,
            _memory_total: memory_total,
            _uptime: uptime,
        }
    }
}

/// Read CPU times from `/proc/stat`.
///
/// Returns `(total_jiffies, idle_jiffies)` or `None` on failure.
fn read_cpu_times() -> Option<(u64, u64)> {
    let content = std::fs::read_to_string("/proc/stat").ok()?;
    let line = content.lines().next()?;

    if !line.starts_with("cpu ") {
        return None;
    }

    let fields: Vec<u64> = line
        .split_whitespace()
        .skip(1) // skip "cpu"
        .filter_map(|f| f.parse().ok())
        .collect();

    if fields.len() < 4 {
        return None;
    }

    let total: u64 = fields.iter().sum();
    // idle = idle (index 3) + iowait (index 4, if present)
    let idle = fields[3] + fields.get(4).copied().unwrap_or(0);

    Some((total, idle))
}

/// Read memory info from `/proc/meminfo`.
///
/// Returns `(total_bytes, available_bytes)` or `None` on failure.
fn read_meminfo() -> Option<(u64, u64)> {
    let content = std::fs::read_to_string("/proc/meminfo").ok()?;

    let mut mem_total: Option<u64> = None;
    let mut mem_available: Option<u64> = None;
    let mut mem_free: Option<u64> = None;

    for line in content.lines() {
        if let Some(val) = parse_meminfo_line(line, "MemTotal:") {
            mem_total = Some(val);
        } else if let Some(val) = parse_meminfo_line(line, "MemAvailable:") {
            mem_available = Some(val);
        } else if let Some(val) = parse_meminfo_line(line, "MemFree:") {
            mem_free = Some(val);
        }

        // Early exit if we have everything
        if mem_total.is_some() && mem_available.is_some() {
            break;
        }
    }

    let total = mem_total?;
    // Prefer MemAvailable; fall back to MemFree for older kernels
    let available = mem_available.or(mem_free).unwrap_or(0);

    Some((total, available))
}

/// Parse a `/proc/meminfo` line like `MemTotal:    16384000 kB` into bytes.
fn parse_meminfo_line(line: &str, prefix: &str) -> Option<u64> {
    let rest = line.strip_prefix(prefix)?;
    let value_str = rest.split_whitespace().next()?;
    let kb: u64 = value_str.parse().ok()?;
    Some(kb * 1024) // kB → bytes
}

/// Read uptime from `/proc/uptime`.
///
/// Returns uptime in seconds or `None` on failure.
fn read_uptime() -> Option<f64> {
    let content = std::fs::read_to_string("/proc/uptime").ok()?;
    let first_field = content.split_whitespace().next()?;
    first_field.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_meminfo_line() {
        assert_eq!(
            parse_meminfo_line("MemTotal:       16384000 kB", "MemTotal:"),
            Some(16384000 * 1024)
        );
        assert_eq!(
            parse_meminfo_line("MemAvailable:   8192000 kB", "MemAvailable:"),
            Some(8192000 * 1024)
        );
        assert_eq!(
            parse_meminfo_line("MemTotal:       16384000 kB", "MemFree:"),
            None
        );
    }

    #[test]
    fn test_read_cpu_times_on_linux() {
        // This test only passes on Linux with /proc
        if std::path::Path::new("/proc/stat").exists() {
            let result = read_cpu_times();
            assert!(result.is_some());
            let (total, idle) = result.unwrap();
            assert!(total > 0);
            assert!(idle <= total);
        }
    }

    #[test]
    fn test_read_meminfo_on_linux() {
        if std::path::Path::new("/proc/meminfo").exists() {
            let result = read_meminfo();
            assert!(result.is_some());
            let (total, available) = result.unwrap();
            assert!(total > 0);
            assert!(available <= total);
        }
    }

    #[test]
    fn test_read_uptime_on_linux() {
        if std::path::Path::new("/proc/uptime").exists() {
            let result = read_uptime();
            assert!(result.is_some());
            assert!(result.unwrap() > 0.0);
        }
    }
}
