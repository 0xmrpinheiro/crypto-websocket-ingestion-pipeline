use crate::config::CollectorConfig;

pub struct ConnectionManager {
    config: CollectorConfig,
    reconnect_attempts: std::sync::atomic::AtomicU64,
}

impl ConnectionManager {
    pub fn new(config: CollectorConfig) -> Self {
        Self { config, reconnect_attempts: std::sync::atomic::AtomicU64::new(0) }
    }

    pub fn next_backoff(&self) -> std::time::Duration {
        let attempts = self.reconnect_attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let base = self.config.reconnect_base_delay_ms;
        let max = self.config.reconnect_max_delay_ms;
        let capped = attempts.min(32);
        let delay = base.saturating_mul(1u64 << capped);
        std::time::Duration::from_millis(delay.min(max))
    }

    pub fn reset_backoff(&self) {
        self.reconnect_attempts.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn get_reconnect_attempts(&self) -> u64 {
        self.reconnect_attempts.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_up_to_the_maximum_and_resets() {
        let config = CollectorConfig::from_file("../../config/collector.toml").unwrap();
        let manager = ConnectionManager::new(CollectorConfig {
            reconnect_base_delay_ms: 1000,
            reconnect_max_delay_ms: 5000,
            ..config
        });
        let next = || manager.next_backoff().as_secs();
        assert_eq!([next(), next(), next(), next(), next()], [1, 2, 4, 5, 5]);

        manager.reset_backoff();
        assert_eq!(manager.next_backoff().as_secs(), 1);
    }
}
