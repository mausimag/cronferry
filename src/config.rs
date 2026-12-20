use std::{env, error::Error, net::SocketAddr, time::Duration};

#[derive(Clone, Debug)]
pub struct Config {
    pub address: SocketAddr,
    pub database_url: String,
    pub database_max_connections: u32,
    pub api_key: String,
    pub executor: ExecutorConfig,
}

#[derive(Clone, Debug)]
pub struct ExecutorConfig {
    pub max_concurrency: usize,
    pub lease_seconds: i64,
    pub poll_interval: Duration,
    pub drain_timeout: Duration,
    pub http_client_cache_size: usize,
    pub http_pool_max_idle_per_host: usize,
    pub http_pool_idle_timeout: Duration,
    private_hosts: Vec<String>,
    secret_hosts: Vec<String>,
}

impl Default for ExecutorConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 32,
            lease_seconds: 60,
            poll_interval: Duration::from_secs(1),
            drain_timeout: Duration::from_secs(30),
            http_client_cache_size: 64,
            http_pool_max_idle_per_host: 2,
            http_pool_idle_timeout: Duration::from_secs(30),
            private_hosts: Vec::new(),
            secret_hosts: Vec::new(),
        }
    }
}

impl ExecutorConfig {
    pub fn from_env() -> Result<Self, Box<dyn Error>> {
        let defaults = Self::default();
        let private_hosts = host_list("CRON_ALLOWED_PRIVATE_HOSTS");
        let secret_hosts = host_list("CRON_SECRET_ALLOWED_HOSTS");

        if private_hosts.iter().any(|host| host == "*") && private_hosts.len() != 1 {
            return Err("CRON_ALLOWED_PRIVATE_HOSTS must use * alone or exact hostnames".into());
        }
        if secret_hosts.iter().any(|host| host == "*") {
            return Err("CRON_SECRET_ALLOWED_HOSTS requires exact hostnames".into());
        }

        Ok(Self {
            max_concurrency: bounded_env(
                "EXECUTOR_MAX_CONCURRENCY",
                defaults.max_concurrency as u64,
                1,
                4096,
            )? as usize,
            lease_seconds: bounded_env(
                "EXECUTOR_LEASE_SECONDS",
                defaults.lease_seconds as u64,
                4,
                3600,
            )? as i64,
            poll_interval: Duration::from_millis(bounded_env(
                "EXECUTOR_POLL_INTERVAL_MS",
                defaults.poll_interval.as_millis() as u64,
                1,
                60_000,
            )?),
            drain_timeout: Duration::from_secs(bounded_env(
                "EXECUTOR_DRAIN_TIMEOUT_SECONDS",
                defaults.drain_timeout.as_secs(),
                1,
                300,
            )?),
            http_client_cache_size: bounded_env(
                "HTTP_CLIENT_CACHE_SIZE",
                defaults.http_client_cache_size as u64,
                1,
                4096,
            )? as usize,
            http_pool_max_idle_per_host: bounded_env(
                "HTTP_POOL_MAX_IDLE_PER_HOST",
                defaults.http_pool_max_idle_per_host as u64,
                0,
                64,
            )? as usize,
            http_pool_idle_timeout: Duration::from_secs(bounded_env(
                "HTTP_POOL_IDLE_TIMEOUT_SECONDS",
                defaults.http_pool_idle_timeout.as_secs(),
                1,
                3600,
            )?),
            private_hosts,
            secret_hosts,
        })
    }

    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_secs(self.lease_seconds as u64) / 4
    }

    pub fn allows_all_private_hosts(&self) -> bool {
        self.private_hosts == ["*"]
    }

    pub fn allows_private_host(&self, host: &str) -> bool {
        self.allows_all_private_hosts()
            || self
                .private_hosts
                .iter()
                .any(|entry| entry.eq_ignore_ascii_case(host))
    }

    pub fn allows_secret_host(&self, host: &str) -> bool {
        self.secret_hosts
            .iter()
            .any(|entry| entry.eq_ignore_ascii_case(host))
    }
}

fn host_list(name: &str) -> Vec<String> {
    env::var(name)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|host| !host.is_empty())
        .map(str::to_owned)
        .collect()
}

fn bounded_env(name: &str, default: u64, min: u64, max: u64) -> Result<u64, Box<dyn Error>> {
    let value = match env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .map_err(|_| format!("{name} must be an integer"))?,
        Err(env::VarError::NotPresent) => default,
        Err(error) => return Err(error.into()),
    };

    if !(min..=max).contains(&value) {
        return Err(format!("{name} must be between {min} and {max}").into());
    }

    Ok(value)
}

impl Config {
    pub fn from_env() -> Result<Self, Box<dyn Error>> {
        let host = env::var("HTTP_HOST").unwrap_or_else(|_| "127.0.0.1".to_owned());
        let port = env::var("HTTP_PORT")
            .unwrap_or_else(|_| "8080".to_owned())
            .parse::<u16>()?;
        let address = format!("{host}:{port}").parse()?;

        let database_url = env::var("DATABASE_URL")?;
        let database_max_connections = env::var("DATABASE_MAX_CONNECTIONS")
            .unwrap_or_else(|_| "10".to_owned())
            .parse::<u32>()?;
        if database_max_connections == 0 {
            return Err("DATABASE_MAX_CONNECTIONS must be greater than zero".into());
        }

        let api_key = env::var("API_KEY")?;
        if api_key.len() < 32 {
            return Err("API_KEY must contain at least 32 characters".into());
        }

        Ok(Self {
            address,
            database_url,
            database_max_connections,
            api_key,
            executor: ExecutorConfig::from_env()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_private_hosts_do_not_authorize_secret_forwarding() {
        let mut config = ExecutorConfig::default();
        assert!(!config.allows_private_host("localhost"));

        config.private_hosts = vec!["*".into()];
        assert!(config.allows_all_private_hosts());
        assert!(config.allows_private_host("localhost"));
        assert!(config.allows_private_host("internal.example.com"));
        assert!(!config.allows_secret_host("internal.example.com"));

        config.secret_hosts = vec!["secrets.example.com".into()];
        assert!(config.allows_secret_host("SECRETS.EXAMPLE.COM"));
        assert!(!config.allows_secret_host("other.example.com"));
    }

    #[test]
    fn heartbeat_interval_is_derived_from_the_lease() {
        let mut config = ExecutorConfig::default();
        assert_eq!(config.heartbeat_interval(), Duration::from_secs(15));
        config.lease_seconds = 20;
        assert_eq!(config.heartbeat_interval(), Duration::from_secs(5));
    }
}
