pub mod backend;
pub mod pool;

use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow};
use dashmap::DashMap;
use log::{debug, info};
use reqwest::Client;
use tokio::{net::TcpStream, sync::RwLock, time::{self, Instant}};

use crate::balancer::{backend::{Backend, BackendStats, BackendStatus}, pool::{ConnectionPool, PoolConfig, PooledConnection}};

#[derive(Clone)]
pub struct HealthCheckConfig {
    pub healthy_threshold: usize,
    pub http_endpoint: Option<String>,
    pub interval: Duration,
    pub timeout: Duration,
    pub tcp_check: bool,
    pub unhealthy_threshold: usize,
}

pub enum LoadBalancingStrategy {
    RoundRobin
}

pub struct Balancer {
    pub backends: Arc<RwLock<Vec<Backend>>>,
    pub connection_pool: ConnectionPool,
    health_check_config: HealthCheckConfig,
    round_robin_index: usize,
    stats: Arc<DashMap<SocketAddr, BackendStats>>,
    strategy: LoadBalancingStrategy,
}

impl Balancer {
pub fn new (
        backends: Vec<Backend>,
        health_check_config: HealthCheckConfig,
        pool_config: PoolConfig,
        strategy: LoadBalancingStrategy,
    ) -> Result<Self> {
        if backends.is_empty() {
            return Err(anyhow!("No backends provided"));
        }

        let balancer = Self {
            backends: Arc::new(RwLock::new(backends)),
            connection_pool: ConnectionPool::new(pool_config),
            health_check_config,
            round_robin_index: 0,
            stats: Arc::new(DashMap::new()),
            strategy,
        };

        Ok(balancer)
    }

    pub async fn start(&mut self) -> Result<()> {
        {
            let backends = self.backends.read().await;

            info!("🚀 Start balancer with {} backends", backends.len());

            for backend in backends.iter() {
                self.stats.insert(backend.addr, BackendStats::default());
            }
        }

        self.start_health_checks().await?;

        info!("👌 Balancer started successfully");

        Ok(())
    }

    pub async fn select_backend(&mut self, _client_ip: Option<&str>) -> Result<Backend> {
        let backends_clone = self.backends.clone();
        let backends = backends_clone.read().await;

        if backends.is_empty() {
            return Err(anyhow!("No available backends"));
        }

        let available_backends: Vec<&Backend> = backends
            .iter()
            .filter(|b| b.is_available())
            .collect();

        if available_backends.is_empty() {
            return Err(anyhow!("No healthy backends available"));
        }

        let selected = match &self.strategy {
            LoadBalancingStrategy::RoundRobin => {
                select_round_robin(&available_backends, &mut self.round_robin_index)
            }
        }.unwrap();

        Ok(selected)
    }

    pub async fn get_backend_connection(&self, backend: &Backend) -> Result<PooledConnection> {
        let start_time = Instant::now();

        let connection = match self.connection_pool.get_connection(backend).await {
            Ok(conn) => conn,
            Err(_) => {
                let addr = backend.config.address.clone();
                let stream = TcpStream::connect(addr).await?;
                PooledConnection::new(stream, backend.addr)
            }
        };

        let connect_time = start_time.elapsed();

        debug!("Connected to backend {} in {:?}", backend.config.address, connect_time);

        Ok(connection)
    }

    async fn start_health_checks(&mut self) -> Result<()> {
        let backends = self.backends.clone();
        let config = self.health_check_config.clone();

        tokio::spawn(async move {
            let mut interval = time::interval(config.interval);
            let mut failure_counts: HashMap<SocketAddr, usize> = HashMap::new();

            loop {
                let mut backends_copy = backends.write().await;

                for backend in backends_copy.iter_mut() {
                    let is_healthy = Self::perform_health_check(&backend, &config).await
                        .with_context(|| format!("Failed to check healthy backend {}:", backend.config.id)).unwrap();

                    if is_healthy {
                        let count = failure_counts.entry(backend.addr).or_insert(0);

                        if *count > 0 {
                            *count -= 1;
                        }

                        if *count < config.healthy_threshold {
                            backend.status = BackendStatus::Healthy;

                            info!("Backend {} is healthy", backend.addr);
                        }
                    } else {
                        let count = failure_counts.entry(backend.addr).or_insert(0);

                        *count += 1;

                        if *count >= config.unhealthy_threshold {
                            backend.status = BackendStatus::Unhealthy;

                            info!("Backend {} is unhealthy", backend.addr);
                        }
                    }
                }

                interval.tick().await;
            }
        });

        Ok(())
    }

    async fn perform_health_check(
        backend: &Backend,
        config: &HealthCheckConfig,
    ) -> Result<bool> {
        if config.tcp_check {
            match time::timeout(config.timeout, TcpStream::connect(backend.addr)).await {
                Ok(Ok(_)) => Ok(true),
                _ => Ok(false),
            }
        } else if let Some(endpoint) = &config.http_endpoint {
            let client = Client::new();

            let url = format!("http://{}{}", backend.addr, endpoint);

            let is_ok = match client.get(url)
                .timeout(Duration::from_secs(3))
                .send()
                .await {
                    Ok(response) => response.status().is_success(),
                    Err(_) => false,
                };

            Ok(is_ok)
        } else {
            Ok(true)
        }
    }
}

fn select_round_robin(backends: &[&Backend], current_index: &mut usize) -> Result<Backend> {
    if backends.is_empty() {
        return Err(anyhow!("No backends avalable"));
    }

    let index = *current_index % backends.len();
    *current_index = (*current_index + 1) % backends.len();

    Ok(backends[index].clone())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::{net::TcpListener, runtime::Runtime};
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::{method, path}};

    use crate::balancer::{Balancer, HealthCheckConfig, backend::{Backend, BackendConfig}};

    #[test]
    fn test_perform_health_check_tcp() {
        let rt = Runtime::new().unwrap();

        rt.block_on(async {
            let config = HealthCheckConfig {
                healthy_threshold: 2,
                http_endpoint: None,
                interval: Duration::from_millis(100),
                timeout: Duration::from_secs(1),
                tcp_check: true,
                unhealthy_threshold: 1,
            };

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();

            let backend = Backend::from_config(BackendConfig {
                id: "backend-1".to_string(),
                address,
                max_connection: Some(10),
            }).unwrap();

            let result = Balancer::perform_health_check(&backend, &config).await;

            assert!(result.is_ok());
            assert_eq!(result.unwrap(), true);

            let unavailable_backend = Backend::from_config(BackendConfig {
                id: "unavailable-backend".to_string(),
                address: "127.0.0.1:81".to_string(),
                max_connection: Some(10)
            }).unwrap();

            let result = Balancer::perform_health_check(&unavailable_backend, &config).await;

            assert!(result.is_ok());
            assert_eq!(result.unwrap(), false);
        });
    }

    #[test]
    fn test_perform_health_check_http() {
        let rt = Runtime::new().unwrap();

        rt.block_on(async {
            let mock_server = MockServer::start().await;

            Mock::given(method("GET"))
                .and(path("/health"))
                .respond_with(ResponseTemplate::new(200))
                .mount(&mock_server)
                .await;

            let config = HealthCheckConfig {
                healthy_threshold: 2,
                http_endpoint: Some("/health".to_string()),
                interval: Duration::from_millis(100),
                timeout: Duration::from_secs(1),
                tcp_check: false,
                unhealthy_threshold: 1,
            };

            let backend = Backend::from_config(BackendConfig {
                id: "backend-1".to_string(),
                address: mock_server.address().to_string(),
                max_connection: Some(10)
            }).unwrap();

            let result = Balancer::perform_health_check(&backend, &config).await;

            assert!(result.is_ok());
            assert_eq!(result.unwrap(), true);
        });
    }
}

#[cfg(test)]
mod start_tests {
    use std::{time::Duration};

    use tokio::{net::TcpListener, time};

    use crate::balancer::{Balancer, HealthCheckConfig, LoadBalancingStrategy, backend::{Backend, BackendConfig, BackendStatus}, pool::PoolConfig};

    #[tokio::test]
    async fn test_new_success() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let backends = vec![
            Backend::from_config(BackendConfig {
                id: "backend-1".to_string(),
                address: address.to_string(),
                max_connection: Some(10)
            }).unwrap(),
        ];

        let health_check_config = HealthCheckConfig {
            healthy_threshold: 2,
            interval: Duration::from_millis(50),
            http_endpoint: Some(address.to_string()),
            timeout: Duration::from_millis(50),
            tcp_check: true,
            unhealthy_threshold: 2,
        };

        let pool_config = PoolConfig {
            connection_timeout: Duration::from_millis(50),
            idle_timeout: Duration::from_millis(100),
            max_life_time: Duration::from_secs(1),
            max_size_per_backend: 10,
        };

        let mut balancer = Balancer::new(
            backends,
            health_check_config,
            pool_config,
            LoadBalancingStrategy::RoundRobin,
        ).unwrap();

        balancer.start().await.unwrap();

        time::sleep(Duration::from_millis(100)).await;

        let backends = balancer.backends.read().await;
        let backend = &backends[0];

        let status = match backend.status {
            BackendStatus::Healthy => true,
            BackendStatus::Unhealthy => false,
        };

        assert!(status);
    }
}

#[cfg(test)]
mod select_backend {
    use std::time::Duration;

    use tokio::time;

    use crate::balancer::{Balancer, HealthCheckConfig, LoadBalancingStrategy, backend::{Backend, BackendConfig}, pool::PoolConfig, select_round_robin};


    #[tokio::test]
    async fn test_select_round_robin() {
        let backend1 = Backend::from_config(BackendConfig {
            id: "backend-1".to_string(),
            address: "127.0.0.1:80".to_string(),
            max_connection: Some(10),
        }).unwrap();

        let backend2 = Backend::from_config(BackendConfig {
            id: "backend-2".to_string(),
            address: "127.0.0.1:81".to_string(),
            max_connection: Some(10),
        }).unwrap();

        let backends = vec![
            &backend1,
            &backend2,
        ];

        let mut current_index = 0;

        let result = select_round_robin(&backends, &mut current_index).unwrap();
        assert_eq!(result.config.id, "backend-1");

        let result = select_round_robin(&backends, &mut current_index).unwrap();
        assert_eq!(result.config.id, "backend-2");

        let result = select_round_robin(&backends, &mut current_index).unwrap();
        assert_eq!(result.config.id, "backend-1");
    }

    #[tokio::test]
    async fn test_select_backend_failed() {
        let backends = vec![
            Backend::from_config(BackendConfig {
                id: "backend-1".to_string(),
                address: "127.0.0.1:8081".to_string(),
                max_connection: Some(10),
            }).unwrap(),
        ];

        let health_check_config = HealthCheckConfig {
            healthy_threshold: 2,
            interval: Duration::from_millis(50),
            http_endpoint: Some("/health".to_string()),
            timeout: Duration::from_millis(50),
            tcp_check: true,
            unhealthy_threshold: 2,
        };

        let pool_config = PoolConfig {
            connection_timeout: Duration::from_millis(50),
            idle_timeout: Duration::from_millis(100),
            max_life_time: Duration::from_secs(1),
            max_size_per_backend: 10,
        };

        let mut balancer = Balancer::new(
            backends,
            health_check_config,
            pool_config,
            LoadBalancingStrategy::RoundRobin,
        ).unwrap();

        balancer.start().await.unwrap();

        time::sleep(Duration::from_millis(100)).await;

        let result = balancer.select_backend(Some("100.10.11.12:80")).await;

        assert!(result.is_err())
    }
}
