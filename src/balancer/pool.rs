use std::{collections::HashMap, net::SocketAddr, time::Duration};

use anyhow::Result;
use tokio::{net::TcpStream, sync::Mutex, time::{Instant, timeout}};

use crate::balancer::backend::Backend;

pub struct PooledConnection {
    backend_addr: SocketAddr,
    created_at: Instant,
    is_broken: bool,
    last_used: Instant,
    pub stream: TcpStream,
}

impl PooledConnection {
    pub fn new(stream: TcpStream, backend_addr: SocketAddr) -> Self {
        let now = Instant::now();

        PooledConnection {
            backend_addr,
            created_at: now,
            is_broken: false,
            last_used: now,
            stream,
        }
    }

    pub fn is_expired(&self, max_lifetime: Duration, idle_timeout: Duration) -> bool {
        let now = Instant::now();

        now.duration_since(self.created_at) > max_lifetime ||
        now.duration_since(self.last_used) > idle_timeout
    }

    pub fn mark_used(&mut self) {
        self.last_used = Instant::now();
    }
}

pub struct PoolConfig {
    pub connection_timeout: Duration,
    pub idle_timeout: Duration,
    pub max_life_time: Duration,
    pub max_size_per_backend: usize,
}

pub struct ConnectionPool {
    config: PoolConfig,
    pools: Mutex<HashMap<SocketAddr, Vec<PooledConnection>>>,
}

impl ConnectionPool {
    pub fn new(config: PoolConfig) -> Self {
        ConnectionPool {
            config,
            pools: Mutex::new(HashMap::new()),
        }
    }

    pub async fn get_connection(&self, backend: &Backend) -> Result<PooledConnection> {
        let mut pools = self.pools.lock().await;

        let pool = pools.entry(backend.addr).or_insert_with(Vec::new);

        while let Some(mut conn) = pool.pop() {
            if conn.is_broken || conn.is_expired(self.config.max_life_time, self.config.idle_timeout) {
                continue;
            }

            conn.mark_used();

            return Ok(conn);
        }

        let stream = timeout(
            self.config.connection_timeout,
            TcpStream::connect(backend.config.address.clone())
        ).await??;

        Ok(PooledConnection::new(stream, backend.addr))
    }

    pub async fn return_connection(&mut self, mut conn: PooledConnection) {
        if conn.is_broken {
            return;
        }

        let mut pools = self.pools.lock().await;

        let backend_addr = conn.backend_addr;

        if let Some(pool) = pools.get_mut(&conn.backend_addr) {
            if pool.len() < self.config.max_size_per_backend {
                conn.mark_used();
                pool.push(conn);
            } else {
                let mut pool = Vec::new();
                conn.mark_used();
                pool.push(conn);
                pools.insert(backend_addr, pool);
            }
        }
    }
}
