mod balancer;

use std::{sync::{Arc}, time::Duration};

use anyhow::Result;
use log::{debug, error, info, warn};
use tokio::{io::copy, net::{TcpListener, TcpStream}, select, signal, sync::RwLock};

use crate::balancer::{Balancer, HealthCheckConfig, LoadBalancingStrategy, backend::{load_backends}, pool::PoolConfig};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let _listener = TcpListener::bind("0.0.0.0:8080").await?;

    let backends = load_backends("config/backends.yaml")?;

    let health_check_config =  HealthCheckConfig {
        healthy_threshold: 3,
        http_endpoint: Some("/health".to_string()),
        interval: Duration::from_secs(10),
        timeout: Duration::from_secs(2),
        tcp_check: true,
        unhealthy_threshold: 2,
    };

    let pool_config = PoolConfig {
        connection_timeout: Duration::from_secs(3),
        idle_timeout: Duration::from_secs(30),
        max_life_time: Duration::from_secs(300),
        max_size_per_backend: 50,
    };

    let mut balancer = Balancer::new(
        backends,
        health_check_config,
        pool_config,
        LoadBalancingStrategy::RoundRobin,
    )?;

    balancer.start().await?;

    let listener = TcpListener::bind("0.0.0.0:8081").await.unwrap();

    info!("Load balancer listening on 0.0.0.0:8080");

    let shutdown_signal = async {
        signal::ctrl_c().await.expect("Failed to listen for ctrl-c");
        info!("Shutdown signal received");
    };

    tokio::select! {
        _ = run_server(listener, balancer) => {
            info!("Server stopped")
        }
        _ = shutdown_signal => {
            info!("Initiating graceful shutdown...");
        }
    }

    // let handler = spawn(async move {
    //     loop {
    //         let backends = balancer.backends.read().await;
    //         print!("\r\x1b[K");

    //         for backend in backends.iter() {
    //             let status = match backend.status {
    //                 BackendStatus::Healthy => "H",
    //                 BackendStatus::Unhealthy => "U",
    //             };

    //             print!("{}:{}[{}]", backend.addr.ip(), backend.addr.port(), status);

    //             stdout().flush().unwrap();
    //         }

    //         time::sleep(Duration::from_secs(1)).await;
    //     };
    // });

    // handler.await?;

    Ok(())
}

async fn run_server(listener: TcpListener, balancer: Balancer) -> Result<()> {
    let balancer = Arc::new(RwLock::new(balancer));

    loop {
        let (socket, addr) = listener.accept().await?;
        debug!("New connection from {}", addr);

        let client_ip = addr.ip().to_string();
        let balancer_clone = Arc::clone(&balancer);

        tokio::spawn(async move {
            let mut balancer_guard = balancer_clone.write().await;


            if let Err(e) = handle_connection(socket, &mut *balancer_guard, &client_ip).await {
                error!("Error handling connection {}", e);
            }
        });
    }
}

async fn handle_connection(
    mut client_socket: TcpStream,
    balancer: &mut Balancer,
    client_ip: &str,
) -> Result<()> {
    let backend = balancer.select_backend(Some(client_ip)).await?;

    let mut backend_connection = balancer.get_backend_connection(&backend).await?;

    let ( mut client_read, mut client_write ) = client_socket.split();
    let ( mut backend_read, mut backend_write ) = backend_connection.stream.split();

    let client_to_backend = copy(&mut client_read, &mut backend_write);
    let backend_to_client = copy(&mut backend_read, &mut client_write);

    select! {
        result = client_to_backend => {
            if let Err(e) = result {
                warn!("Error copying from client to backend: {}", e);
            }
        }
        result = backend_to_client => {
            if let Err(e) = result {
                warn!("Error copying from backend to client: {}", e);
            }
        }
    }

    balancer.connection_pool.return_connection(backend_connection).await;

    Ok(())
}
