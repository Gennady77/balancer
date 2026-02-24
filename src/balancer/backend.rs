use std::{fs::{self}, net::SocketAddr};

use anyhow::{anyhow, Context, Result};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
pub struct BackendConfig {
    pub id: String,
    pub address: String,
    pub max_connection: Option<usize>
}

#[derive(Default)]
pub struct BackendStats {}

#[derive(Clone, Debug)]
pub enum BackendStatus {
    Healthy,
    Unhealthy,
    // Draining,
}

#[derive(Clone, Debug)]
pub struct Backend {
    pub active_connections: usize,
    pub addr: SocketAddr,
    pub config: BackendConfig,
    pub status: BackendStatus,
}

impl Backend {
    pub fn from_config(config: BackendConfig) -> Result<Self> {
        let addr: SocketAddr = config.address
            .parse()
            .with_context(|| format!("Failed to parse address: {}", config.address))?;

        Ok(Backend {
            active_connections: 0,
            addr,
            config,
            status: BackendStatus::Healthy,
        })
    }

    pub fn is_available(&self) -> bool {
        matches!(self.status, BackendStatus::Healthy) &&
        self.config.max_connection.map_or(true, |max| self.active_connections < max)
    }
}

pub fn load_backends(path: &str) -> Result<Vec<Backend>> {
    let config = load_backends_from_file(path)?;

    let mut backends = Vec::new();
    for backend_config in config {
        let backend = Backend::from_config(backend_config)?;
        backends.push(backend);
    }

    if backends.is_empty() {
        return Err(anyhow!("No backends configured"));
    }

    Ok(backends)
}

fn load_backends_from_file(path: &str) -> Result<Vec<BackendConfig>> {
    let content = fs::read_to_string(path)
        .with_context(|| format!("Failed to read config file: {}", path))?;

    let configs: Vec<BackendConfig> = serde_yaml::from_str(&content)
        .with_context(|| format!("Failed to parse YAML config: {}", path))?;

    Ok(configs)
}

#[cfg(test)]
mod tests {
    use std::{fs::File, io::Write, net::{IpAddr, Ipv4Addr}};

    use tempfile::{TempDir, tempdir};

    use crate::balancer::backend::load_backends;

    fn create_temp_yaml(content: &str, filename: &str) -> (TempDir, String) {
        let dir = tempdir().expect("Failed to create temp directory");
        let file_path = dir.path().join(filename);

        let mut file = File::create(&file_path).expect("Failed to create temp file");
        file.write_all(content.as_bytes()).expect("Failed to write to temp file");

        (dir, file_path.to_str().unwrap().to_string())
    }

    #[test]
    fn test_load_valid_yaml_config() {
        let yaml_content = r#"
            - id: "server-1"
              address: "127.0.0.1:8080"
            - id: "server-2"
              address: "192.168.1.1:8080"
        "#;

        let (_dir, temp_file) = create_temp_yaml(yaml_content, "test_config.yaml");

        let result = load_backends(&temp_file);
        assert!(result.is_ok(), "Failed to load backends: {:?}", result.err());

        let backends = result.unwrap();

        let backend1 = &backends[0];
        assert_eq!(backend1.config.id, "server-1");
        assert_eq!(backend1.addr.ip(), IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)));

        let backend2 = &backends[1];
        assert_eq!(backend2.config.id, "server-2");
        assert_eq!(backend2.addr.ip(), IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)));
    }

    #[test]
    fn test_load_empty_config() {
        let yaml_content = r#""#;

        let (_dir, temp_file) = create_temp_yaml(yaml_content, "empty_config.yaml");

        let result = load_backends(&temp_file);
        assert!(result.is_err(), "Expect error for loading empty config: {:?}", result.err());

        let error = result.unwrap_err();
        let error_msg = error.to_string();

        assert!(error_msg.contains("No backends configured"));
    }

    #[test]
    fn test_file_not_found() {
        let non_existent_path = "/tmp/nonexistent_file_123456.yaml";

        let result = load_backends(&non_existent_path);
        assert!(result.is_err(), "Expect error for non-existent file");

        let error = result.unwrap_err();
        let error_msg = error.to_string();

        assert!(
            error_msg.contains("Failed to read config file"),
            "Error message doesn't mention file read failure: {}",
            error_msg
        );

        assert!(
            error_msg.contains(non_existent_path),
            "Error message doesn't contain file path: {}",
            error_msg
        );
    }

     #[test]
    fn test_invalid_yaml_syntax() {
        let invalid_yaml = r#"
            -id: "server-1"
              weight: fifty # Это не число
        "#;

        let (_dir, temp_file) = create_temp_yaml(invalid_yaml, "invalid_syntax.yaml");

        let result = load_backends(&temp_file);
        assert!(result.is_err(), "Expect error for invalid syntax yaml");

        let error = result.unwrap_err();
        let error_msg = error.to_string();

        assert!(
            error_msg.contains("Failed to parse YAML config"),
            "Error message doesn't mention YAML parsing: {}",
            error_msg
        );
    }

    #[test]
    fn test_from_config_invalid_address() {
        let invalid_yaml = r#"
            - id: "server-1"
              address: "not-a-valid-address"
        "#;

        let (_dir, temp_file) = create_temp_yaml(invalid_yaml, "test_config.yaml");

        let result = load_backends(&temp_file);

        assert!(result.is_err());

        let error = result.unwrap_err();
        let error_message = error.to_string();

        assert!(error_message.contains("Failed to parse address"));
        assert!(error_message.contains("not-a-valid-address"));
    }
}
