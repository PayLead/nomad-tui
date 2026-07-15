use anyhow::{Context, Result};
use serde::Deserialize;
use std::fs;

#[derive(Debug, Deserialize, Clone)]
pub struct Deployment {
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "JobID")]
    pub job_id: String,
    #[serde(rename = "JobVersion")]
    pub job_version: u64,
    #[serde(rename = "Namespace")]
    pub namespace: String,
    #[serde(rename = "Status")]
    pub status: String,
    #[serde(rename = "StatusDescription")]
    pub status_description: String,
    #[serde(rename = "CreateIndex")]
    pub create_index: u64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Namespace {
    #[serde(rename = "Name")]
    pub name: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Job {
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Name")]
    pub name: String,
    #[serde(rename = "Namespace")]
    pub namespace: String,
    #[serde(rename = "Status")]
    pub status: String,
    #[serde(rename = "Type")]
    pub job_type: String,
    #[serde(rename = "Priority")]
    pub priority: u32,
    #[serde(rename = "Datacenters", default)]
    pub datacenters: Vec<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Allocation {
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Name")]
    pub name: String,
    #[serde(rename = "NodeID")]
    pub node_id: String,
    #[serde(rename = "NodeName", default)]
    pub node_name: String,
    #[serde(rename = "TaskGroup")]
    pub task_group: String,
    #[serde(rename = "ClientStatus")]
    pub client_status: String,
    #[serde(rename = "DesiredStatus")]
    pub desired_status: String,
}

#[derive(Clone)]
pub struct NomadClient {
    pub base_url: String,
    pub default_namespace: String,
    token: Option<String>,
    client: reqwest::Client,
}

impl NomadClient {
    /// Build a client from standard Nomad environment variables:
    /// - `NOMAD_ADDR`         — base URL (default: http://127.0.0.1:4646)
    /// - `NOMAD_TOKEN`        — ACL token
    /// - `NOMAD_NAMESPACE`    — default namespace (default: "default")
    /// - `NOMAD_CACERT`       — path to PEM CA certificate
    /// - `NOMAD_CLIENT_CERT`  — path to PEM client certificate
    /// - `NOMAD_CLIENT_KEY`   — path to PEM client private key
    /// - `NOMAD_SKIP_VERIFY`  — skip TLS certificate verification (any non-empty value)
    pub fn from_env() -> Result<Self> {
        let base_url = std::env::var("NOMAD_ADDR")
            .unwrap_or_else(|_| "http://127.0.0.1:4646".to_string())
            .trim_end_matches('/')
            .to_string();
        let token = std::env::var("NOMAD_TOKEN").ok();
        let default_namespace = std::env::var("NOMAD_NAMESPACE")
            .unwrap_or_else(|_| "default".to_string());

        let mut builder = reqwest::Client::builder();

        // Custom CA certificate
        if let Ok(ca_path) = std::env::var("NOMAD_CACERT") {
            let ca_pem = fs::read(&ca_path)
                .with_context(|| format!("reading NOMAD_CACERT: {ca_path}"))?;
            let ca_cert = reqwest::Certificate::from_pem(&ca_pem)
                .context("parsing NOMAD_CACERT")?;
            builder = builder.add_root_certificate(ca_cert);
        }

        // Client certificate authentication
        if let (Ok(cert_path), Ok(key_path)) = (
            std::env::var("NOMAD_CLIENT_CERT"),
            std::env::var("NOMAD_CLIENT_KEY"),
        ) {
            let cert_pem = fs::read(&cert_path)
                .with_context(|| format!("reading NOMAD_CLIENT_CERT: {cert_path}"))?;
            let key_pem = fs::read(&key_path)
                .with_context(|| format!("reading NOMAD_CLIENT_KEY: {key_path}"))?;
            let identity = reqwest::Identity::from_pkcs8_pem(&cert_pem, &key_pem)
                .context("building TLS identity from NOMAD_CLIENT_CERT / NOMAD_CLIENT_KEY")?;
            builder = builder.identity(identity);
        }

        // Skip TLS verification
        if std::env::var("NOMAD_SKIP_VERIFY").is_ok_and(|v| !v.is_empty()) {
            builder = builder.danger_accept_invalid_certs(true);
        }

        let client = builder.build().context("building HTTP client")?;
        Ok(Self { base_url, default_namespace, token, client })
    }

    fn get(&self, url: &str) -> reqwest::RequestBuilder {
        let mut req = self.client.get(url);
        if let Some(token) = &self.token {
            req = req.header("X-Nomad-Token", token);
        }
        req
    }

    fn post(&self, url: &str) -> reqwest::RequestBuilder {
        let mut req = self.client.post(url);
        if let Some(token) = &self.token {
            req = req.header("X-Nomad-Token", token);
        }
        req
    }

    pub async fn list_deployments(&self, namespace: &str) -> Result<Vec<Deployment>> {
        let url = format!("{}/v1/deployments?namespace={}", self.base_url, namespace);
        Ok(self.get(&url).send().await?.json::<Vec<Deployment>>().await?)
    }

    pub async fn list_deployment_allocations(&self, deployment_id: &str) -> Result<Vec<Allocation>> {
        let url = format!("{}/v1/deployment/allocations/{}", self.base_url, deployment_id);
        Ok(self.get(&url).send().await?.json::<Vec<Allocation>>().await?)
    }

    pub async fn list_namespaces(&self) -> Result<Vec<Namespace>> {
        let url = format!("{}/v1/namespaces", self.base_url);
        Ok(self.get(&url).send().await?.json::<Vec<Namespace>>().await?)
    }

    pub async fn list_jobs(&self, namespace: &str) -> Result<Vec<Job>> {
        let url = format!("{}/v1/jobs?namespace={}", self.base_url, namespace);
        Ok(self.get(&url).send().await?.json::<Vec<Job>>().await?)
    }

    pub async fn event_stream_response(
        &self,
        topics: &[String],
        index: u64,
    ) -> Result<reqwest::Response> {
        let mut params: Vec<String> = topics
            .iter()
            .map(|t| format!("topic={}", t))
            .collect();
        if index > 0 {
            params.push(format!("index={}", index));
        }
        let url = if params.is_empty() {
            format!("{}/v1/event/stream", self.base_url)
        } else {
            format!("{}/v1/event/stream?{}", self.base_url, params.join("&"))
        };
        Ok(self.get(&url).send().await?)
    }

    pub async fn restart_allocation(&self, alloc_id: &str) -> Result<()> {
        let url = format!("{}/v1/client/allocation/{}/restart", self.base_url, alloc_id);
        self.post(&url).send().await?.error_for_status()?;
        Ok(())
    }

    pub async fn list_job_allocations(
        &self,
        job_id: &str,
        namespace: &str,
    ) -> Result<Vec<Allocation>> {
        let url = format!(
            "{}/v1/job/{}/allocations?namespace={}",
            self.base_url, job_id, namespace
        );
        Ok(self.get(&url).send().await?.json::<Vec<Allocation>>().await?)
    }
}
