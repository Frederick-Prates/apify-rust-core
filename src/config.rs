use std::env;
use std::path::PathBuf;

/// Runtime configuration populated from Apify platform environment variables.
/// Falls back cleanly to local `storage/` emulation when running outside Apify.
#[derive(Debug, Clone)]
pub struct ApifyConfig {
    pub is_at_home: bool,
    pub api_base_url: String,
    pub token: Option<String>,
    pub run_id: Option<String>,
    pub default_dataset_id: String,
    pub default_kv_store_id: String,
    pub local_storage_dir: PathBuf,
    pub max_total_charge_usd: Option<f64>,
    pub proxy_password: Option<String>,
    pub proxy_hostname: String,
    pub proxy_port: u16,
}

impl ApifyConfig {
    pub fn from_env() -> Self {
        let is_at_home = env::var("APIFY_IS_AT_HOME")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        let api_base_url = env::var("APIFY_API_BASE_URL")
            .unwrap_or_else(|_| "https://api.apify.com".to_string())
            .trim_end_matches('/')
            .to_string();

        let token = env::var("APIFY_TOKEN").ok().filter(|s| !s.trim().is_empty());
        let run_id = env::var("APIFY_ACTOR_RUN_ID")
            .ok()
            .filter(|s| !s.trim().is_empty());

        let default_dataset_id = env::var("APIFY_DEFAULT_DATASET_ID")
            .unwrap_or_else(|_| "default".to_string());
        let default_kv_store_id = env::var("APIFY_DEFAULT_KEY_VALUE_STORE_ID")
            .unwrap_or_else(|_| "default".to_string());

        let local_storage_dir = env::var("APIFY_LOCAL_STORAGE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("storage"));

        let max_total_charge_usd = env::var("ACTOR_MAX_TOTAL_CHARGE_USD")
            .ok()
            .and_then(|v| v.parse::<f64>().ok());

        let proxy_password = env::var("APIFY_PROXY_PASSWORD")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let proxy_hostname = env::var("APIFY_PROXY_HOSTNAME")
            .unwrap_or_else(|_| "proxy.apify.com".to_string());
        let proxy_port = env::var("APIFY_PROXY_PORT")
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(8000);

        Self {
            is_at_home,
            api_base_url,
            token,
            run_id,
            default_dataset_id,
            default_kv_store_id,
            local_storage_dir,
            max_total_charge_usd,
            proxy_password,
            proxy_hostname,
            proxy_port,
        }
    }

    /// True when connected to the live Apify platform with a valid token.
    pub fn use_remote_api(&self) -> bool {
        self.is_at_home && self.token.is_some()
    }

    /// Builds an Apify Proxy URL (e.g., for residential or datacenter rotation) if configured.
    pub fn proxy_url(&self, groups: &[String], country: Option<&str>) -> Option<String> {
        let password = self.proxy_password.as_ref()?;
        let mut parts = Vec::new();
        if !groups.is_empty() {
            parts.push(format!("groups-{}", groups.join("+")));
        }
        if let Some(cc) = country {
            if !cc.trim().is_empty() {
                parts.push(format!("country-{}", cc.trim().to_uppercase()));
            }
        }
        let username = if parts.is_empty() {
            "auto".to_string()
        } else {
            parts.join(",")
        };
        Some(format!(
            "http://{username}:{password}@{}:{}",
            self.proxy_hostname, self.proxy_port
        ))
    }
}
