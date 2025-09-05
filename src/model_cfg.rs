use titanrt::connector::features::reqwest::connector::ReqwestConnectorConfig;
use titanrt::connector::features::reqwest::rate_limiter::RateLimitConfig;

#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub struct TokenScannerConfig {
    pub reqwest_conn: ReqwestConnectorConfig,
    pub reqwest_rate_limits: Vec<RateLimitConfig>,
}
