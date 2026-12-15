use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    #[error("JSON serialization/deserialization failed: {0}")]
    Json(#[from] serde_json::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Apify API error (status {status}): {body}")]
    Api { status: u16, body: String },

    #[error("User budget limit (maxTotalChargeUsd) reached while charging event '{event_name}'")]
    BudgetExceeded { event_name: String },

    #[error("Missing required Apify environment variable: {0}")]
    MissingEnv(&'static str),
}

pub type Result<T> = std::result::Result<T, CoreError>;
