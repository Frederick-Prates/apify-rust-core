# apify-rust-core

Lightweight, zero-overhead Rust runtime SDK for building **Apify Actors** with:

- Default Key-Value Store (`INPUT`, `OUTPUT`) and **Named Key-Value Stores** for persistent cross-run state
- Batched **Dataset** publishing (`push_data`)
- Native **Pay-Per-Event (PPE)** billing (`POST /v2/actor-runs/{runId}/charge`) with UUID `idempotency-key`, `429` retry, `402` budget-limit handling (`maxTotalChargeUsd`), and graceful `405` fallback in unmonetized test runs
- Built-in **Apify Proxy** URL builder
- Automatic local `storage/` emulation when running offline

## Usage

```toml
[dependencies]
apify-rust-core = { git = "https://github.com/Frederick-Prates/apify-rust-core", tag = "v0.1.0" }
```
