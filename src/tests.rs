//! Checks configuration and startup without reading local credentials or polling live streams.

use super::{Config, ConfigLayer, init_workers, test_support::DatabaseFile};
use confique::{Config as _, Layer as _};

/// Workers need a shared file, so absent, blank, and private in-memory databases are rejected.
#[test]
fn database_path_is_required_and_must_be_a_nonblank_file_path() {
    for path in [None, Some(""), Some(" \t\n "), Some(":memory:")] {
        let layer = ConfigLayer {
            api_key: Some("dummy-key".into()),
            endpoint: Some("https://example.invalid".into()),
            rpc_endpoint: Some("https://example.invalid".into()),
            max_rps: None,
            database_path: path.map(str::to_owned),
            backfill_threshold: Some(123),
            backfill_interval_default: Some(123),
            yaml: None,
        };
        let result = layer
            .validate()
            .and_then(|()| Config::builder().layer(layer).load());
        assert!(result.is_err());
    }
}

/// The database registry, not environment variables, determines which mints are indexed.
#[test]
fn application_config_does_not_require_an_environment_mint() {
    let config = Config::builder()
        .layer(ConfigLayer {
            api_key: Some("dummy-key".into()),
            endpoint: Some("https://example.invalid".into()),
            rpc_endpoint: Some("https://example.invalid".into()),
            max_rps: None,
            database_path: Some("transfers.sqlite".into()),
            backfill_threshold: Some(123),
            backfill_interval_default: Some(123),
            yaml: None,
        })
        .load()
        .unwrap();
    assert_eq!(config.database_path, "transfers.sqlite");
    assert_eq!(config.max_rps.get(), 10);
    assert!(!config.yaml);
}

#[test]
fn helius_max_rps_can_be_explicitly_configured() {
    let config = Config::builder()
        .layer(ConfigLayer {
            api_key: Some("dummy-key".into()),
            endpoint: Some("https://example.invalid".into()),
            rpc_endpoint: Some("https://example.invalid".into()),
            max_rps: Some(2.try_into().unwrap()),
            database_path: Some("transfers.sqlite".into()),
            backfill_threshold: Some(123),
            backfill_interval_default: Some(123),
            yaml: None,
        })
        .load()
        .unwrap();
    assert_eq!(config.max_rps.get(), 2);
}

#[test]
fn helius_max_rps_deserialization_rejects_zero_and_invalid_values() {
    for value in [
        serde_json::json!(0),
        serde_json::json!(-1),
        serde_json::json!(1.5),
        serde_json::json!("invalid"),
        serde_json::json!(u64::from(u32::MAX) + 1),
    ] {
        assert!(
            serde_json::from_value::<ConfigLayer>(serde_json::json!({"max_rps": value})).is_err(),
            "accepted invalid max_rps: {value}"
        );
    }
    let layer: ConfigLayer = serde_json::from_value(serde_json::json!({"max_rps": 2})).unwrap();
    assert_eq!(layer.max_rps.unwrap().get(), 2);
}

/// Startup must prepare every registered subscription without polling its lazy SDK stream.
#[test]
fn initialization_prepares_one_stream_per_registered_mint() {
    let file = DatabaseFile::new();
    let cfg = Config {
        api_key: "dummy-key".into(),
        endpoint: "https://example.invalid".into(),
        rpc_endpoint: "https://example.invalid".into(),
        max_rps: 10.try_into().unwrap(),
        database_path: file.path().to_owned(),
        backfill_threshold: 123,
        backfill_interval_default: 123,
        yaml: false,
    };
    {
        let database = crate::database::Database::connect(file.path()).unwrap();
        database.initialize().unwrap();
        let rpc =
            crate::rpc::RpcClient::new(&cfg.rpc_endpoint, &cfg.api_key, cfg.max_rps, cfg.yaml)
                .unwrap();
        let workers = init_workers(&cfg, &database, 123, &rpc).unwrap();
        let mints = database.read_mints().unwrap();

        assert_eq!(
            workers
                .iter()
                .map(|indexer| indexer.address())
                .collect::<Vec<_>>(),
            mints
                .iter()
                .map(|(mint, _)| mint.address.as_str())
                .collect::<Vec<_>>()
        );
    }
}

/// Both slot settings must be supplied; zero is allowed for an exact-head streaming window or start.
#[test]
fn backfill_slot_settings_are_required_without_implicit_defaults() {
    for (threshold, interval) in [(None, Some(100)), (Some(100), None)] {
        let result = Config::builder()
            .layer(ConfigLayer {
                api_key: Some("dummy-key".into()),
                endpoint: Some("https://example.invalid".into()),
                rpc_endpoint: Some("https://example.invalid".into()),
                max_rps: None,
                database_path: Some("transfers.sqlite".into()),
                backfill_threshold: threshold,
                backfill_interval_default: interval,
                yaml: None,
            })
            .load();
        assert!(result.is_err());
    }
    let cfg = Config::builder()
        .layer(ConfigLayer {
            api_key: Some("dummy-key".into()),
            endpoint: Some("https://example.invalid".into()),
            rpc_endpoint: Some("https://example.invalid".into()),
            max_rps: None,
            database_path: Some("transfers.sqlite".into()),
            backfill_threshold: Some(0),
            backfill_interval_default: Some(0),
            yaml: None,
        })
        .load()
        .unwrap();
    assert_eq!(cfg.backfill_threshold, 0);
    assert_eq!(cfg.backfill_interval_default, 0);
}

/// Raw input dumps are an explicit opt-in rather than the default logging format.
#[test]
fn yaml_output_can_be_explicitly_enabled() {
    let config = Config::builder()
        .layer(ConfigLayer {
            api_key: Some("dummy-key".into()),
            endpoint: Some("https://example.invalid".into()),
            rpc_endpoint: Some("https://example.invalid".into()),
            database_path: Some("transfers.sqlite".into()),
            backfill_threshold: Some(123),
            backfill_interval_default: Some(123),
            max_rps: None,
            yaml: Some(true),
        })
        .load()
        .unwrap();
    assert!(config.yaml);
}
