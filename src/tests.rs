//! Checks configuration and startup without reading local credentials or polling live streams.

use super::{Config, ConfigLayer, init, test_support::DatabaseFile};
use confique::{Config as _, Layer as _};

/// Workers need a shared file, so absent, blank, and private in-memory databases are rejected.
#[test]
fn database_path_is_required_and_must_be_a_nonblank_file_path() {
    for path in [None, Some(""), Some(" \t\n "), Some(":memory:")] {
        let layer = ConfigLayer {
            api_key: Some("dummy-key".into()),
            endpoint: Some("https://example.invalid".into()),
            database_path: path.map(str::to_owned),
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
            database_path: Some("transfers.sqlite".into()),
            yaml: None,
        })
        .load()
        .unwrap();
    assert_eq!(config.database_path, "transfers.sqlite");
    assert!(!config.yaml);
}

/// Startup must prepare every registered subscription without polling its lazy SDK stream.
#[test]
fn initialization_prepares_one_stream_per_registered_mint() {
    let file = DatabaseFile::new();
    let cfg = Config {
        api_key: "dummy-key".into(),
        endpoint: "https://example.invalid".into(),
        database_path: file.path().to_owned(),
        yaml: false,
    };
    {
        let (database, workers) = init(&cfg).unwrap();
        let mints = database.mints().unwrap();

        assert_eq!(
            workers
                .iter()
                .map(|indexer| indexer.address())
                .collect::<Vec<_>>(),
            mints
                .iter()
                .map(|mint| mint.address.as_str())
                .collect::<Vec<_>>()
        );
    }
}

/// Normalized YAML is an explicit opt-in rather than the default logging format.
#[test]
fn yaml_output_can_be_explicitly_enabled() {
    let config = Config::builder()
        .layer(ConfigLayer {
            api_key: Some("dummy-key".into()),
            endpoint: Some("https://example.invalid".into()),
            database_path: Some("transfers.sqlite".into()),
            yaml: Some(true),
        })
        .load()
        .unwrap();
    assert!(config.yaml);
}
