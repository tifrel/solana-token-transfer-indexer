//! Shared temporary-file setup for tests that need independent SQLite connections.

use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

/// Owns an isolated directory so the database and its journal files are cleaned up together.
pub struct DatabaseFile {
    pub directory: PathBuf,
    path: String,
}

impl DatabaseFile {
    /// Reserve a unique directory without creating or initializing the database itself.
    pub fn new() -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "helius-test-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT_ID.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir(&directory).unwrap();
        let path = directory
            .join("transfers.sqlite")
            .to_str()
            .unwrap()
            .to_owned();
        Self { directory, path }
    }

    /// Expose the same database path to all connections in a test.
    pub fn path(&self) -> &str {
        &self.path
    }
}

impl Drop for DatabaseFile {
    /// Remove sidecars as well as the database after the test's connections leave scope.
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}
