//! Process configuration, command line interface, diagnostics, and lifecycle.

mod added_processors;
mod benchmark;
mod block_summaries;
mod builtin_processors;
pub mod cli;
pub mod config;
mod config_builder;
mod guide;
mod init;
mod l1_anchor;
mod local_state;
pub mod process;
pub mod processors;
mod subscribe;
mod uniswap_markets;
mod wasm_build;

pub use cli::{Cli, Command};
pub use config::{Config, ConfigError, ProcessorConfig, ValidatedConfig};
pub use leani_api::{
    ApiError, QueryContext, QueryExtension, QueryExtensionRegistration, QueryExtensionSummary,
};
pub use process::{Exit, run, run_cli_with_registry, run_with_registry, runtime};
pub use processors::{
    ProcessorAssembly, ProcessorComponents, ProcessorFactory, ProcessorFactoryContext,
    ProcessorFactoryError, ProcessorFactoryMetadata, ProcessorRegistry, ProcessorRegistryError,
};
