use axum::{
    Json, Router,
    extract::{Path, State},
    routing::get,
};
use leani_primitives::{BlockNumber, BlockRange};
use leani_processor_account_state::{
    ACCOUNT_COLLECTION, ACCOUNT_VERSION_COLLECTION, AccountStateProcessor, CODE_COLLECTION,
    STORAGE_COLLECTION, STORAGE_VERSION_COLLECTION, TOKEN_BALANCE_COLLECTION,
    TOKEN_BALANCE_VERSION_COLLECTION, account_key, is_version_of, storage_key, token_balance_key,
    version_scan_after,
};
use leani_store_sqlite::QuerySnapshotEntity;
use serde_json::Value;

use crate::{ApiError, QueryContext, QueryExtension, finality_name, parse_address};

/// Account and storage reads backed by one `account-state` instance.
#[derive(Clone, Copy, Debug, Default)]
pub struct AccountStateQueryExtension;

impl QueryExtension for AccountStateQueryExtension {
    fn id(&self) -> &'static str {
        "account-state-v1"
    }

    fn alias(&self) -> Option<&str> {
        Some("state")
    }

    fn routes(&self) -> Router<QueryContext> {
        Router::new()
            .route("/accounts/{address}", get(account))
            .route("/accounts/{address}/blocks/{block}", get(account_at))
            .route("/storage/{contract}/{slot}", get(storage))
            .route("/storage/{contract}/{slot}/blocks/{block}", get(storage_at))
            .route("/code/{hash}", get(code))
            .route("/token-balances/{token}/{holder}", get(token_balance))
            .route(
                "/token-balances/{token}/{holder}/blocks/{block}",
                get(token_balance_at),
            )
    }
}

async fn token_balance(
    State(context): State<QueryContext>,
    Path((token, holder)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let key = token_balance_key(parse_address(&token)?, parse_address(&holder)?);
    let stored = context
        .output_entity(TOKEN_BALANCE_COLLECTION, &key)
        .await?
        .ok_or_else(|| {
            ApiError::not_found(
                "no block since a Transfer named the holder has written its balance slot",
            )
        })?;
    render(&context, TOKEN_BALANCE_COLLECTION, &stored)
}

async fn token_balance_at(
    State(context): State<QueryContext>,
    Path((token, holder, block)): Path<(String, String, u64)>,
) -> Result<Json<Value>, ApiError> {
    let key = token_balance_key(parse_address(&token)?, parse_address(&holder)?);
    let stored = version_at(
        &context,
        TOKEN_BALANCE_VERSION_COLLECTION,
        &key,
        BlockNumber(block),
    )
    .await?
    .ok_or_else(|| {
        ApiError::not_found(
            "the holder had no kept balance from the processor's start to this block",
        )
    })?;
    render(&context, TOKEN_BALANCE_VERSION_COLLECTION, &stored)
}

async fn account(
    State(context): State<QueryContext>,
    Path(address): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let key = account_key(parse_address(&address)?);
    let stored = context
        .output_entity(ACCOUNT_COLLECTION, &key)
        .await?
        .ok_or_else(|| {
            ApiError::not_found("no block since the processor's start changed the account")
        })?;
    render(&context, ACCOUNT_COLLECTION, &stored)
}

async fn account_at(
    State(context): State<QueryContext>,
    Path((address, block)): Path<(String, u64)>,
) -> Result<Json<Value>, ApiError> {
    let key = account_key(parse_address(&address)?);
    let stored = version_at(
        &context,
        ACCOUNT_VERSION_COLLECTION,
        &key,
        BlockNumber(block),
    )
    .await?
    .ok_or_else(|| {
        ApiError::not_found("no block from the processor's start to this one changed the account")
    })?;
    render(&context, ACCOUNT_VERSION_COLLECTION, &stored)
}

async fn storage(
    State(context): State<QueryContext>,
    Path((contract, slot)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let key = storage_key(parse_address(&contract)?, parse_word(&slot)?);
    let stored = context
        .output_entity(STORAGE_COLLECTION, &key)
        .await?
        .ok_or_else(|| {
            ApiError::not_found("no block since the processor's start wrote the slot")
        })?;
    render(&context, STORAGE_COLLECTION, &stored)
}

async fn storage_at(
    State(context): State<QueryContext>,
    Path((contract, slot, block)): Path<(String, String, u64)>,
) -> Result<Json<Value>, ApiError> {
    let key = storage_key(parse_address(&contract)?, parse_word(&slot)?);
    let stored = version_at(
        &context,
        STORAGE_VERSION_COLLECTION,
        &key,
        BlockNumber(block),
    )
    .await?
    .ok_or_else(|| {
        ApiError::not_found("no block from the processor's start to this one wrote the slot")
    })?;
    render(&context, STORAGE_VERSION_COLLECTION, &stored)
}

async fn code(
    State(context): State<QueryContext>,
    Path(hash): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let hash = parse_word(&hash)?;
    let stored = context
        .output_entity(CODE_COLLECTION, &hash)
        .await?
        .ok_or_else(|| {
            ApiError::not_found("no block since the processor's start deployed this code")
        })?;
    render(&context, CODE_COLLECTION, &stored)
}

/// The newest version of `key` at or before `block`, once the processor has
/// reduced `block`: later blocks cannot have changed it yet.
async fn version_at(
    context: &QueryContext,
    collection: &str,
    key: &[u8],
    block: BlockNumber,
) -> Result<Option<QuerySnapshotEntity>, ApiError> {
    let keeps_history = context
        .processor()
        .as_any()
        .downcast_ref::<AccountStateProcessor>()
        .is_some_and(|processor| processor.config().history);
    if !keeps_history {
        return Err(ApiError::invalid(
            "this account-state instance keeps no history; set history = true",
        ));
    }
    context
        .require_complete_coverage(BlockRange::single(block))
        .await?;
    let after = version_scan_after(key, block);
    Ok(context
        .scan_output(collection, Some(&after), 1)
        .await?
        .into_iter()
        .next()
        .filter(|stored| is_version_of(key, &stored.key)))
}

fn render(
    context: &QueryContext,
    collection: &str,
    stored: &QuerySnapshotEntity,
) -> Result<Json<Value>, ApiError> {
    let mut value = context
        .processor()
        .entity_json(collection, &stored.key, &stored.value)
        .map_err(|error| ApiError::internal(&format!("stored state is invalid: {error}")))?
        .ok_or_else(|| ApiError::internal("stored state has no JSON form"))?;
    // The entity keeps the finality its block had when reduced.
    if let Some(object) = value.as_object_mut()
        && object.contains_key("finality")
    {
        object.insert("finality".to_owned(), finality_name(stored.finality).into());
    }
    Ok(Json(value))
}

/// A 0x-prefixed word of up to 32 bytes, left-padded: a slot, key or hash.
fn parse_word(value: &str) -> Result<[u8; 32], ApiError> {
    leani_processor_account_state::parse_word(value).ok_or_else(|| {
        ApiError::invalid("expected a 0x-prefixed hexadecimal word of at most 32 bytes")
    })
}
