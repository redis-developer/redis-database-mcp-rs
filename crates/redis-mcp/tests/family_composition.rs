// Most of this file needs the strings family; the bundle checks below run in
// any feature set, including ones that leave the shared helpers unused.
#![cfg_attr(not(feature = "strings"), allow(unused_imports, dead_code))]

use async_trait::async_trait;
use redis_mcp::RedisMcpBuildError;
#[cfg(not(feature = "hashes"))]
use redis_mcp::tool_catalog;
use redis_mcp::{
    AccessMode, RedisCommand, RedisError, RedisErrorKind, RedisExecutor, RedisMcp, RedisValue,
    ToolBundle, ToolFamily, tool_names_for, tool_names_for_families,
};
use schemars::JsonSchema;
use serde::Deserialize;
use tower_mcp::{
    CallToolResult, McpRouter, ToolBuilder,
    client::{ChannelTransport, McpClient},
};

#[derive(Clone, Copy)]
struct StubRedis;

#[async_trait]
impl RedisExecutor for StubRedis {
    async fn execute(&self, command: RedisCommand) -> Result<RedisValue, RedisError> {
        Err(RedisError::new(
            RedisErrorKind::Other,
            format!("{} is not executed by this catalog test", command.name()),
        ))
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct HostStatusInput {}

async fn listed_names(router: McpRouter) -> Vec<String> {
    let client = McpClient::connect(ChannelTransport::new(router))
        .await
        .expect("connect family-composition client");
    client
        .initialize("redis-mcp-family-test", "0")
        .await
        .expect("initialize family-composition client");
    client
        .list_tools()
        .await
        .expect("list composed tools")
        .tools
        .into_iter()
        .map(|tool| tool.name)
        .collect()
}

#[cfg(feature = "strings")]
#[tokio::test]
async fn selected_family_merges_with_a_host_router() {
    let redis = RedisMcp::builder(StubRedis)
        .access(AccessMode::Full)
        .family(ToolFamily::Strings)
        .build();
    let host = McpRouter::new()
        .server_info("composed-host", "1")
        .tool(
            ToolBuilder::new("host_status")
                .description("Return host status.")
                .handler(|_input: HostStatusInput| async { Ok(CallToolResult::text("ready")) })
                .build(),
        )
        .merge(redis);

    let names = listed_names(host).await;
    assert!(names.iter().any(|name| name == "host_status"));
    assert!(names.iter().any(|name| name == "redis_get"));
    assert!(names.iter().any(|name| name == "redis_digest"));
    assert!(!names.iter().any(|name| name == "redis_scan"));
    assert!(!names.iter().any(|name| name == "redis_hget"));
    #[cfg(not(feature = "hashes"))]
    assert!(
        tool_catalog()
            .iter()
            .all(|metadata| metadata.name != "redis_hget")
    );

    let expected = tool_names_for_families(AccessMode::Full, [ToolFamily::Strings]);
    let redis_names = names
        .iter()
        .filter_map(|name| name.starts_with("redis_").then_some(name.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(redis_names, expected);
}

#[cfg(feature = "full")]
#[tokio::test]
async fn all_families_match_the_family_catalog_without_cross_cutting_tools() {
    let router = RedisMcp::builder(StubRedis)
        .access(AccessMode::Full)
        .families(ToolFamily::ALL.iter().copied())
        .build();
    let names = listed_names(router).await;
    assert_eq!(
        names,
        tool_names_for_families(AccessMode::Full, ToolFamily::ALL.iter().copied())
    );
    assert!(!names.iter().any(|name| name == "redis_info"));
    assert!(!names.iter().any(|name| name == "redis_command"));
}

#[cfg(all(feature = "strings", not(feature = "hashes")))]
#[test]
fn selecting_a_family_omitted_at_compile_time_fails_closed() {
    let result = RedisMcp::builder(StubRedis)
        .family(ToolFamily::Hashes)
        .try_build();
    assert!(matches!(
        result,
        Err(RedisMcpBuildError::FamilyNotCompiled(ToolFamily::Hashes))
    ));
}

#[test]
fn bundle_compile_state_matches_the_cargo_feature_set() {
    let gated = [
        (ToolBundle::Json, cfg!(feature = "json")),
        (ToolBundle::Search, cfg!(feature = "search")),
        (ToolBundle::TimeSeries, cfg!(feature = "timeseries")),
        (ToolBundle::Diagnostics, cfg!(feature = "diagnostics")),
        (ToolBundle::Sessions, cfg!(feature = "sessions")),
        (ToolBundle::Transactions, cfg!(feature = "transactions")),
        (ToolBundle::Scripting, cfg!(feature = "scripting")),
        (ToolBundle::Admin, cfg!(feature = "admin")),
        (ToolBundle::Bulk, cfg!(feature = "bulk")),
        (ToolBundle::Coordination, cfg!(feature = "coordination")),
        (ToolBundle::Guidance, cfg!(feature = "guidance")),
    ];
    for (bundle, compiled) in gated {
        assert_eq!(bundle.is_compiled(), compiled, "{bundle}");
        assert!(bundle.feature_name().is_some(), "{bundle}");
    }
    for bundle in [ToolBundle::Invocation, ToolBundle::Raw] {
        assert!(bundle.is_compiled(), "{bundle}");
        assert_eq!(bundle.feature_name(), None, "{bundle}");
    }
    assert_eq!(
        ToolBundle::Essentials.is_compiled(),
        cfg!(any(
            feature = "keyspace",
            feature = "strings",
            feature = "pubsub"
        ))
    );
    assert_eq!(ToolBundle::Essentials.feature_name(), None);
    assert_eq!(ToolBundle::DataStructures.feature_name(), None);
}

#[test]
fn selecting_a_bundle_omitted_at_compile_time_fails_closed() {
    for bundle in ToolBundle::ALL.iter().copied() {
        let result = RedisMcp::builder(StubRedis)
            .access(AccessMode::Full)
            .bundles([bundle])
            .try_build();
        if bundle.is_compiled() {
            assert!(
                !matches!(result, Err(RedisMcpBuildError::BundleNotCompiled(_))),
                "{bundle}"
            );
        } else {
            assert!(
                matches!(result, Err(RedisMcpBuildError::BundleNotCompiled(found)) if found == bundle),
                "{bundle}"
            );
        }
    }
}

// Cross-cutting bundles named by the consumer audit: each must be rejected by
// name in a build that omits its feature, rather than passing validation and
// advertising nothing.
#[cfg(not(any(
    feature = "sessions",
    feature = "transactions",
    feature = "coordination",
    feature = "diagnostics"
)))]
#[test]
fn cross_cutting_bundles_are_rejected_without_their_features() {
    for bundle in [
        ToolBundle::Sessions,
        ToolBundle::Transactions,
        ToolBundle::Coordination,
        ToolBundle::Diagnostics,
    ] {
        let error = RedisMcp::builder(StubRedis)
            .access(AccessMode::Full)
            .bundle(bundle)
            .try_build()
            .expect_err("uncompiled bundle is rejected");
        assert_eq!(error, RedisMcpBuildError::BundleNotCompiled(bundle));
        let feature = bundle
            .feature_name()
            .expect("gated bundle names its feature");
        assert!(error.to_string().contains(feature), "{error}");
    }
}

// The curated defaults shrink to what the build contains instead of failing,
// including to nothing at all.
#[tokio::test]
async fn default_bundles_are_filtered_to_the_compiled_set() {
    let router = RedisMcp::builder(StubRedis)
        .try_build()
        .expect("defaults always build");
    let expected = tool_names_for(
        AccessMode::ReadOnly,
        ToolBundle::DEFAULTS
            .iter()
            .copied()
            .filter(|bundle| bundle.is_compiled()),
        false,
    );
    // A router with no tools does not answer tools/list at all.
    if expected.is_empty() {
        return;
    }
    let names = listed_names(router).await;
    let redis_names = names
        .iter()
        .filter_map(|name| name.starts_with("redis_").then_some(name.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(redis_names, expected);
    assert_eq!(
        names.iter().any(|name| name == "redis_info"),
        cfg!(feature = "diagnostics")
    );
}
