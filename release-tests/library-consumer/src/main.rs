use async_trait::async_trait;
use redis_mcp::{
    AccessMode, DirectRedis, DirectRedisCluster, RedisCommand, RedisDeployment, RedisError,
    RedisErrorKind, RedisExecutor, RedisMcp, RedisValue, ToolFamily, validate_redis_target_url,
};

// This fixture has no direct tower-mcp or redis-tower dependency. Everything
// below must resolve through redis-mcp's re-exports.
#[allow(dead_code)]
fn wrap_standalone(client: redis_mcp::redis_tower::MultiplexedClient) -> DirectRedis {
    DirectRedis::from_multiplexed_client(client)
}

#[allow(dead_code)]
fn wrap_cluster(
    client: redis_mcp::redis_tower_cluster::MultiplexedClusterClient,
) -> DirectRedisCluster {
    DirectRedisCluster::from_multiplexed_client(client)
}

#[allow(dead_code)]
fn value_from_frame(frame: redis_mcp::redis_tower_core::Frame) -> RedisValue {
    RedisValue::from(frame)
}

#[cfg(not(any(
    feature = "minimal",
    feature = "library-default",
    feature = "library-full"
)))]
compile_error!("select one release-consumer feature");

#[derive(Clone, Copy)]
struct StubRedis;

#[async_trait]
impl RedisExecutor for StubRedis {
    async fn execute(&self, command: RedisCommand) -> Result<RedisValue, RedisError> {
        Err(RedisError::new(
            RedisErrorKind::Other,
            format!("{} is not executed by the release consumer", command.name()),
        ))
    }
}

fn main() {
    validate_redis_target_url(
        "redis://127.0.0.1:1/",
        RedisDeployment::Standalone,
    )
    .expect("offline standalone target validation");
    assert_eq!(
        validate_redis_target_url("redis://127.0.0.1:1/1", RedisDeployment::Cluster)
            .expect_err("Cluster rejects nonzero database")
            .code(),
        Some("CLUSTER_DATABASE_UNSUPPORTED")
    );
    let router = RedisMcp::builder(StubRedis)
        .access(AccessMode::ReadOnly)
        .family(ToolFamily::Strings)
        .build();
    let app = redis_mcp::tower_mcp::McpRouter::new()
        .server_info("release-consumer", "0.0.0")
        .merge(router);
    drop(app);
}
