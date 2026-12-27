use bytes::Bytes;
use glirulus_core::error::BoxError;
use glirulus_runtime::serialization::JsonCodec;
use glirulus_runtime::{BranchKey, execute_continuation_async, task, workflow};

#[derive(BranchKey)]
enum Route {
    Accepted,
}

#[task(id = "macro_consumer.decorate")]
async fn decorate(input: u32) -> String {
    format!("{input}:{}", Route::Accepted.as_key())
}

#[tokio::test]
async fn public_macros_execute_with_renamed_crate_paths() -> Result<(), BoxError> {
    // Omitting codec also exercises workflow!'s generated Runtime crate path.
    let workflow: glirulus_core::workflow::SerializableWorkflow<JsonCodec, u32> = workflow! {
        name: "macro-consumer",
        steps: [decorate],
    }?;
    let output = execute_continuation_async(
        workflow.continuation(),
        Bytes::from_static(b"41"),
        &JsonCodec,
    )
    .await?;
    assert_eq!(serde_json::from_slice::<String>(&output)?, "41:accepted");
    Ok(())
}

#[tokio::test]
async fn task_macro_preserves_inject_first_param_order_and_max_delay_version() {
    use glirulus_core::task::CoreTask;
    use std::time::Duration;

    #[glirulus_runtime::task(
        id = "concat_inject_first",
        retries = 3,
        backoff = "100ms",
        max_delay = "30s",
        version = "v2"
    )]
    async fn concat_inject_first(
        #[inject] prefix: String,
        input: String,
    ) -> Result<String, glirulus_core::error::BoxError> {
        Ok(format!("{prefix}:{input}"))
    }

    let task = ConcatInjectFirstTask::new("DEP".to_string());
    let out = task.run("INPUT".to_string()).await.unwrap();
    assert_eq!(out, "DEP:INPUT");

    let meta = ConcatInjectFirstTask::metadata();
    assert_eq!(meta.version.as_deref(), Some("v2"));
    let policy = meta.retries.expect("retry policy");
    assert_eq!(policy.max_retries, 3);
    assert_eq!(policy.max_delay, Some(Duration::from_secs(30)));
}
