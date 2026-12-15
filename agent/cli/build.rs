fn main() {
    connectrpc_build::Config::new()
        .files(&[
            "../proto/twilight/agent/v1/agent.proto",
            "../proto/twilight/agent/common/v1/common.proto",
            "../proto/twilight/agent/machine/v1/command.proto",
            "../proto/twilight/agent/machine/v1/query.proto",
            "../proto/twilight/agent/effect/v1/executor.proto",
        ])
        .includes(&["../proto"])
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Connect RPC client");
}
