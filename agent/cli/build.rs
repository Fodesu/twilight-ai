fn main() {
    connectrpc_build::Config::new()
        .files(&["../proto/twilight/agent/v1/agent.proto"])
        .includes(&["../proto"])
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Connect RPC client");
}
