package contracts

//go:generate protoc -I ../proto --go_out=paths=source_relative:../gen ../proto/twilight/agent/common/v1/common.proto ../proto/twilight/agent/machine/v1/command.proto ../proto/twilight/agent/machine/v1/query.proto ../proto/twilight/agent/effect/v1/executor.proto
