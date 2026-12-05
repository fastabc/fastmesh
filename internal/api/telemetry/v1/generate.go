// Package telemetryv1 contains the internal wire contract for host resource telemetry.
package telemetryv1

//go:generate protoc -I ../../../../api/proto --go_out=../../../.. --go_opt=module=github.com/fastabc/fastmesh --go-grpc_out=../../../.. --go-grpc_opt=module=github.com/fastabc/fastmesh ../../../../api/proto/fastmesh/telemetry/v1/telemetry.proto
