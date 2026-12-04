// Package endpointv1 contains the mesh endpoint registry wire contract.
package endpointv1

//go:generate protoc -I ../../proto --go_out=../../.. --go_opt=module=github.com/fastabc/fastmesh --go-grpc_out=../../.. --go-grpc_opt=module=github.com/fastabc/fastmesh ../../proto/fastmesh/endpoint/v1/endpoint.proto
