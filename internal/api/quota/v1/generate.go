// Package quotav1 contains the internal wire contract for distributed usage quota credit leasing.
package quotav1

//go:generate protoc -I ../../../../api/proto --go_out=../../../.. --go_opt=module=github.com/fastabc/fastmesh --go-grpc_out=../../../.. --go-grpc_opt=module=github.com/fastabc/fastmesh ../../../../api/proto/fastmesh/quota/v1/quota.proto
