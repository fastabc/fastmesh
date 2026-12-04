// Package registrationv1 contains the mesh node registration wire contract.
package registrationv1

//go:generate protoc -I ../../proto --go_out=../../.. --go_opt=module=github.com/fastabc/fastmesh --go-grpc_out=../../.. --go-grpc_opt=module=github.com/fastabc/fastmesh ../../proto/fastmesh/registration/v1/registration.proto
