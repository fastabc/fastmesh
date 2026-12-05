module github.com/fastabc/fastmesh/contrib/otel

go 1.27.4

require (
	github.com/fastabc/fastmesh v0.0.0
	github.com/spiffe/go-spiffe/v2 v2.9.0
	go.opentelemetry.io/otel v1.35.0
	go.opentelemetry.io/otel/metric v1.35.0
	go.opentelemetry.io/otel/trace v1.35.0
)

replace github.com/fastabc/fastmesh => ../..
