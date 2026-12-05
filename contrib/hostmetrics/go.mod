module github.com/fastabc/fastmesh/contrib/hostmetrics

go 1.27.4

require (
	github.com/fastabc/fastmesh v0.0.0
	golang.org/x/sys v0.49.0
)

require github.com/spiffe/go-spiffe/v2 v2.9.0 // indirect

replace github.com/fastabc/fastmesh => ../..
