package node

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
)

func TestHTTPClientCompletesStreamingBeyondConnectTimeout(t *testing.T) {
	timeout := 100 * time.Millisecond
	client, server, lis, _ := runtimeNodePair(t, timeout, true)
	ref := ServiceRef{Service: "payments", Port: "api"}
	srv := &http.Server{ConnContext: dataplane.PeerContext, Handler: server.runtime.HTTPHandler(ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for range 4 {
			_, _ = io.WriteString(w, "x")
			w.(http.Flusher).Flush()
			time.Sleep(timeout)
		}
	}))}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Close()
	hc := client.HTTPClient(ref)
	defer hc.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", "http://payments/", nil)
	response, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || string(body) != "xxxx" {
		t.Fatalf("body=%q err=%v", body, err)
	}
}
