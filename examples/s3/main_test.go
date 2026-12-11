package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/storage"
)

// TestDownloadRedactsTransportURLs prevents an example error from logging a bearer grant.
func TestDownloadRedactsTransportURLs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		connection, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = connection.Close()
	}))
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := download(ctx, storage.SignedRequest{URL: server.URL + "/?signature=secret-bearer", Method: http.MethodGet}, io.Discard)
	if err == nil || strings.Contains(err.Error(), "secret-bearer") {
		t.Fatalf("unsafe transport error: %v", err)
	}
}
