package s3storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/smithy-go"
	"github.com/go-hypercube/go-hypercube/storage"
)

// wireStore sends real SDK requests to a bounded, loopback-only fixture.
func wireStore(t *testing.T, handler http.HandlerFunc, partSize int64) *Store {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	store, err := New(Options{
		Client:         testClient(server.URL, "wire", "test-secret", "us-east-1", ""),
		Bucket:         "bucket",
		PartSize:       partSize,
		CleanupTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// TestSignedPutBindsAttributes catches SDK removal of Content-Type for bodyless signing.
func TestSignedPutBindsAttributes(t *testing.T) {
	s := wireStore(t, http.NotFound, 0)
	grant, err := s.SignPut(t.Context(), "dir/a +b", storage.PutSignOptions{Expiry: time.Minute, PutOptions: storage.PutOptions{ContentType: "text/plain", Metadata: map[string]string{"Owner": "alice"}}})
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(grant.URL)
	if err != nil {
		t.Fatal(err)
	}
	signed := u.Query().Get("X-Amz-SignedHeaders")
	if grant.Method != http.MethodPut || grant.Headers.Get("Content-Type") != "text/plain" || !strings.Contains(signed, "content-type") || u.Path != "/bucket/dir/a +b" {
		t.Fatalf("grant method=%q, headers=%v, path=%s signed=%s", grant.Method, grant.Headers, u.Path, signed)
	}
}

// errStream identifies an input failure injected after multipart initiation.
var errStream = errors.New("source interrupted")

// stoppedInput cancels an operation and fails the next read.
type stoppedInput struct {
	// cancel ends the parent operation before cleanup.
	cancel context.CancelFunc
}

// Read simulates an interrupted source without relying on timing.
func (r stoppedInput) Read([]byte) (int, error) { r.cancel(); return 0, errStream }

// TestFailedStreamCleansUp checks the canceled operation still aborts its multipart upload.
func TestFailedStreamCleansUp(t *testing.T) {
	var aborted atomic.Bool
	s := wireStore(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Has("uploads"):
			_, _ = io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>interrupted</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodDelete && r.URL.Query().Get("uploadId") == "interrupted":
			aborted.Store(true)
			http.Error(w, "<Error><Code>AccessDenied</Code></Error>", http.StatusForbidden)
		case r.Method == http.MethodPut:
			w.Header().Set("ETag", `"part"`)
		default:
			http.NotFound(w, r)
		}
	}, storage.MinPartSize)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := s.Put(ctx, "key", io.MultiReader(strings.NewReader(strings.Repeat("x", int(storage.MinPartSize))), stoppedInput{cancel}), storage.PutOptions{})
	var failure transfermanager.MultipartUploadError
	var provider smithy.APIError
	if !aborted.Load() || !errors.Is(err, errStream) || !errors.As(err, &failure) || failure.UploadID() != "interrupted" || !errors.As(err, &provider) || provider.ErrorCode() != "AccessDenied" {
		t.Fatalf("aborted=%v, err=%v", aborted.Load(), err)
	}
}

// TestMultipartCopyPinsVersion verifies ranges, source escaping and copy preconditions.
func TestMultipartCopyPinsVersion(t *testing.T) {
	var partCount atomic.Int32
	s := wireStore(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodHead:
			w.Header().Set("Content-Length", "5368709121")
			w.Header().Set("ETag", `"original"`)
			w.Header().Set("X-Amz-Version-Id", "v+1")
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("X-Amz-Meta-Owner", "alice")
		case r.Method == http.MethodPost && q.Has("uploads"):
			if r.Header.Get("Content-Type") != "text/plain" || r.Header.Get("X-Amz-Meta-Owner") != "alice" {
				t.Errorf("lost copy attributes %v", r.Header)
			}
			_, _ = io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>copy-id</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodPut && q.Get("uploadId") == "copy-id":
			i := partCount.Add(1)
			rg := map[int32]string{1: "bytes=0-5368709119", 2: "bytes=5368709120-5368709120"}[i]
			if r.Header.Get("X-Amz-Copy-Source-Range") != rg || r.Header.Get("X-Amz-Copy-Source-If-Match") != `"original"` || r.Header.Get("X-Amz-Copy-Source") != "bucket/dir/a%20%2Bb?versionId=v%2B1" {
				t.Errorf("bad ranged copy %v", r.Header)
			}
			_, _ = fmt.Fprintf(w, "<CopyPartResult><ETag>&quot;part%d&quot;</ETag></CopyPartResult>", i)
		case r.Method == http.MethodPost && q.Get("uploadId") == "copy-id":
			_, _ = io.WriteString(w, "<CompleteMultipartUploadResult><ETag>&quot;result&quot;</ETag></CompleteMultipartUploadResult>")
		default:
			http.NotFound(w, r)
		}
	}, storage.MaxPartSize)
	_, err := s.Copy(t.Context(), "dir/a +b", "dest")
	if err != nil || partCount.Load() != 2 {
		t.Fatalf("parts=%d err=%v", partCount.Load(), err)
	}
}

// TestCompletionRejectsInexactParts protects against providers that accept unquoted ETags.
func TestCompletionRejectsInexactParts(t *testing.T) {
	s := wireStore(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Query().Get("uploadId") != "id" {
			t.Errorf("unexpected operation %s", r.Method)
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, "<ListPartsResult><Part><PartNumber>1</PartNumber><ETag>&quot;x&quot;</ETag><Size>1</Size></Part><Part><PartNumber>2</PartNumber><ETag>&quot;y&quot;</ETag><Size>1</Size></Part></ListPartsResult>")
	}, 0)
	for _, parts := range [][]storage.CompletedPart{{{Number: 1, ETag: "x"}}, {{Number: 1, ETag: `"x"`}, {Number: 2, ETag: `"y"`}}} {
		_, err := s.CompleteMultipart(t.Context(), storage.Upload{Key: "key", ID: "id"}, parts)
		if !errors.Is(err, storage.ErrInvalidPart) {
			t.Fatalf("parts=%v err=%v", parts, err)
		}
	}
}

// TestPartCursorsStayScoped rejects replay on a different key, upload or store.
func TestPartCursorsStayScoped(t *testing.T) {
	handler := func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("max-parts") != "1" {
			t.Errorf("unbounded page: %v", r.URL.Query())
		}
		_, _ = io.WriteString(w, "<ListPartsResult><IsTruncated>true</IsTruncated><NextPartNumberMarker>1</NextPartNumberMarker><Part><PartNumber>1</PartNumber><ETag>&quot;x&quot;</ETag><Size>1</Size></Part></ListPartsResult>")
	}
	s := wireStore(t, handler, 0)
	other := wireStore(t, handler, 0)
	u := storage.Upload{Key: "key", ID: "id"}
	page, err := s.ListParts(t.Context(), u, storage.PartListOptions{Limit: 1})
	if err != nil || page.NextToken == "" {
		t.Fatal(page, err)
	}
	for _, u2 := range []storage.Upload{{Key: "other", ID: "id"}, {Key: "key", ID: "other"}} {
		_, err = s.ListParts(t.Context(), u2, storage.PartListOptions{Token: page.NextToken})
		if !errors.Is(err, storage.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	_, err = other.ListParts(t.Context(), u, storage.PartListOptions{Token: page.NextToken})
	if !errors.Is(err, storage.ErrInvalidOptions) {
		t.Fatal(err)
	}
}

// TestCopyFailureAbortsDestination preserves the cause when a pinned source changes.
func TestCopyFailureAbortsDestination(t *testing.T) {
	var aborted atomic.Bool
	s := wireStore(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodHead:
			w.Header().Set("Content-Length", "5368709121")
			w.Header().Set("ETag", `"initial"`)
			w.Header().Set("Content-Type", "text/plain")
		case r.Method == http.MethodPost && q.Has("uploads"):
			_, _ = io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>uncommitted</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source-If-Match") == `"initial"`:
			http.Error(w, "<Error><Code>PreconditionFailed</Code></Error>", http.StatusPreconditionFailed)
		case r.Method == http.MethodDelete && q.Get("uploadId") == "uncommitted":
			aborted.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected copy request %s", r.Method)
			http.NotFound(w, r)
		}
	}, storage.MaxPartSize)
	_, err := s.Copy(t.Context(), "src", "dst")
	var provider smithy.APIError
	if !aborted.Load() || !errors.As(err, &provider) || provider.ErrorCode() != "PreconditionFailed" || !strings.Contains(err.Error(), "uncommitted") {
		t.Fatalf("aborted=%v error=%v", aborted.Load(), err)
	}
}
