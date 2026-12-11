package s3storage

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-hypercube/go-hypercube/storage"
)

// TestAnonymousSigningUnavailable distinguishes missing configuration from service failures.
func TestAnonymousSigningUnavailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(http.NotFound))
	t.Cleanup(server.Close)
	for _, provider := range []aws.CredentialsProvider{nil, aws.AnonymousCredentials{}} {
		client := s3.New(s3.Options{Region: "us-east-1", Credentials: provider, BaseEndpoint: &server.URL, UsePathStyle: true, RetryMaxAttempts: 1})
		store, err := New(Options{Client: client, Bucket: "bucket"})
		if err != nil {
			t.Fatal(err)
		}
		_, getErr := store.SignGet(t.Context(), "key", storage.GetSignOptions{Expiry: time.Minute})
		_, putErr := store.SignPut(t.Context(), "key", storage.PutSignOptions{Expiry: time.Minute})
		_, partErr := store.SignPart(t.Context(), storage.Upload{Key: "key", ID: "id"}, 1, storage.PartSignOptions{Expiry: time.Minute})
		for operation, err := range map[string]error{"get": getErr, "put": putErr, "part": partErr} {
			if !errors.Is(err, storage.ErrSigningUnavailable) {
				t.Errorf("anonymous %s: %v", operation, err)
			}
		}
	}
}

// TestWriteWitnessRejectsChangedMetadata prevents another same-content writer's attributes from being reported as our own.
func TestWriteWitnessRejectsChangedMetadata(t *testing.T) {
	store := wireStore(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"same-content"`)
		case http.MethodHead:
			w.Header().Set("ETag", `"same-content"`)
			w.Header().Set("Content-Length", "4")
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("X-Amz-Meta-Owner", "later-writer")
		default:
			http.NotFound(w, r)
		}
	}, 0)
	_, err := store.Put(t.Context(), "key", strings.NewReader("same"), storage.PutOptions{ContentType: "text/plain", Metadata: map[string]string{"owner": "original-writer"}})
	if !errors.Is(err, storage.ErrObjectChanged) {
		t.Fatalf("conflicting post-write witness: %v", err)
	}
}

// TestCompletionSnapshotPinsAvailableVersions distinguishes a version-bound result from an unversioned observation.
func TestCompletionSnapshotPinsAvailableVersions(t *testing.T) {
	for _, version := range []string{"", "null", "publication"} {
		t.Run("version="+version, func(t *testing.T) {
			store := wireStore(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodGet:
					_, _ = io.WriteString(w, `<ListPartsResult><Part><PartNumber>1</PartNumber><ETag>"part"</ETag><Size>4</Size></Part></ListPartsResult>`)
				case http.MethodPost:
					if version != "" {
						w.Header().Set("X-Amz-Version-Id", version)
					}
					_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"same-content"</ETag></CompleteMultipartUploadResult>`)
				case http.MethodHead:
					w.Header().Set("ETag", `"same-content"`)
					w.Header().Set("Content-Length", "4")
					w.Header().Set("Content-Type", "text/plain")
					owner := "later-writer"
					if r.URL.Query().Get("versionId") == "publication" {
						owner = "original-writer"
					}
					w.Header().Set("X-Amz-Meta-Owner", owner)
				default:
					http.NotFound(w, r)
				}
			}, 0)
			info, err := store.CompleteMultipart(t.Context(), storage.Upload{Key: "key", ID: "id"}, []storage.CompletedPart{{Number: 1, ETag: `"part"`}})
			if err != nil {
				t.Fatal(err)
			}
			want := "later-writer"
			if version == "publication" {
				want = "original-writer"
			}
			if info.Metadata["owner"] != want {
				t.Fatalf("snapshot %+v, want owner %s", info, want)
			}
		})
	}
}
