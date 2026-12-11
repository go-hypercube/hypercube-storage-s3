package s3storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-hypercube/go-hypercube/storage"
	"github.com/go-hypercube/go-hypercube/storage/storagetest"
)

// testClient configures a path-style API client with finite network retries.
func testClient(endpoint, access, secret, region, sessionToken string) *s3.Client {
	return s3.New(s3.Options{
		Region:                     region,
		BaseEndpoint:               aws.String(endpoint),
		UsePathStyle:               true,
		RetryMaxAttempts:           1,
		Credentials:                credentials.NewStaticCredentialsProvider(access, secret, sessionToken),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
}

// TestLive exercises the public contract against a configured real S3 endpoint.
func TestLive(t *testing.T) {
	endpoint := os.Getenv("S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("set S3_TEST_ENDPOINT to run real S3 transfers")
	}
	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = "us-east-1"
	}
	client := testClient(endpoint, os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), region, os.Getenv("AWS_SESSION_TOKEN"))
	bucket := os.Getenv("S3_TEST_BUCKET")
	if bucket == "" {
		bucket = "hypercube-storage-" + strings.ToLower(rand.Text())
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		input := &s3.CreateBucketInput{Bucket: &bucket}
		if region != "us-east-1" {
			input.CreateBucketConfiguration = &types.CreateBucketConfiguration{LocationConstraint: types.BucketLocationConstraint(region)}
		}
		if _, err := client.CreateBucket(ctx, input); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 20*time.Second)
			defer done()
			if _, err := client.DeleteBucket(cleanup, &s3.DeleteBucketInput{Bucket: &bucket}); err != nil {
				t.Errorf("remove test bucket: %v", err)
			}
		})
	} else {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		if err := requireUnversioned(ctx, client, bucket); err != nil {
			t.Fatal(err)
		}
	}
	factory := func(t *testing.T) storage.Store {
		t.Helper()
		s, err := New(Options{Client: client, Bucket: bucket})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	storagetest.Run(t, factory)
	t.Run("automatic multipart", func(t *testing.T) { liveStream(t, factory(t)) })
	t.Run("canonical signed headers", func(t *testing.T) { liveCanonicalHeaders(t, factory(t)) })
}

// requireUnversioned rejects supplied buckets whose ordinary deletes retain versions.
func requireUnversioned(ctx context.Context, client *s3.Client, bucket string) error {
	state, err := client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: &bucket})
	if err != nil {
		return fmt.Errorf("check supplied bucket versioning: %w", err)
	}
	if state.Status != "" {
		return fmt.Errorf("S3_TEST_BUCKET must never have had versioning enabled; omit it for an owned disposable bucket")
	}
	return nil
}

// liveCanonicalHeaders checks canonical-equivalent native grants and rejects a different attribute value.
func liveCanonicalHeaders(t *testing.T, store storage.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	key := "canonical/" + rand.Text()
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		if err := store.Delete(cleanup, key); err != nil {
			t.Error(err)
		}
	})
	contentType := `text/plain; note="one  two"`
	grant, err := store.SignPut(ctx, key, storage.PutSignOptions{Expiry: time.Minute, PutOptions: storage.PutOptions{ContentType: contentType, Metadata: map[string]string{"label": "one  two"}}})
	if err != nil {
		t.Fatal(err)
	}
	request := func(contentType, label string) int {
		r, err := http.NewRequestWithContext(ctx, grant.Method, grant.URL, strings.NewReader("x"))
		if err != nil {
			t.Fatal(err)
		}
		r.Header = grant.Headers.Clone()
		r.Header.Set("Content-Type", contentType)
		r.Header.Set("X-Amz-Meta-Label", label)
		response, err := (&http.Client{Timeout: 10 * time.Second}).Do(r)
		if err != nil {
			t.Fatal("signed transfer transport failure")
		}
		_, readErr := io.Copy(io.Discard, response.Body)
		closeErr := response.Body.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("read %v, close %v", readErr, closeErr)
		}
		return response.StatusCode
	}
	if status := request(contentType, "one  two"); status < 200 || status >= 300 {
		t.Fatalf("issued grant status %d", status)
	}
	if status := request(contentType, "a different value"); status != http.StatusForbidden && status != http.StatusUnauthorized {
		t.Fatalf("changed metadata status %d", status)
	}
	canonicalType := `text/plain; note="one two"`
	status := request(canonicalType, "one two")
	if status == http.StatusForbidden || status == http.StatusUnauthorized {
		t.Log("provider enforces stricter header equality than native canonical signing")
		return
	}
	if status < 200 || status >= 300 {
		t.Fatalf("canonical-equivalent status %d", status)
	}
	info, err := store.Stat(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(strings.Fields(info.ContentType), " ") != canonicalType || strings.Join(strings.Fields(info.Metadata["label"]), " ") != "one two" {
		t.Fatalf("canonical attributes %+v", info)
	}
	t.Log("provider accepts canonical-equivalent headers under the same grant")
}

// liveStream verifies an unknown-length body crosses the default multipart threshold intact.
func liveStream(t *testing.T, s storage.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	prefix := "sdk-stream/" + rand.Text() + "/"
	key := prefix + "space +literal%20-λ"
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		if err := s.Delete(cleanup, key); err != nil {
			t.Error(err)
		}
	})
	content := strings.Repeat("x", 8<<20) + "tail"
	info, err := s.Put(ctx, key, io.LimitReader(strings.NewReader(content), int64(len(content))), storage.PutOptions{ContentType: "text/plain"})
	if err != nil || info.Size != int64(len(content)) {
		t.Fatalf("upload %+v, %v", info, err)
	}
	page, err := s.List(ctx, storage.ListOptions{Prefix: prefix})
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Key != key {
		t.Fatalf("listing %+v, %v", page, err)
	}
	reader, err := s.Open(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	_, err = io.Copy(hash, reader)
	closeErr := reader.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("read %v, close %v", err, closeErr)
	}
	want := sha256.Sum256([]byte(content))
	if string(hash.Sum(nil)) != string(want[:]) {
		t.Fatal("streaming multipart contents differ")
	}
}
