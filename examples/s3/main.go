// Command s3 demonstrates typed storage registration and a signed object download.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-hypercube/go-hypercube/storage"
	s3storage "github.com/go-hypercube/hypercube-storage-s3"
)

// uploads identifies the application's upload destination.
var uploads = storage.NewDiskKey("uploads")

// main runs one bounded demonstration and reports any setup or transfer failure.
func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	err := run(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run uploads a unique object, downloads its signed URL and reclaims owned resources.
func run(ctx context.Context) (err error) {
	const local = "http://127.0.0.1:19000"
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		endpoint = local
	}
	opts := []func(*config.LoadOptions) error{config.WithDefaultRegion("us-east-1")}
	if endpoint == local && os.Getenv("AWS_ACCESS_KEY_ID") == "" {
		opts = append(opts, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("HYPERCUBE", "localtest-secret", "")))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return fmt.Errorf("load AWS configuration: %w", err)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = &endpoint
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	bucket := os.Getenv("S3_BUCKET")
	if bucket == "" {
		bucket = "hypercube-example-" + strings.ToLower(rand.Text())
		input := &s3.CreateBucketInput{Bucket: &bucket}
		if cfg.Region != "us-east-1" {
			input.CreateBucketConfiguration = &types.CreateBucketConfiguration{LocationConstraint: types.BucketLocationConstraint(cfg.Region)}
		}
		if _, err = client.CreateBucket(ctx, input); err != nil {
			return fmt.Errorf("create example bucket: %w", err)
		}
		defer func() {
			cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer done()
			_, removeErr := client.DeleteBucket(cleanup, &s3.DeleteBucketInput{Bucket: &bucket})
			err = errors.Join(err, removeErr)
		}()
	} else {
		state, checkErr := client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: &bucket})
		if checkErr != nil {
			return fmt.Errorf("check example bucket versioning: %w", checkErr)
		}
		if state.Status != "" {
			return errors.New("S3_BUCKET must never have had versioning enabled; omit it for an owned disposable bucket")
		}
	}
	store, err := s3storage.New(s3storage.Options{Client: client, Bucket: bucket})
	if err != nil {
		return err
	}
	manager, err := storage.NewManager(map[storage.DiskKey]storage.Store{uploads: store})
	if err != nil {
		return err
	}
	disk, err := manager.Disk(uploads)
	if err != nil {
		return err
	}
	key := "examples/" + rand.Text() + "/hello.txt"
	defer func() {
		cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer done()
		err = errors.Join(err, disk.Delete(cleanup, key))
	}()
	info, err := disk.Put(ctx, key, strings.NewReader("hello from S3\n"), storage.PutOptions{ContentType: "text/plain", Metadata: map[string]string{"owner": "example"}})
	if err != nil {
		return err
	}
	grant, err := disk.SignGet(ctx, key, storage.GetSignOptions{Expiry: time.Minute})
	if err != nil {
		return err
	}
	fmt.Printf("%s (%d bytes, %s)\n", info.Key, info.Size, info.ContentType)
	return download(ctx, grant, os.Stdout)
}

// download streams a signed response without exposing its URL through transport errors.
func download(ctx context.Context, grant storage.SignedRequest, destination io.Writer) (err error) {
	req, err := http.NewRequestWithContext(ctx, grant.Method, grant.URL, nil)
	if err != nil {
		return errors.New("construct signed download request")
	}
	req.Header = grant.Headers.Clone()
	res, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		return errors.New("signed download transport failure")
	}
	defer func() { err = errors.Join(err, res.Body.Close()) }()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("signed download returned %s", res.Status)
	}
	_, err = io.Copy(destination, res.Body)
	return err
}
