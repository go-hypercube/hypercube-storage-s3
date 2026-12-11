// Package s3storage implements Hypercube object storage using an injected S3 client.
package s3storage

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/go-hypercube/go-hypercube/storage"
)

// Options configures one store. The host owns the SDK client and its transport.
type Options struct {
	// Client supplies credentials, region, endpoint, addressing and checksum policy.
	Client *s3.Client
	// Bucket selects an existing general-purpose bucket.
	Bucket string
	// PartSize is the streaming buffer size per part, defaulting to 8 MiB.
	PartSize int64
	// Concurrency sets the number of concurrent part uploads per Put, defaulting to two.
	Concurrency int
	// CleanupTimeout bounds an automatic abort independently of caller cancellation; default ten seconds.
	CleanupTimeout time.Duration
}

// Store provides concurrent object operations within one bucket.
type Store struct {
	// client is shared with its owner.
	client *s3.Client
	// bucket is the destination of every operation.
	bucket string
	// transfers handles bounded streaming multipart uploads.
	transfers *transfermanager.Client
	// signer produces native SigV4 bearer grants.
	signer *s3.PresignClient
	// partSize is the preferred range size for server-side multipart copies.
	partSize int64
	// cleanupTimeout bounds aborts after failed copies.
	cleanupTimeout time.Duration
	// tokenKey binds pagination cursors to this store instance.
	tokenKey [32]byte
}

// New validates immutable configuration without contacting the service.
func New(o Options) (*Store, error) {
	if o.PartSize == 0 {
		o.PartSize = 8 << 20
	}
	if o.Concurrency == 0 {
		o.Concurrency = 2
	}
	if o.CleanupTimeout == 0 {
		o.CleanupTimeout = 10 * time.Second
	}
	if o.Client == nil || o.Bucket == "" || strings.TrimSpace(o.Bucket) != o.Bucket ||
		o.PartSize < storage.MinPartSize || o.PartSize > storage.MaxPartSize ||
		o.Concurrency < 1 || o.Concurrency > storage.MaxParts || o.CleanupTimeout < 0 {
		return nil, fmt.Errorf("s3 storage configuration: %w", storage.ErrInvalidOptions)
	}
	s := &Store{client: o.Client, bucket: o.Bucket, signer: s3.NewPresignClient(o.Client), partSize: o.PartSize, cleanupTimeout: o.CleanupTimeout}
	rand.Read(s.tokenKey[:])
	s.transfers = transfermanager.New(o.Client, func(v *transfermanager.Options) {
		v.PartSizeBytes = o.PartSize
		v.MultipartUploadThreshold = o.PartSize
		v.Concurrency = o.Concurrency
		v.FailTimeout = o.CleanupTimeout
		v.RequestChecksumCalculation = o.Client.Options().RequestChecksumCalculation
	})
	return s, nil
}

// providerError retains the SDK cause while adding portable object/upload semantics.
func providerError(op string, err error, missing error) error {
	var api smithy.APIError
	if errors.As(err, &api) {
		var portable error
		switch api.ErrorCode() {
		case "NoSuchUpload":
			portable = storage.ErrUploadNotFound
		case "NoSuchKey", "NoSuchVersion":
			portable = storage.ErrNotFound
		case "NotFound", "404":
			portable = missing
		case "InvalidPart", "InvalidPartOrder", "EntityTooSmall", "EntityTooLarge":
			portable = storage.ErrInvalidPart
		}
		if portable != nil {
			err = fmt.Errorf("%w: %w", portable, err)
		}
	}
	return fmt.Errorf("s3 %s: %w", op, err)
}

// checkKey rejects unsafe keys and honors pre-cancellation before reading input.
func checkKey(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return storage.ValidateKey(key)
}

// contextReader checks cancellation between reads from a caller-owned stream.
type contextReader struct {
	// ctx is the Put operation's context.
	ctx context.Context
	// body remains owned by the caller.
	body io.Reader
}

// Read checks the context before asking the caller for more bytes.
func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.body.Read(p)
}

// Put streams an unknown-length reader with bounded buffering and automatic abort.
func (s *Store) Put(ctx context.Context, key string, body io.Reader, options storage.PutOptions) (storage.ObjectInfo, error) {
	if err := checkKey(ctx, key); err != nil {
		return storage.ObjectInfo{}, err
	}
	if body == nil {
		return storage.ObjectInfo{}, storage.ErrInvalidOptions
	}
	options, err := options.Normalize()
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	out, err := s.transfers.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket:      &s.bucket,
		Key:         &key,
		Body:        contextReader{ctx, body},
		ContentType: &options.ContentType,
		Metadata:    options.Metadata,
	})
	if err != nil {
		return storage.ObjectInfo{}, providerError("upload", err, storage.ErrNotFound)
	}
	return s.published(ctx, key, out.VersionID, out.ETag, &options)
}

// published obtains a post-write snapshot. Immutable non-null version IDs pin the
// publication; ETags only validate content, so known attributes are also compared.
func (s *Store) published(ctx context.Context, key string, version, etag *string, expected *storage.PutOptions) (storage.ObjectInfo, error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key, VersionId: version, IfMatch: etag})
	if err != nil {
		return storage.ObjectInfo{}, providerError("head", err, storage.ErrNotFound)
	}
	info := headInfo(key, out)
	if expected != nil && (info.ContentType != expected.ContentType || !maps.Equal(info.Metadata, expected.Metadata)) {
		return storage.ObjectInfo{}, fmt.Errorf("s3 confirm write: %w", storage.ErrObjectChanged)
	}
	return info, nil
}

// headInfo maps provider response attributes to the portable representation.
func headInfo(key string, out *s3.HeadObjectOutput) storage.ObjectInfo {
	return storage.ObjectInfo{
		Key:          key,
		Size:         aws.ToInt64(out.ContentLength),
		ETag:         aws.ToString(out.ETag),
		LastModified: aws.ToTime(out.LastModified),
		ContentType:  aws.ToString(out.ContentType),
		Metadata:     out.Metadata,
	}
}

// Stat returns a detached snapshot of the current object's attributes.
func (s *Store) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	if err := checkKey(ctx, key); err != nil {
		return storage.ObjectInfo{}, err
	}
	return s.published(ctx, key, nil, nil, nil)
}

// reader exposes a single GetObject response body with immutable version attributes.
type reader struct {
	// ReadCloser streams the native response and releases its transport on Close.
	io.ReadCloser
	// info belongs to this response generation.
	info storage.ObjectInfo
}

// Info returns detached attributes from the same response as the data stream.
func (r *reader) Info() storage.ObjectInfo { return r.info.Clone() }

// Open passes the native response body directly to the caller.
func (s *Store) Open(ctx context.Context, key string) (storage.Reader, error) {
	if err := checkKey(ctx, key); err != nil {
		return nil, err
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return nil, providerError("get", err, storage.ErrNotFound)
	}
	return &reader{out.Body, storage.ObjectInfo{
		Key:          key,
		Size:         aws.ToInt64(out.ContentLength),
		ContentType:  aws.ToString(out.ContentType),
		Metadata:     out.Metadata,
		ETag:         aws.ToString(out.ETag),
		LastModified: aws.ToTime(out.LastModified),
	}}, nil
}

// Delete removes a key. A missing object is already deleted.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := checkKey(ctx, key); err != nil {
		return err
	}
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		err = providerError("delete", err, storage.ErrNotFound)
		if errors.Is(err, storage.ErrNotFound) {
			return nil
		}
	}
	return err
}
