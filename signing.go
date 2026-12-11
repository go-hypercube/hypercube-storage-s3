package s3storage

import (
	"context"
	"fmt"
	"net/url"
	"time"

	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/middleware"
	"github.com/go-hypercube/go-hypercube/storage"
)

// validateGrant validates the key, context and requested SigV4 lifetime.
func (s *Store) validateGrant(ctx context.Context, key string, expiry time.Duration) error {
	if err := checkKey(ctx, key); err != nil {
		return err
	}
	if err := storage.ValidateExpiry(expiry); err != nil {
		return err
	}
	if s.client.Options().Credentials == nil {
		return storage.ErrSigningUnavailable
	}
	return nil
}

// lifetime provides the per-operation native presigning lifetime.
func lifetime(expiry time.Duration) func(*s3.PresignOptions) {
	return func(o *s3.PresignOptions) { o.Expires = expiry }
}

// grant extracts the precise timestamp actually used to sign a request.
func grant(request *v4.PresignedHTTPRequest, err error, expiry time.Duration) (storage.SignedRequest, error) {
	if err != nil {
		return storage.SignedRequest{}, fmt.Errorf("s3 presign: %w", err)
	}
	u, err := url.Parse(request.URL)
	if err != nil {
		return storage.SignedRequest{}, fmt.Errorf("s3 presigned URL: %w", err)
	}
	start, err := time.Parse("20060102T150405Z", u.Query().Get("X-Amz-Date"))
	if err != nil {
		return storage.SignedRequest{}, fmt.Errorf("s3 presigned date: %w", err)
	}
	headers := request.SignedHeader.Clone()
	headers.Del("Host")
	return storage.SignedRequest{URL: request.URL, Method: request.Method, Headers: headers, ExpiresAt: start.Add(expiry)}, nil
}

// SignGet grants a native download including support for Range.
func (s *Store) SignGet(ctx context.Context, key string, options storage.GetSignOptions) (storage.SignedRequest, error) {
	if err := s.validateGrant(ctx, key, options.Expiry); err != nil {
		return storage.SignedRequest{}, err
	}
	r, err := s.signer.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key}, lifetime(options.Expiry))
	return grant(r, err, options.Expiry)
}

// preserveContentType disables the SDK's zero-length PUT header removal during presigning.
func preserveContentType(o *s3.PresignOptions) {
	o.ClientOptions = append(o.ClientOptions, func(c *s3.Options) {
		c.APIOptions = append(c.APIOptions, func(stack *middleware.Stack) error {
			_, err := stack.Build.Remove("RemoveContentTypeHeader")
			return err
		})
	})
}

// SignPut binds normalized content type and metadata to a reusable signed PUT.
func (s *Store) SignPut(ctx context.Context, key string, options storage.PutSignOptions) (storage.SignedRequest, error) {
	if err := s.validateGrant(ctx, key, options.Expiry); err != nil {
		return storage.SignedRequest{}, err
	}
	attrs, err := options.Normalize()
	if err != nil {
		return storage.SignedRequest{}, err
	}
	r, err := s.signer.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket:      &s.bucket,
		Key:         &key,
		ContentType: &attrs.ContentType,
		Metadata:    attrs.Metadata,
	}, lifetime(options.Expiry), preserveContentType)
	return grant(r, err, options.Expiry)
}
