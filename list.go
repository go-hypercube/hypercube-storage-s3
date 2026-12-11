package s3storage

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-hypercube/go-hypercube/storage"
)

// cursor signs the provider's marker within one domain and listing scope.
func (s *Store) cursor(scope, marker string) string {
	mac := hmac.New(sha256.New, s.tokenKey[:])
	mac.Write([]byte(scope))
	mac.Write([]byte{0})
	mac.Write([]byte(marker))
	return base64.RawURLEncoding.EncodeToString(append(mac.Sum(nil), marker...))
}

// marker verifies that a cursor belongs to this store and listing scope.
func (s *Store) marker(scope, token string) (*string, error) {
	if token == "" {
		return nil, nil
	}
	data, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(data) <= sha256.Size {
		return nil, storage.ErrInvalidOptions
	}
	value := string(data[sha256.Size:])
	if !hmac.Equal([]byte(token), []byte(s.cursor(scope, value))) {
		return nil, storage.ErrInvalidOptions
	}
	return &value, nil
}

// List returns one sorted, flat, bounded native ListObjectsV2 page.
func (s *Store) List(ctx context.Context, options storage.ListOptions) (storage.ObjectPage, error) {
	options, err := options.Normalize()
	if err != nil {
		return storage.ObjectPage{}, err
	}
	scope := "objects\x00" + options.Prefix
	marker, err := s.marker(scope, options.Token)
	if err != nil {
		return storage.ObjectPage{}, err
	}
	out, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:            &s.bucket,
		Prefix:            &options.Prefix,
		MaxKeys:           aws.Int32(int32(options.Limit)),
		EncodingType:      types.EncodingTypeUrl,
		ContinuationToken: marker,
	})
	if err != nil {
		return storage.ObjectPage{}, providerError("list objects", err, storage.ErrNotFound)
	}
	var page storage.ObjectPage
	for _, o := range out.Contents {
		key := aws.ToString(o.Key)
		if out.EncodingType == types.EncodingTypeUrl {
			key, err = url.PathUnescape(key)
			if err != nil {
				return storage.ObjectPage{}, fmt.Errorf("s3 listed invalid encoded key: %w", err)
			}
		}
		page.Objects = append(page.Objects, storage.ObjectSummary{
			Key:          key,
			Size:         aws.ToInt64(o.Size),
			LastModified: aws.ToTime(o.LastModified),
			ETag:         aws.ToString(o.ETag),
		})
	}
	if aws.ToBool(out.IsTruncated) {
		page.NextToken, err = s.nextCursor(scope, marker, out.NextContinuationToken)
	}
	return page, err
}

// nextCursor rejects a truncated page that cannot advance.
func (s *Store) nextCursor(scope string, previous, next *string) (string, error) {
	if aws.ToString(next) == "" || aws.ToString(next) == aws.ToString(previous) {
		return "", fmt.Errorf("s3 truncated %s page without a new marker", strings.SplitN(scope, "\x00", 2)[0])
	}
	return s.cursor(scope, *next), nil
}
