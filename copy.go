package s3storage

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-hypercube/go-hypercube/storage"
)

// copySource encodes literal key bytes and includes the HEAD version when available.
func (s *Store) copySource(key string, version *string) string {
	path := strings.ReplaceAll(url.QueryEscape(s.bucket+"/"+key), "+", "%20")
	path = strings.ReplaceAll(path, "%2F", "/")
	if aws.ToString(version) != "" {
		path += "?versionId=" + url.QueryEscape(*version)
	}
	return path
}

// Copy uses native CopyObject or multipart UploadPartCopy for large objects.
func (s *Store) Copy(ctx context.Context, source, destination string) (storage.ObjectInfo, error) {
	if err := checkKey(ctx, source); err != nil {
		return storage.ObjectInfo{}, err
	}
	if err := storage.ValidateKey(destination); err != nil {
		return storage.ObjectInfo{}, err
	}
	if source == destination {
		return s.Stat(ctx, source)
	}
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &source})
	if err != nil {
		return storage.ObjectInfo{}, providerError("head copy source", err, storage.ErrNotFound)
	}
	if head.ContentLength == nil || aws.ToString(head.ETag) == "" {
		return storage.ObjectInfo{}, fmt.Errorf("s3 copy source lacks size or ETag")
	}
	path := s.copySource(source, head.VersionId)
	if *head.ContentLength > storage.MaxPartSize {
		return s.multipartCopy(ctx, destination, path, head)
	}
	out, err := s.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:            &s.bucket,
		Key:               &destination,
		CopySource:        &path,
		CopySourceIfMatch: head.ETag,
		MetadataDirective: types.MetadataDirectiveCopy,
	})
	if err != nil {
		return storage.ObjectInfo{}, providerError("copy object", err, storage.ErrNotFound)
	}
	if out.CopyObjectResult == nil {
		return storage.ObjectInfo{}, fmt.Errorf("s3 copy returned no object result")
	}
	attrs := storage.PutOptions{ContentType: aws.ToString(head.ContentType), Metadata: head.Metadata}
	return s.published(ctx, destination, out.VersionId, out.CopyObjectResult.ETag, &attrs)
}

// multipartCopy transfers immutable source ranges without moving bytes through the application.
func (s *Store) multipartCopy(ctx context.Context, destination, path string, head *s3.HeadObjectOutput) (storage.ObjectInfo, error) {
	size := *head.ContentLength
	// Raise the range size just enough to fit all bytes within S3's part count.
	width := max(s.partSize, 1+(size-1)/storage.MaxParts)
	if width > storage.MaxPartSize {
		return storage.ObjectInfo{}, fmt.Errorf("s3 copy exceeds multipart capacity: %w", storage.ErrInvalidOptions)
	}
	u, err := s.BeginMultipart(ctx, destination, storage.PutOptions{ContentType: aws.ToString(head.ContentType), Metadata: head.Metadata})
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	parts := make([]types.CompletedPart, 0, 1+(size-1)/width)
	for start := int64(0); start < size; start += width {
		number := int32(len(parts) + 1)
		byteRange := fmt.Sprintf("bytes=%d-%d", start, min(size-1, start+width-1))
		out, err := s.client.UploadPartCopy(ctx, &s3.UploadPartCopyInput{
			Bucket:            &s.bucket,
			Key:               &u.Key,
			UploadId:          &u.ID,
			PartNumber:        &number,
			CopySource:        &path,
			CopySourceRange:   &byteRange,
			CopySourceIfMatch: head.ETag,
		})
		if err != nil {
			return storage.ObjectInfo{}, s.copyFailure(ctx, u, providerError("copy part", err, storage.ErrNotFound))
		}
		p := out.CopyPartResult
		if p == nil || aws.ToString(p.ETag) == "" {
			return storage.ObjectInfo{}, s.copyFailure(ctx, u, fmt.Errorf("s3 copy part %d returned no ETag", number))
		}
		parts = append(parts, types.CompletedPart{
			PartNumber:        &number,
			ETag:              p.ETag,
			ChecksumCRC32:     p.ChecksumCRC32,
			ChecksumCRC32C:    p.ChecksumCRC32C,
			ChecksumCRC64NVME: p.ChecksumCRC64NVME,
			ChecksumSHA1:      p.ChecksumSHA1,
			ChecksumSHA256:    p.ChecksumSHA256,
			ChecksumSHA512:    p.ChecksumSHA512,
			ChecksumMD5:       p.ChecksumMD5,
			ChecksumXXHASH128: p.ChecksumXXHASH128,
			ChecksumXXHASH64:  p.ChecksumXXHASH64,
			ChecksumXXHASH3:   p.ChecksumXXHASH3,
		})
	}
	out, err := s.complete(ctx, u, parts)
	if err != nil {
		return storage.ObjectInfo{}, s.copyFailure(ctx, u, err)
	}
	attrs := storage.PutOptions{ContentType: aws.ToString(head.ContentType), Metadata: head.Metadata}
	return s.published(ctx, u.Key, out.VersionId, out.ETag, &attrs)
}

// copyFailure attempts one bounded cleanup and retains its error with the original cause.
func (s *Store) copyFailure(ctx context.Context, u storage.Upload, cause error) error {
	cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), s.cleanupTimeout)
	defer done()
	return fmt.Errorf("s3 multipart copy %q (upload %q): %w", u.Key, u.ID, errors.Join(cause, s.AbortMultipart(cleanup, u)))
}
