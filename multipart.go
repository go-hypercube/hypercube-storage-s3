package s3storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-hypercube/go-hypercube/storage"
)

// BeginMultipart fixes the destination attributes when S3 creates a persistent upload.
func (s *Store) BeginMultipart(ctx context.Context, key string, options storage.PutOptions) (storage.Upload, error) {
	if err := checkKey(ctx, key); err != nil {
		return storage.Upload{}, err
	}
	attrs, err := options.Normalize()
	if err != nil {
		return storage.Upload{}, err
	}
	out, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:      &s.bucket,
		Key:         &key,
		Metadata:    attrs.Metadata,
		ContentType: &attrs.ContentType,
	})
	if err != nil {
		return storage.Upload{}, providerError("begin multipart", err, storage.ErrNotFound)
	}
	if aws.ToString(out.UploadId) == "" {
		return storage.Upload{}, fmt.Errorf("s3 created multipart upload without returning its ID")
	}
	return storage.Upload{Key: key, ID: *out.UploadId}, nil
}

// SignPart grants upload or replacement of a single numbered part in an active upload.
func (s *Store) SignPart(ctx context.Context, u storage.Upload, number int, o storage.PartSignOptions) (storage.SignedRequest, error) {
	if err := storage.ValidateUpload(u); err != nil {
		return storage.SignedRequest{}, err
	}
	if err := storage.ValidatePartNumber(number); err != nil {
		return storage.SignedRequest{}, err
	}
	if err := s.validateGrant(ctx, u.Key, o.Expiry); err != nil {
		return storage.SignedRequest{}, err
	}
	if _, err := s.partPage(ctx, u, nil, 1); err != nil {
		return storage.SignedRequest{}, err
	}
	r, err := s.signer.PresignUploadPart(ctx, &s3.UploadPartInput{
		Bucket:     &s.bucket,
		Key:        &u.Key,
		UploadId:   &u.ID,
		PartNumber: aws.Int32(int32(number)),
	}, lifetime(o.Expiry))
	return grant(r, err, o.Expiry)
}

// partPage fetches one bounded native page, retaining checksums used by completion.
func (s *Store) partPage(ctx context.Context, u storage.Upload, marker *string, limit int) (*s3.ListPartsOutput, error) {
	out, err := s.client.ListParts(ctx, &s3.ListPartsInput{
		Bucket:           &s.bucket,
		Key:              &u.Key,
		UploadId:         &u.ID,
		PartNumberMarker: marker,
		MaxParts:         aws.Int32(int32(limit)),
	})
	if err != nil {
		return nil, providerError("list parts", err, storage.ErrUploadNotFound)
	}
	return out, nil
}

// ListParts returns a page of accepted parts bound to this exact upload and key.
func (s *Store) ListParts(ctx context.Context, u storage.Upload, options storage.PartListOptions) (storage.PartPage, error) {
	if err := storage.ValidateUpload(u); err != nil {
		return storage.PartPage{}, err
	}
	o, err := options.Normalize()
	if err != nil {
		return storage.PartPage{}, err
	}
	scope := "parts\x00" + u.Key + "\x00" + u.ID
	marker, err := s.marker(scope, o.Token)
	if err != nil {
		return storage.PartPage{}, err
	}
	out, err := s.partPage(ctx, u, marker, o.Limit)
	if err != nil {
		return storage.PartPage{}, err
	}
	var page storage.PartPage
	for _, p := range out.Parts {
		page.Parts = append(page.Parts, storage.PartInfo{Number: int(aws.ToInt32(p.PartNumber)), ETag: aws.ToString(p.ETag), Size: aws.ToInt64(p.Size)})
	}
	if aws.ToBool(out.IsTruncated) {
		page.NextToken, err = s.nextCursor(scope, marker, out.NextPartNumberMarker)
	}
	return page, err
}

// CompleteMultipart checks exact accepted validators and sizes before native publication.
func (s *Store) CompleteMultipart(ctx context.Context, u storage.Upload, requested []storage.CompletedPart) (storage.ObjectInfo, error) {
	if err := storage.ValidateUpload(u); err != nil {
		return storage.ObjectInfo{}, err
	}
	if err := storage.ValidateCompletedParts(requested); err != nil {
		return storage.ObjectInfo{}, err
	}
	parts := make([]types.CompletedPart, 0, len(requested))
	var marker *string
	for len(parts) < len(requested) {
		out, err := s.partPage(ctx, u, marker, min(1000, len(requested)-len(parts)))
		if err != nil {
			return storage.ObjectInfo{}, err
		}
		for _, p := range out.Parts {
			if len(parts) == len(requested) {
				break
			}
			want := requested[len(parts)]
			size := aws.ToInt64(p.Size)
			if int(aws.ToInt32(p.PartNumber)) != want.Number || aws.ToString(p.ETag) != want.ETag ||
				p.Size == nil || size < 0 || size > storage.MaxPartSize ||
				want.Number < len(requested) && size < storage.MinPartSize {
				return storage.ObjectInfo{}, storage.ErrInvalidPart
			}
			parts = append(parts, types.CompletedPart{
				PartNumber:        p.PartNumber,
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
		if len(parts) < len(requested) {
			if !aws.ToBool(out.IsTruncated) || len(out.Parts) == 0 || aws.ToString(out.NextPartNumberMarker) == "" || aws.ToString(marker) == *out.NextPartNumberMarker {
				return storage.ObjectInfo{}, storage.ErrInvalidPart
			}
			marker = out.NextPartNumberMarker
		}
	}
	out, err := s.complete(ctx, u, parts)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	return s.published(ctx, u.Key, out.VersionId, out.ETag, nil)
}

// complete submits provider ETags and checksums in ascending part order.
func (s *Store) complete(ctx context.Context, u storage.Upload, parts []types.CompletedPart) (*s3.CompleteMultipartUploadOutput, error) {
	out, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          &s.bucket,
		Key:             &u.Key,
		UploadId:        &u.ID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	})
	if err != nil {
		return nil, providerError("complete multipart", err, storage.ErrUploadNotFound)
	}
	return out, nil
}

// AbortMultipart discards an active upload and treats ended or missing uploads as success.
func (s *Store) AbortMultipart(ctx context.Context, u storage.Upload) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := storage.ValidateUpload(u); err != nil {
		if errors.Is(err, storage.ErrUploadNotFound) {
			return nil
		}
		return err
	}
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: &s.bucket, Key: &u.Key, UploadId: &u.ID})
	if err != nil {
		err = providerError("abort multipart", err, storage.ErrUploadNotFound)
		if errors.Is(err, storage.ErrUploadNotFound) {
			return nil
		}
	}
	return err
}
