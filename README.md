# Hypercube S3 storage

An S3-compatible driver for Hypercube's typed storage manager. It supports streaming reads and writes, metadata-preserving copies, paginated listing, SigV4 upload and download grants, and resumable client multipart uploads.

## Register a disk

Construct the SDK client in your application with its region, credential provider and transport. The driver uses that client's endpoint, addressing style and checksum policy. Use a general-purpose S3 bucket with strong read-after-write consistency.

```go
var Uploads = storage.NewDiskKey("uploads")

objects, err := s3storage.New(s3storage.Options{Client: client, Bucket: "uploads"})
if err != nil {
    return err
}
manager, err := storage.NewManager(map[storage.DiskKey]storage.Store{Uploads: objects})
if err != nil {
    return err
}
// Supply manager in app.Options{Storage: manager}.
disk, err := manager.Disk(Uploads)
if err != nil {
    return err
}
info, err := disk.Put(ctx, "invoices/april.pdf", body, storage.PutOptions{
    ContentType: "application/pdf",
    Metadata:    map[string]string{"account": "42"},
})
```

The caller owns input streams and closes readers returned by Open. Keep the operation context alive until the reader is closed. Put uses 8 MiB parts and two workers per upload by default. Options.PartSize and Options.Concurrency tune memory and parallelism. Unknown-length uploads are limited to 10000 parts; choose a larger part size for streams that may exceed the default part capacity. Failed automatic uploads and copies attempt an abort with a fresh deadline, ten seconds by default through Options.CleanupTimeout. An interrupted write or a failed response after publication can leave the committed state uncertain. Inspect the destination before replaying the request. The SDK client and transport remain application-owned.

Copy selects a single CopyObject through 5 GiB and ranged multipart copy above that threshold. It uses the observed source ETag on every copy request and includes the source version ID when available. An immutable non-null version pins the source publication; a mutable null version does not. An open reader remains tied to the original GetObject response. List and ListParts tokens belong to a specific store instance and query. Save the upload key and ID to resume across application restarts, then start a fresh part listing.

Mutation results are post-publication observations. Immutable non-null provider version IDs pin the result when available. In an unversioned bucket, another writer can replace an object with the same bytes and ETag but different metadata before the confirming HEAD. Put and Copy compare known content attributes and return `storage.ErrObjectChanged` on a conflict; the write may already have committed, so reconcile before retrying. A resumed unversioned CompleteMultipart has no stored metadata witness and returns the observed snapshot. Suspended-versioning buckets have the same limitation because [their null version can be overwritten](https://docs.aws.amazon.com/AmazonS3/latest/userguide/AddingObjectstoVersionSuspendedBuckets.html). `Reader.Info()` belongs to the same response as the reader's bytes.

## Signed transfers and multipart

Authorize each grant in the application's authenticated control route. Set an explicit expiry in whole seconds (up to seven days), then send the returned URL, method, headers and expiry to the client. Use the exact headers when uploading an empty or nonempty body. A signed URL is a bearer credential. Temporary credentials may expire sooner. Check object size after upload if the application has a business size limit. Set HTTP server read, write and idle timeouts and bound the size of incoming JSON and any proxied upload bodies.

Native SigV4 binds canonical header values: runs of interior ASCII spaces can be equivalent under the signature even when the stored strings differ. Send the issued headers unchanged; the signature does not promise byte-exact whitespace identity. Semantically different metadata fails authorization. Clients with nil or anonymous credentials return `storage.ErrSigningUnavailable`; errors from configured credential providers retain their underlying cause.

BeginMultipart records the final content type and user metadata. Persist the upload reference with its application owner. SignPart grants PUT of one numbered part. Clients retain the response ETag including quotes. ListParts returns accepted part numbers, sizes and ETags. Submit a contiguous sequence from one to CompleteMultipart. Each nonfinal part must contain at least 5 MiB. Re-uploading a number replaces that part. Explicitly abort abandoned sessions and configure a bucket lifecycle rule to expire incomplete multipart uploads after your retention period.

For direct browser transfers, configure bucket CORS for your application's exact origin. Allow GET and PUT and allow the content-type, range and signed metadata headers used by your application. Expose the ETag response header so browser clients can finish multipart uploads. The application owns bucket permissions, CORS and lifecycle settings.

## Run locally

From this module in the Hypercube workspace, start the local services and run the example.

```sh
../start-test-services.sh
go run ./examples/s3
make integration
```

The example uploads and downloads a small private object using RustFS at `http://127.0.0.1:19000` with the local-only credentials supplied by the service script. It creates a random bucket, removes its object and deletes its bucket. Set `S3_ENDPOINT`, `S3_BUCKET` and standard AWS credential and region variables to use a different path-style endpoint or an existing bucket.

Supplied example and test buckets must never have had versioning enabled. Both entry points check this before writing; ordinary deletes cannot reclaim retained versions. Omit the bucket variable to use an owned disposable bucket.

`make test` runs SDK wire tests. With `S3_TEST_ENDPOINT` set, it also exercises the shared contract against that service. `make integration` selects the live suite and supplies the local RustFS endpoint and credentials by default. Override `S3_TEST_ENDPOINT`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optionally `AWS_REGION` for another endpoint. Tests automatically create and clean up an owned bucket. Set `S3_TEST_BUCKET` to use an existing bucket with isolated random test keys. A configured but unreachable endpoint fails the suite.

The live harness also forwards `AWS_SESSION_TOKEN` for temporary credentials. Development CI follows the framework checkout and RustFS image used by the workspace; pin a compatible released framework revision and tested image digest before publishing the driver.

Keep this module beside a `go-hypercube` checkout for development, as required by
its local `go.mod` replacement. Pin a released framework version before publishing.

Local CI compatibility: run `make ci-check` before pushing changes. See
[local CI checks](docs/local-ci.md) for prerequisites, full tests, and logs.
