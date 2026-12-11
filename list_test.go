package s3storage

import (
	"io"
	"net/http"
	"testing"

	"github.com/go-hypercube/go-hypercube/storage"
)

// TestListPreservesEscapedKeys exercises XML-unsafe Unicode, literal escapes and plus signs.
func TestListPreservesEscapedKeys(t *testing.T) {
	s := wireStore(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("encoding-type") != "url" {
			t.Errorf("missing S3 URL encoding request")
		}
		_, _ = io.WriteString(w, "<ListBucketResult><EncodingType>url</EncodingType><Contents><Key>a%2F%EF%BF%BE%2B%2520</Key><Size>1</Size></Contents></ListBucketResult>")
	}, 0)
	out, err := s.List(t.Context(), storage.ListOptions{})
	if err != nil || len(out.Objects) != 1 || out.Objects[0].Key != "a/\ufffe+%20" {
		t.Fatalf("list result %#v %v", out, err)
	}
}
