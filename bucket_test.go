package s3storage

import (
	"fmt"
	"net/http"
	"testing"
)

// TestSuppliedBucketRequiresUnversionedStorage prevents cleanup from retaining object versions.
func TestSuppliedBucketRequiresUnversionedStorage(t *testing.T) {
	for _, status := range []string{"", "Enabled", "Suspended"} {
		t.Run("status="+status, func(t *testing.T) {
			store := wireStore(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || !r.URL.Query().Has("versioning") {
					t.Errorf("unexpected versioning request: %s %s", r.Method, r.URL.Path)
				}
				_, _ = fmt.Fprintf(w, "<VersioningConfiguration><Status>%s</Status></VersioningConfiguration>", status)
			}, 0)
			err := requireUnversioned(t.Context(), store.client, "bucket")
			if (err != nil) != (status != "") {
				t.Fatalf("versioning %q: %v", status, err)
			}
		})
	}
}
