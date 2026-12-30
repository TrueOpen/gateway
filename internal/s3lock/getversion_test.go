package s3lock

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
)

// GetVersion returns the whole object or an error, whether or not the storage states its length.
func TestGetVersionReadsTheWholeObject(t *testing.T) {
	object := bytes.Repeat([]byte("0123456789"), 1000)
	size := uint64(len(object))
	for name, tc := range map[string]struct {
		length int // the Content-Length sent; -1 for none
		max    uint64
		ok     bool
	}{
		"length":                 {len(object), size, true},
		"no length":              {-1, size, true},
		"length over the limit":  {len(object), size - 1, false},
		"no length, over limit":  {-1, size - 1, false},
		"ends before the length": {len(object) + 1, size + 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.length >= 0 {
					w.Header().Set("Content-Length", strconv.Itoa(tc.length))
				} else {
					w.(http.Flusher).Flush()
				}
				_, _ = w.Write(object)
			}))
			defer srv.Close()
			c := &Client{Endpoint: srv.URL, Region: "r", Bucket: "b"}
			got, err := c.GetVersion(context.Background(), "k", "v1", tc.max)
			if (err == nil) != tc.ok || tc.ok && !bytes.Equal(got, object) {
				t.Fatalf("read %d bytes, %v", len(got), err)
			}
		})
	}
}
