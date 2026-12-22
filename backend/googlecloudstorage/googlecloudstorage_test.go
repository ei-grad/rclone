// Test GoogleCloudStorage filesystem interface

package googlecloudstorage_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rclone/rclone/backend/googlecloudstorage"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/fstest/fstests"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
)

func TestDisableHTTP2(t *testing.T) {
	// Closing an httptest server sets up HTTP/2 on http.DefaultTransport.
	// The transports rclone copies from it can't use HTTP/2 after that, so
	// give them an unused one to copy.
	oldTransport := http.DefaultTransport
	http.DefaultTransport = oldTransport.(*http.Transport).Clone()
	defer func() { http.DefaultTransport = oldTransport }()

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/data" {
			_, _ = io.WriteString(w, r.Proto)
			return
		}
		_, _ = io.WriteString(w, `{"mediaLink":"https://`+r.Host+`/data","size":"8","updated":"2025-01-01T00:00:00Z"}`)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	for _, test := range []struct {
		config string
		global bool
		want   string
	}{
		{"", false, "HTTP/1.1"},
		{",disable_http2=false", true, "HTTP/1.1"},
		{",disable_http2=false", false, "HTTP/2.0"},
	} {
		ctx, ci := fs.AddConfig(t.Context())
		ci.InsecureSkipVerify = true
		ci.DisableHTTP2 = test.global
		f, err := fs.NewFs(ctx, ":gcs,access_token=test,endpoint='"+server.URL+"/'"+test.config+":bucket")
		require.NoError(t, err)
		obj, err := f.NewObject(ctx, "test.bin")
		require.NoError(t, err)
		body, err := obj.Open(ctx)
		require.NoError(t, err)
		data, err := io.ReadAll(body)
		require.NoError(t, body.Close())
		require.NoError(t, err)
		require.Equal(t, test.want, string(data), "%+v", test)
		require.Equal(t, test.global, ci.DisableHTTP2)
	}
}

var chunkedUploadConfig = fstests.ChunkedUploadConfig{
	MinChunkSize:  googleapi.MinUploadChunkSize,
	CeilChunkSize: fstests.NextMultipleOf(googleapi.MinUploadChunkSize),
}

// TestIntegration runs integration tests against the remote
func TestIntegration(t *testing.T) {
	fstests.Run(t, &fstests.Opt{
		RemoteName:    "TestGoogleCloudStorage:",
		NilObject:     (*googlecloudstorage.Object)(nil),
		ChunkedUpload: chunkedUploadConfig,
	})
}

func TestIntegration2(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	name := "TestGoogleCloudStorage"
	fstests.Run(t, &fstests.Opt{
		RemoteName: name + ":",
		NilObject:  (*googlecloudstorage.Object)(nil),
		ExtraConfig: []fstests.ExtraConfigItem{
			{Name: name, Key: "directory_markers", Value: "true"},
		},
		ChunkedUpload: chunkedUploadConfig,
	})
}

func TestIntegration3(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	name := "TestGoogleCloudStorage"
	fstests.Run(t, &fstests.Opt{
		RemoteName: name + ":",
		NilObject:  (*googlecloudstorage.Object)(nil),
		ExtraConfig: []fstests.ExtraConfigItem{
			{Name: name, Key: "parallel_upload", Value: "true"},
		},
		ChunkedUpload: chunkedUploadConfig,
	})
}
