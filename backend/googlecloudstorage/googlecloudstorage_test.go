// Test GoogleCloudStorage filesystem interface

package googlecloudstorage_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/googlecloudstorage"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/fstest/fstests"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	storage "google.golang.org/api/storage/v1"
)

func TestParallelUpload(t *testing.T) {
	for _, abort := range []bool{false, true} {
		t.Run(fmt.Sprintf("abort=%v", abort), func(t *testing.T) {
			var parts, deleted []string
			var composed bool
			var mu sync.Mutex
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				q := r.URL.Query()
				assert.Equal(t, "payer", q.Get("userProject"))
				switch {
				case r.Method == "DELETE":
					assert.Equal(t, "123", q.Get("ifGenerationMatch"))
					assert.Equal(t, "123", q.Get("generation"))
					deleted = append(deleted, strings.TrimPrefix(r.URL.Path, "/b/bucket/o/"))
					w.WriteHeader(http.StatusNoContent)
				case strings.HasSuffix(r.URL.Path, "/dst/compose"):
					composed = true
					assert.Equal(t, "private", q.Get("destinationPredefinedAcl"))
					var req storage.ComposeRequest
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&req))
					assert.Equal(t, "yes", req.Destination.Metadata["sample"])
					assert.NotEmpty(t, req.Destination.Metadata["mtime"])
					assert.Equal(t, "NEARLINE", req.Destination.StorageClass)
					assert.Equal(t, []*storage.ComposeRequestSourceObjects{{Name: parts[1], Generation: 123}, {Name: parts[0], Generation: 123}}, req.SourceObjects)
					_, _ = io.WriteString(w, `{"size":"5"}`)
				default:
					assert.Equal(t, "0", q.Get("ifGenerationMatch"))
					name := q.Get("name")
					assert.NotEmpty(t, name)
					assert.NotEqual(t, "dst", name)
					parts = append(parts, name)
					_, _ = io.Copy(io.Discard, r.Body)
					data := []string{"de", "abc"}[len(parts)-1]
					crc := crc32.New(crc32.MakeTable(crc32.Castagnoli))
					_, _ = io.WriteString(crc, data)
					_ = json.NewEncoder(w).Encode(storage.Object{Name: name, Generation: 123, Size: uint64(len(data)), Crc32c: base64.StdEncoding.EncodeToString(crc.Sum(nil))})
				}
			}))
			defer server.Close()
			ctx, ci := fs.AddConfig(t.Context())
			ci.MultiThreadChunkSize = 3
			cfg := configmap.Simple{"anonymous": "true", "no_check_bucket": "true", "endpoint": server.URL + "/", "user_project": "payer", "object_acl": "private", "storage_class": "NEARLINE"}
			f, err := googlecloudstorage.NewFs(ctx, "test", "bucket", cfg)
			require.NoError(t, err)
			require.Nil(t, f.Features().OpenChunkWriter)
			cfg["parallel_upload"] = "true"
			f, err = googlecloudstorage.NewFs(ctx, "test", "bucket", cfg)
			require.NoError(t, err)
			require.NotNil(t, f.Features().OpenChunkWriter)
			src := object.NewStaticObjectInfo("src", time.Now(), 5, true, nil, f)
			info, writer, err := f.Features().OpenChunkWriter(ctx, "dst", src, &fs.HTTPOption{Key: "X-Goog-Meta-Sample", Value: "yes"})
			require.NoError(t, err)
			require.EqualValues(t, 3, info.ChunkSize)
			_, err = writer.WriteChunk(ctx, 1, strings.NewReader("de"))
			require.NoError(t, err)
			if abort {
				require.Error(t, writer.Close(ctx))
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				require.NoError(t, writer.Abort(canceled))
			} else {
				_, err = writer.WriteChunk(ctx, 0, strings.NewReader("abc"))
				require.NoError(t, err)
				require.NoError(t, writer.Close(ctx))
			}
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, !abort, composed)
			assert.ElementsMatch(t, parts, deleted)
		})
	}
}

func TestParallelUploadConcurrentAbort(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	deleted := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			deleted <- r.URL.Query().Get("ifGenerationMatch")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		<-release
		_ = json.NewEncoder(w).Encode(storage.Object{Name: r.URL.Query().Get("name"), Generation: 123, Size: 3, Crc32c: "Nks/tw=="})
	}))
	defer server.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	ctx := t.Context()
	cfg := configmap.Simple{"anonymous": "true", "no_check_bucket": "true", "endpoint": server.URL + "/", "parallel_upload": "true"}
	f, err := googlecloudstorage.NewFs(ctx, "test", "bucket", cfg)
	require.NoError(t, err)
	src := object.NewStaticObjectInfo("src", time.Now(), 3, true, nil, f)
	_, writer, err := f.Features().OpenChunkWriter(ctx, "dst", src)
	require.NoError(t, err)
	written := make(chan error, 1)
	go func() {
		_, err := writer.WriteChunk(ctx, 0, strings.NewReader("abc"))
		written <- err
	}()
	select {
	case <-started:
	case err := <-written:
		t.Fatalf("write ended before upload: %v", err)
	}
	aborted := make(chan error, 1)
	go func() { aborted <- writer.Abort(ctx) }()
	select {
	case err := <-aborted:
		t.Fatalf("abort returned before part was recorded: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	unblock()
	require.NoError(t, <-written)
	require.NoError(t, <-aborted)
	require.Len(t, deleted, 1)
	require.Equal(t, "123", <-deleted)
	_, err = writer.WriteChunk(ctx, 0, strings.NewReader("abc"))
	require.Error(t, err)
	require.Error(t, writer.Close(ctx))
}

func TestDownloadTransport(t *testing.T) {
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
		disable string
		global  bool
		want    string
	}{
		{"true", false, "HTTP/1.1"},
		{"false", true, "HTTP/1.1"},
	} {
		ctx, ci := fs.AddConfig(t.Context())
		ci.InsecureSkipVerify = true
		ci.DisableHTTP2 = test.global
		cfg := configmap.Simple{"access_token": "test", "endpoint": server.URL + "/", "disable_http2": test.disable}
		f, err := googlecloudstorage.NewFs(ctx, "test", "bucket", cfg)
		require.NoError(t, err)
		obj, err := f.NewObject(ctx, "test.bin")
		require.NoError(t, err)
		body, err := obj.Open(ctx)
		require.NoError(t, err)
		data, err := io.ReadAll(body)
		require.NoError(t, body.Close())
		require.NoError(t, err)
		require.Equal(t, test.want, string(data))
		require.Equal(t, test.global, ci.DisableHTTP2)
	}
}

func TestUploadChunkSize(t *testing.T) {
	for _, test := range []struct {
		name  string
		size  int64
		chunk string
		want  int64
	}{
		{"large", 2_000_000_000, "", 64 << 20},
		{"small", 32 << 20, "", 16 << 20},
		{"stream", -1, "", 16 << 20},
		{"explicit", 2_000_000_000, "256Ki", 256 << 10},
	} {
		t.Run(test.name, func(t *testing.T) {
			// The SDK fills the first chunk before initiating a resumable upload.
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "stop after buffering", http.StatusBadRequest)
			}))
			defer server.Close()
			cfg := configmap.Simple{"anonymous": "true", "no_check_bucket": "true", "endpoint": server.URL + "/"}
			if test.chunk != "" {
				cfg["chunk_size"] = test.chunk
			}
			ctx := t.Context()
			f, err := googlecloudstorage.NewFs(ctx, "test", "bucket", cfg)
			require.NoError(t, err)
			src := object.NewStaticObjectInfo("test.bin", time.Now(), test.size, true, nil, f)
			reader := &io.LimitedReader{R: zeroReader{}, N: 2_000_000_000}
			_, err = f.Put(ctx, reader, src)
			require.ErrorContains(t, err, "stop after buffering")
			require.Equal(t, test.want, 2_000_000_000-reader.N)
		})
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// TestIntegration runs integration tests against the remote
func TestIntegration(t *testing.T) {
	fstests.Run(t, &fstests.Opt{
		RemoteName: "TestGoogleCloudStorage:",
		NilObject:  (*googlecloudstorage.Object)(nil),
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
	})
}
