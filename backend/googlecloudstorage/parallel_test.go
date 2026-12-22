package googlecloudstorage_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"hash/crc32"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	storage "google.golang.org/api/storage/v1"
)

// fakeBucket is a GCS server with one bucket which can be made to fail
type fakeBucket struct {
	t *testing.T
	// If set, called with "insert" or "compose" and how many of these
	// requests there have been. Return "unavailable" to fail the request or
	// "lost" to do it but not send the response.
	fail func(method string, n int) string

	mu         sync.Mutex
	contents   map[string]string
	objects    map[string]storage.Object
	calls      map[string]int
	generation int64
}

func newFakeBucket(t *testing.T, config string) (*fakeBucket, fs.Fs) {
	b := &fakeBucket{t: t, contents: map[string]string{}, objects: map[string]storage.Object{}, calls: map[string]int{}}
	server := httptest.NewServer(b)
	t.Cleanup(server.Close)
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries = 3
	f, err := fs.NewFs(ctx, ":gcs,anonymous,no_check_bucket,parallel_upload,user_project=payer,endpoint='"+server.URL+"/'"+config+":bucket")
	require.NoError(t, err)
	return b, f
}

// store saves contents as o - call with the lock held
func (b *fakeBucket) store(o storage.Object, contents string) storage.Object {
	b.generation++
	o.Generation = b.generation
	o.Size = uint64(len(contents))
	crc := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	_, _ = io.WriteString(crc, contents)
	o.Crc32c = base64.StdEncoding.EncodeToString(crc.Sum(nil))
	b.objects[o.Name], b.contents[o.Name] = o, contents
	return o
}

func (b *fakeBucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	assert.Equal(b.t, "payer", q.Get("userProject"))
	_, name, _ := strings.Cut(r.URL.Path, "/o/")
	var o storage.Object
	var contents, method string
	switch {
	case strings.HasSuffix(name, "/compose"):
		method, name = "compose", strings.TrimSuffix(name, "/compose")
		assert.Equal(b.t, "private", q.Get("destinationPredefinedAcl"))
	case r.Method == "POST":
		method, name = "insert", q.Get("name")
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		assert.NoError(b.t, err)
		body := multipart.NewReader(r.Body, params["boundary"])
		meta, err := body.NextPart()
		assert.NoError(b.t, err)
		assert.NoError(b.t, json.NewDecoder(meta).Decode(&o))
		media, err := body.NextPart()
		assert.NoError(b.t, err)
		data, err := io.ReadAll(media)
		assert.NoError(b.t, err)
		contents = string(data)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls[method]++
	failure := ""
	if method != "" && b.fail != nil {
		failure = b.fail(method, b.calls[method])
	}
	if failure == "unavailable" {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	old, found := b.objects[name]
	switch {
	case method == "insert":
		if q.Get("ifGenerationMatch") == "0" && found {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		o = b.store(o, contents)
	case method == "compose":
		var req storage.ComposeRequest
		assert.NoError(b.t, json.NewDecoder(r.Body).Decode(&req))
		for _, source := range req.SourceObjects {
			if b.objects[source.Name].Generation != source.Generation {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			contents += b.contents[source.Name]
		}
		o = b.store(*req.Destination, contents)
	case !found:
		w.WriteHeader(http.StatusNotFound)
		return
	case r.Method == "DELETE":
		assert.NotEmpty(b.t, q.Get("generation"))
		delete(b.objects, name)
		delete(b.contents, name)
		w.WriteHeader(http.StatusNoContent)
		return
	default:
		o = old
	}
	if failure == "lost" {
		conn, _, err := w.(http.Hijacker).Hijack()
		assert.NoError(b.t, err)
		_ = conn.Close()
		return
	}
	assert.NoError(b.t, json.NewEncoder(w).Encode(o))
}

// upload "abcde" to "dir/dst" in chunks of 3 bytes, last chunk first
func (b *fakeBucket) upload(f fs.Fs) error {
	ctx, ci := fs.AddConfig(b.t.Context())
	ci.MultiThreadChunkSize = 3
	src := object.NewStaticObjectInfo("src", time.Now(), 5, true, nil, f)
	info, writer, err := f.Features().OpenChunkWriter(ctx, "dir/dst", src, &fs.HTTPOption{Key: "X-Goog-Meta-Sample", Value: "yes"})
	require.NoError(b.t, err)
	require.EqualValues(b.t, 3, info.ChunkSize)
	for _, n := range []int{1, 0} {
		_, err = writer.WriteChunk(ctx, n, strings.NewReader([]string{"abc", "de"}[n]))
		if err != nil {
			break
		}
	}
	if err == nil {
		err = writer.Close(ctx)
	}
	if err != nil {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.NoError(b.t, writer.Abort(canceled))
	}
	return err
}

func TestParallelUpload(t *testing.T) {
	first := func(method, failure string) func(string, int) string {
		return func(m string, n int) string {
			if m == method && n == 1 {
				return failure
			}
			return ""
		}
	}
	always := func(method, failure string) func(string, int) string {
		return func(m string, n int) string {
			if m == method {
				return failure
			}
			return ""
		}
	}
	for _, test := range []struct {
		name    string
		config  string
		fail    func(method string, n int) string
		inserts int
		ok      bool
	}{
		{name: "OK", inserts: 2, ok: true},
		{name: "RetryPart", fail: first("insert", "unavailable"), inserts: 3, ok: true},
		{name: "RetryLostPart", fail: first("insert", "lost"), inserts: 3, ok: true},
		{name: "RetryCompose", fail: first("compose", "unavailable"), inserts: 2, ok: true},
		{name: "RetryLostCompose", fail: first("compose", "lost"), inserts: 2, ok: true},
		{name: "FailPart", fail: always("insert", "unavailable"), inserts: 3},
		{name: "FailLostPart", config: ",chunk_size=off", fail: first("insert", "lost"), inserts: 1},
		{name: "FailCompose", fail: always("compose", "unavailable"), inserts: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			b, f := newFakeBucket(t, test.config)
			b.fail = test.fail
			err := b.upload(f)
			assert.Equal(t, test.inserts, b.calls["insert"])
			if !test.ok {
				require.Error(t, err)
				assert.Empty(t, b.contents)
				return
			}
			require.NoError(t, err)
			// Check there are no temporary objects left
			assert.Equal(t, map[string]string{"dir/dst": "abcde"}, b.contents)
			dst := b.objects["dir/dst"]
			assert.Equal(t, "yes", dst.Metadata["sample"])
			assert.NotEmpty(t, dst.Metadata["mtime"])
		})
	}
}

// Check Abort waits for a part being uploaded so that it can delete it
func TestParallelUploadConcurrentAbort(t *testing.T) {
	b, f := newFakeBucket(t, "")
	started := make(chan struct{})
	release := make(chan struct{})
	b.fail = func(method string, n int) string {
		close(started)
		<-release
		return ""
	}
	ctx := t.Context()
	src := object.NewStaticObjectInfo("src", time.Now(), 3, true, nil, f)
	_, writer, err := f.Features().OpenChunkWriter(ctx, "dst", src)
	require.NoError(t, err)
	written := make(chan error, 1)
	go func() {
		_, err := writer.WriteChunk(ctx, 0, strings.NewReader("abc"))
		written <- err
	}()
	<-started
	aborted := make(chan error, 1)
	go func() { aborted <- writer.Abort(ctx) }()
	select {
	case err := <-aborted:
		t.Errorf("Abort returned before the part was uploaded: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-written)
	if !t.Failed() {
		require.NoError(t, <-aborted)
	}
	assert.Empty(t, b.contents)
	_, err = writer.WriteChunk(ctx, 0, strings.NewReader("abc"))
	require.Error(t, err)
	require.Error(t, writer.Close(ctx))
}

func TestParallelUploadStorageClass(t *testing.T) {
	for config, want := range map[string]bool{
		"":                        true,
		",storage_class=STANDARD": true,
		",storage_class=NEARLINE": false,
		",storage_class=COLDLINE": false,
		",storage_class=ARCHIVE":  false,
		",parallel_upload=false":  false,
	} {
		_, f := newFakeBucket(t, config)
		assert.Equal(t, want, f.Features().OpenChunkWriter != nil, config)
	}
}
