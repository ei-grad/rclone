package googlecloudstorage

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest/fstests"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	storage "google.golang.org/api/storage/v1"
)

func (f *Fs) SetUploadChunkSize(cs fs.SizeSuffix) (fs.SizeSuffix, error) {
	return f.setUploadChunkSize(cs)
}

var _ fstests.SetUploadChunkSizer = (*Fs)(nil)

func TestCheckUploadChunkSize(t *testing.T) {
	for _, test := range []struct {
		in string
		ok bool
	}{
		{"256Ki", true},
		{"16Mi", true},
		{"off", true},
		{"0", false},
		{"255Ki", false},
		{"257Ki", false},
	} {
		var cs fs.SizeSuffix
		require.NoError(t, cs.Set(test.in))
		assert.Equal(t, test.ok, checkUploadChunkSize(cs) == nil, test.in)
	}
}

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

// Check the chunks have the size asked for and that one which fails is
// retried however long it took to upload.
func TestUploadChunks(t *testing.T) {
	const bytesPerSecond = 1 << 20
	for _, test := range []struct {
		chunkSize fs.SizeSuffix
		size      int
		want      []string
	}{
		{16 * fs.Mebi, 17 << 20, []string{"bytes 0-16777215/*", "bytes 0-16777215/*", "bytes 16777216-17825791/17825792"}},
		{64 * fs.Mebi, 65 << 20, []string{"bytes 0-67108863/*", "bytes 0-67108863/*", "bytes 67108864-68157439/68157440"}},
		{chunkSizeOff, 17 << 20, nil},
	} {
		t.Run(test.chunkSize.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var ranges []string
				client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					n, err := io.Copy(io.Discard, req.Body)
					if err != nil {
						return nil, err
					}
					resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: req}
					body := "{}"
					if contentRange := req.Header.Get("Content-Range"); contentRange != "" {
						ranges = append(ranges, contentRange)
						time.Sleep(time.Duration(n) * time.Second / bytesPerSecond)
						if len(ranges) == 1 {
							resp.StatusCode = http.StatusServiceUnavailable
						} else if strings.HasSuffix(contentRange, "/*") {
							resp.Header.Set("X-Http-Status-Code-Override", "308")
						}
					} else {
						resp.Header.Set("Location", "https://example.com/session")
					}
					resp.Body = io.NopCloser(strings.NewReader(body))
					return resp, nil
				})}
				svc, err := storage.NewService(t.Context(), option.WithHTTPClient(client))
				require.NoError(t, err)
				f := &Fs{opt: Options{ChunkSize: test.chunkSize}}
				in := bytes.NewReader(make([]byte, test.size))
				_, err = svc.Objects.Insert("bucket", &storage.Object{Name: "file"}).Media(in, f.mediaOptions("")...).Context(t.Context()).Do()
				require.NoError(t, err)
				assert.Equal(t, test.want, ranges)
			})
		})
	}
}
