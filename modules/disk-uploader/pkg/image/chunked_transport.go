package image

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"

	"go.uber.org/zap"

	"github.com/kubevirt/kubevirt-tekton-tasks/modules/shared/pkg/log"
)

type chunkedTransport struct {
	base           http.RoundTripper
	chunkSizeBytes int64 // bytes
}

func newChunkedTransport(chunkSize int) http.RoundTripper {
	return &chunkedTransport{base: http.DefaultTransport, chunkSizeBytes: int64(chunkSize) * 1024 * 1024}
}

func (t *chunkedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// Only intercept the blob-upload PATCH - everything else (auth, manifest
	// PUT, HEAD checks, and the final commit PUT with its empty body) passes
	// through untouched. The commit PUT is a different method entirely.
	if req.Method != http.MethodPatch || !strings.Contains(req.URL.Path, "/blobs/uploads/") {
		return t.base.RoundTrip(req)
	}
	return t.uploadInChunks(req)
}

func (t *chunkedTransport) uploadInChunks(req *http.Request) (*http.Response, error) {
	body := req.Body
	defer body.Close()

	location := req.URL.String()
	// Purely for log correlation — each blob (config, each layer) gets its own
	// upload session from the registry, visible as the last path segment.
	// Without this, two different blobs both logging "chunk 0" look identical
	uploadID := path.Base(req.URL.Path)
	var offset int64
	buf := make([]byte, t.chunkSizeBytes)
	chunkNum := 0

	for {
		n, readErr := io.ReadFull(body, buf)
		if n == 0 {
			break
		}
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			return nil, fmt.Errorf("reading chunk %d from layer: %w", chunkNum, readErr)
		}
		isFinalChunk := readErr == io.EOF || readErr == io.ErrUnexpectedEOF
		wantEnd := offset + int64(n) - 1

		chunkReq, err := http.NewRequestWithContext(req.Context(), http.MethodPatch, location, bytes.NewReader(buf[:n]))
		if err != nil {
			return nil, err
		}
		chunkReq.Header = req.Header.Clone()
		chunkReq.Header.Set("Content-Type", "application/octet-stream")
		chunkReq.Header.Set("Content-Range", fmt.Sprintf("%d-%d", offset, wantEnd))
		chunkReq.ContentLength = int64(n)

		resp, err := t.base.RoundTrip(chunkReq)
		if err != nil {
			log.Logger().Error("chunk upload request failed", zap.String("upload_id", uploadID), zap.Int("chunk", chunkNum), zap.Int64("offset", offset), zap.Error(err))
			return nil, fmt.Errorf("chunk %d upload failed at offset %d: %w", chunkNum, offset, err)
		}

		gotRange := resp.Header.Get("Range")
		log.Logger().Info("chunk uploaded",
			zap.String("upload_id", uploadID),
			zap.Int("chunk", chunkNum),
			zap.Int64("offset", offset),
			zap.Int("bytes", n),
			zap.Int("status", resp.StatusCode),
			zap.String("range_header", gotRange),
			zap.Bool("final", isFinalChunk))

		if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusCreated {
			respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			return nil, fmt.Errorf("chunk %d upload failed at offset %d: unexpected status %s: %s", chunkNum, offset, resp.Status, string(respBody))
		}

		// Confirm the registry's own account of what it received matches
		// what we sent, rather than trusting a 2xx status alone.
		wantRange := fmt.Sprintf("0-%d", wantEnd)
		if gotRange != "" && gotRange != wantRange {
			resp.Body.Close()
			return nil, fmt.Errorf("registry did not acknowledge full chunk %d: sent %s, registry Range header says %q — possible silent data loss, aborting rather than continuing", chunkNum, wantRange, gotRange)
		}

		offset += int64(n)
		chunkNum++

		if isFinalChunk {
			// Return the real response from the last chunk, not a fabricated
			// one - it already has the correct StatusCode, Location header,
			// and .Request set by the underlying transport, which is exactly
			// what streamBlob's nextLocation() needs to proceed to commitBlob.
			resp.Body.Close()
			resp.Body = io.NopCloser(bytes.NewReader(nil))
			return resp, nil
		}

		nextLoc := resp.Header.Get("Location")
		resp.Body.Close()
		if nextLoc == "" {
			return nil, fmt.Errorf("registry did not return a Location header after chunk %d", chunkNum-1)
		}

		// Resolve the next location to the full (absolute) URL. Registries are within their
		// rights to return a relative path rather than a full URL - RFC 7231 allows it.
		nextLocURL, err := url.Parse(nextLoc)
		if err != nil {
			return nil, fmt.Errorf("chunk %d returned an invalid Location header %q: %w", chunkNum-1, nextLoc, err)
		}
		location = chunkReq.URL.ResolveReference(nextLocURL).String()
	}

	return nil, fmt.Errorf("no data read from layer — empty blob")
}
