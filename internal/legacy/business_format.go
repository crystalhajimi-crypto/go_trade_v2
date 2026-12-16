package legacy

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"sync"
)

type businessFormatKey struct{}

func businessFormat(ctx context.Context) int {
	if n, ok := ctx.Value(businessFormatKey{}).(int); ok {
		return n
	}
	return 2
}

var blobTag = []byte{0, 'M', 'Z', 2}
var refTag = []byte{0, 'M', 'R', 2}

var compressors = sync.Pool{New: func() any {
	w, err := flate.NewWriter(io.Discard, flate.BestSpeed)
	if err != nil {
		panic(err)
	}
	return w
}}

// All original values are valid JSON or typed JSON arrays, so the NUL
// prefix cannot collide with a valid uncompressed value. Hashes always
// describe the decoded original bytes, never the compression format.
func packBlob(raw []byte) []byte {
	if len(raw) < 128 {
		return raw
	}
	var b bytes.Buffer
	b.Write(blobTag)
	w := compressors.Get().(*flate.Writer)
	w.Reset(&b)
	_, err := w.Write(raw)
	closeErr := w.Close()
	compressors.Put(w)
	if err != nil || closeErr != nil || b.Len() >= len(raw) {
		return raw
	}
	return b.Bytes()
}

func unpackBlob(stored []byte) ([]byte, error) {
	if !bytes.HasPrefix(stored, blobTag) {
		return stored, nil
	}
	reader := bytes.NewReader(stored[len(blobTag):])
	z := flate.NewReader(reader)
	defer z.Close()
	raw, err := io.ReadAll(io.LimitReader(z, archivePageBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > archivePageBytes || reader.Len() != 0 {
		return nil, fmt.Errorf("invalid compressed payload size or trailing data")
	}
	return raw, nil
}

// Remove an exact base64-encoded copy of raw evidence from a typed row.
// The offset and original evidence bytes reconstruct the original row
// without reserializing any other cell or changing its revision digest.
func packRevision(payload, raw []byte, hasEvidence bool) ([]byte, error) {
	full := packBlob(payload)
	if !hasEvidence || len(raw) < 64 {
		return full, nil
	}
	token, err := json.Marshal(raw)
	if err != nil {
		return nil, err
	}
	i := bytes.Index(payload, token)
	if i < 0 {
		return nil, fmt.Errorf("raw evidence not found in typed payload")
	}
	remainder := make([]byte, 0, len(payload)-len(token))
	remainder = append(remainder, payload[:i]...)
	remainder = append(remainder, payload[i+len(token):]...)
	body := packBlob(remainder)
	if len(body)+8 >= len(full) {
		return full, nil
	}
	result := make([]byte, 8, len(body)+8)
	copy(result, refTag)
	binary.BigEndian.PutUint32(result[4:], uint32(i))
	return append(result, body...), nil
}

func unpackRevision(stored, raw []byte) ([]byte, error) {
	if !bytes.HasPrefix(stored, refTag) {
		return unpackBlob(stored)
	}
	if len(stored) < 8 || len(raw) == 0 {
		return nil, fmt.Errorf("invalid raw evidence reference")
	}
	body, err := unpackBlob(stored[8:])
	if err != nil {
		return nil, err
	}
	i := int(binary.BigEndian.Uint32(stored[4:8]))
	token, err := json.Marshal(raw)
	if err != nil {
		return nil, err
	}
	if i < 0 || i > len(body) || len(body)+len(token) > archivePageBytes {
		return nil, fmt.Errorf("invalid raw evidence offset or size")
	}
	result := make([]byte, 0, len(body)+len(token))
	result = append(result, body[:i]...)
	result = append(result, token...)
	return append(result, body[i:]...), nil
}
