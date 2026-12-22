package market

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const historyArchiveRate = 8 << 20

type historyNetwork struct {
	source        *liveSource
	archiveClient *http.Client
	archiveBase   string
	rate          int64
}

func newHistoryNetwork() *historyNetwork {
	s := binanceLiveSource()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DisableKeepAlives = true
	tr.DisableCompression = true
	return &historyNetwork{source: s, archiveClient: &http.Client{Transport: tr, Timeout: 5 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, archiveBase: archiveBase, rate: historyArchiveRate}
}
func historyRESTParams(q HistoryRequest, p HistoryPart) (string, url.Values) {
	params := url.Values{"startTime": {strconv.FormatInt(p.Start.UnixMilli(), 10)}, "endTime": {strconv.FormatInt(p.End.UnixMilli()-1, 10)}, "interval": {"1m"}, "limit": {strconv.Itoa(int(p.End.Sub(p.Start) / time.Minute))}}
	if q.Dataset == HistoryIndexKlines {
		params.Set("pair", q.Symbol)
	} else {
		params.Set("symbol", q.Symbol)
	}
	return "/fapi/v1/" + historyFolder(q.Dataset), params
}
func historyRESTURL(base string, q HistoryRequest, p HistoryPart) string {
	endpoint, params := historyRESTParams(q, p)
	return base + endpoint + "?" + params.Encode()
}
func (n *historyNetwork) verifyRESTScope(ctx context.Context, q HistoryRequest, clock domain.Clock) error {
	e, err := NewEngine(clock, 512)
	if err != nil {
		return err
	}
	if err = n.source.catalog(ctx, e); err != nil {
		return err
	}
	for _, k := range e.Instruments() {
		if q.Dataset == HistoryIndexKlines {
			v := e.Read(k, Metadata, clock.Now())
			if v.Quality == domain.QualityKnown && v.Contract != nil && v.Contract.Pair == q.Symbol {
				return nil
			}
		} else if k.Symbol == q.Symbol {
			return nil
		}
	}
	return fmt.Errorf("%w: REST requires currently verified USD-M symbol/pair; use historical archive for inactive instruments", domain.ErrUnsupported)
}
func (n *historyNetwork) archiveGet(ctx context.Context, official string, rep *HistoryReport) (*http.Response, error) {
	if err := n.source.pace(ctx); err != nil {
		return nil, err
	}
	// Only the planner-generated fixed official route is accepted.
	if !strings.HasPrefix(official, archiveBase+"/data/futures/um/daily/") {
		return nil, fmt.Errorf("invalid archive route")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.archiveBase+strings.TrimPrefix(official, archiveBase), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	rep.Requests++
	resp, err := n.archiveClient.Do(req)
	if err != nil {
		return nil, err
	}
	if p := protection(resp); p != nil {
		resp.Body.Close()
		return nil, p
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			return nil, fmt.Errorf("%w: archive HTTP 404", domain.ErrMissing)
		}
		return nil, fmt.Errorf("%w: archive HTTP %d", domain.ErrUnavailable, resp.StatusCode)
	}
	if enc := resp.Header.Get("Content-Encoding"); enc != "" && !strings.EqualFold(enc, "identity") {
		resp.Body.Close()
		return nil, fmt.Errorf("unexpected archive content encoding")
	}
	return resp, nil
}
func (n *historyNetwork) checksum(ctx context.Context, p HistoryPart, rep *HistoryReport) (string, error) {
	resp, err := n.archiveGet(ctx, p.ChecksumURL, rep)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil {
		return "", err
	}
	if len(b) > 4096 {
		return "", fmt.Errorf("archive checksum size exceeded")
	}
	fields := strings.Fields(string(b))
	if len(fields) != 2 || len(fields[0]) != 64 || strings.TrimPrefix(fields[1], "*") != path.Base(p.URL) {
		return "", fmt.Errorf("%w: invalid checksum sidecar identity", domain.ErrConflict)
	}
	if _, err = hex.DecodeString(fields[0]); err != nil {
		return "", fmt.Errorf("%w: invalid SHA-256", domain.ErrConflict)
	}
	return strings.ToLower(fields[0]), nil
}
func (n *historyNetwork) download(ctx context.Context, p HistoryPart, rep *HistoryReport, f *os.File, budget int64) (int64, string, error) {
	resp, err := n.archiveGet(ctx, p.URL, rep)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	if resp.ContentLength > budget {
		return 0, "", fmt.Errorf("compressed history exceeds temp budget")
	}
	sum := sha256.New()
	w := io.MultiWriter(f, sum)
	buf := make([]byte, 64<<10)
	var total int64
	start := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return total, "", err
		}
		remain := budget - total
		if remain == 0 {
			var extra [1]byte
			got, e := io.ReadFull(resp.Body, extra[:])
			if got > 0 {
				return total, "", fmt.Errorf("compressed history exceeds temp budget")
			}
			if e != io.EOF {
				return total, "", e
			}
			break
		}
		got, e := resp.Body.Read(buf[:min(int64(len(buf)), remain)])
		if got > 0 {
			written, we := w.Write(buf[:got])
			total += int64(written)
			if we != nil {
				return total, "", we
			}
			if written != got {
				return total, "", io.ErrShortWrite
			}
			if n.rate > 0 {
				wait := time.Duration(float64(total)/float64(n.rate)*float64(time.Second)) - time.Since(start)
				if wait > 0 {
					if err := pause(ctx, wait); err != nil {
						return total, "", err
					}
				}
			}
		}
		if e == io.EOF {
			break
		}
		if e != nil {
			return total, "", e
		}
	}
	if total == 0 {
		return total, "", fmt.Errorf("empty source ZIP")
	}
	if resp.ContentLength >= 0 && total != resp.ContentLength {
		return total, "", io.ErrUnexpectedEOF
	}
	return total, hex.EncodeToString(sum.Sum(nil)), nil
}

// Restrict central directory complexity before zip.NewReader can allocate
// metadata. Daily V2.5 accepts exactly one regular CSV in a non-ZIP64 ZIP.
func verifyHistoryCentral(f *os.File, size int64) error {
	if size < 22 {
		return fmt.Errorf("short ZIP")
	}
	n := min(size, int64(65557))
	tail := make([]byte, n)
	if _, err := f.ReadAt(tail, size-n); err != nil {
		return err
	}
	idx := -1
	for i := len(tail) - 22; i >= 0; i-- {
		if binary.LittleEndian.Uint32(tail[i:i+4]) == 0x06054b50 && i+22+int(binary.LittleEndian.Uint16(tail[i+20:i+22])) == len(tail) {
			idx = i
			break
		}
	}
	if idx < 0 {
		return fmt.Errorf("missing ZIP end record")
	}
	x := tail[idx:]
	u16 := binary.LittleEndian.Uint16
	u32 := binary.LittleEndian.Uint32
	if u16(x[4:6]) != 0 || u16(x[6:8]) != 0 || u16(x[8:10]) != 1 || u16(x[10:12]) != 1 {
		return fmt.Errorf("unsupported multi-entry/multi-disk ZIP")
	}
	length, offset := int64(u32(x[12:16])), int64(u32(x[16:20]))
	if length < 46 || length > 65536 || offset+length != size-n+int64(idx) {
		return fmt.Errorf("invalid or oversized ZIP central directory")
	}
	return nil
}
func openHistoryZIP(f *os.File, size, budget int64, name string) (*zip.File, int64, error) {
	if err := verifyHistoryCentral(f, size); err != nil {
		return nil, 0, err
	}
	z, err := zip.NewReader(f, size)
	if err != nil {
		return nil, 0, err
	}
	if len(z.File) != 1 {
		return nil, 0, fmt.Errorf("ZIP must contain one CSV")
	}
	entry := z.File[0]
	if entry.Name != name || !entry.Mode().IsRegular() || entry.Flags&1 != 0 || (entry.Method != zip.Deflate && entry.Method != zip.Store) {
		return nil, 0, fmt.Errorf("unexpected ZIP entry name/type/method")
	}
	if entry.UncompressedSize64 == 0 || entry.UncompressedSize64 > uint64(budget-size) {
		return nil, 0, fmt.Errorf("compressed plus expanded history exceeds temp budget")
	}
	return entry, int64(entry.UncompressedSize64), nil
}
func (h *HistoryReader) archivePart(ctx context.Context, l *historyLease, q HistoryRequest, p *HistoryPartResult, rep *HistoryReport, prevID *int64, prevTime time.Time, consume func(context.Context, HistoryChunk) error) (err error) {
	missing := func(e error) error {
		if errors.Is(e, domain.ErrMissing) {
			p.Status = "missing"
			p.Reason = e.Error()
			p.gap(HistoryGap{Reason: "archive_missing", Start: p.Part.Start, End: p.Part.End})
		}
		return e
	}
	expected, e := h.network.checksum(ctx, p.Part, rep)
	if e != nil {
		return missing(e)
	}
	f, e := l.create()
	if e != nil {
		return e
	}
	defer func() {
		cleanupErr := errors.Join(f.Close(), l.clean())
		if cleanupErr != nil {
			p.Status = "failed"
		}
		err = errors.Join(err, cleanupErr)
		if err != nil && p.Reason == "" {
			p.Reason = err.Error()
		}
	}()
	size, digest, e := h.network.download(ctx, p.Part, rep, f, h.budget)
	p.CompressedBytes = size
	rep.PeakLogicalTempBytes = max(rep.PeakLogicalTempBytes, size)
	if e != nil {
		return missing(e)
	}
	p.SHA256 = digest
	if digest != expected {
		return fmt.Errorf("%w: ZIP SHA-256 mismatch", domain.ErrConflict)
	}
	p.ChecksumVerified = true
	if e = f.Sync(); e != nil {
		return e
	}
	entry, expanded, e := openHistoryZIP(f, size, h.budget, strings.TrimSuffix(path.Base(p.Part.URL), ".zip")+".csv")
	if e != nil {
		return e
	}
	p.ExpandedBytes = expanded
	rep.PeakLogicalTempBytes = max(rep.PeakLogicalTempBytes, size+expanded)
	observed := h.clock.Now()
	p.ObservedAt = timestamp(observed)
	scan := func(visit func(HistoryRow) error) error {
		rc, e := entry.Open()
		if e != nil {
			return e
		}
		e = scanHistoryCSV(ctx, rc, q.Dataset, observed, visit)
		return errors.Join(e, rc.Close())
	}
	v := newHistoryValidator(q, p, prevID, prevTime)
	if e = scan(v.accept); e != nil {
		return e
	}
	p.CRCVerified = true
	v.finish()
	available := h.clock.Now()
	if available.Before(observed) {
		return fmt.Errorf("%w: clock moved backwards", domain.ErrConflict)
	}
	p.AvailableAt = timestamp(available)
	return emitHistory(ctx, q, p, observed, available, scan, consume)
}
func (h *HistoryReader) restPart(ctx context.Context, q HistoryRequest, p *HistoryPartResult, rep *HistoryReport, consume func(context.Context, HistoryChunk) error) error {
	if e := h.network.source.pace(ctx); e != nil {
		return e
	}
	endpoint, params := historyRESTParams(q, p.Part)
	rep.Requests++
	raw, observed, e := h.network.source.l2Get(ctx, endpoint, params, h.clock)
	if e != nil {
		return e
	}
	digest := sha256.Sum256(raw)
	p.SHA256 = hex.EncodeToString(digest[:])
	p.ObservedAt = timestamp(observed)
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var rows [][]any
	if e = dec.Decode(&rows); e != nil || rows == nil || len(rows) > 1440 {
		return fmt.Errorf("invalid history REST response")
	}
	if e = dec.Decode(new(any)); e != io.EOF {
		return fmt.Errorf("trailing history REST response")
	}
	scan := func(visit func(HistoryRow) error) error {
		for _, fields := range rows {
			if e := ctx.Err(); e != nil {
				return e
			}
			if len(fields) != 12 {
				return fmt.Errorf("invalid REST history row")
			}
			strs := make([]string, len(fields))
			for i, x := range fields {
				switch a := x.(type) {
				case string:
					strs[i] = a
				case json.Number:
					strs[i] = string(a)
				default:
					return fmt.Errorf("invalid history REST field")
				}
			}
			row, e := parseHistoryRow(q.Dataset, strs, observed, HistoryREST)
			if e != nil {
				return e
			}
			if e = visit(row); e != nil {
				return e
			}
		}
		return nil
	}
	v := newHistoryValidator(q, p, nil, time.Time{})
	if e = scan(v.accept); e != nil {
		return e
	}
	v.finish()
	available := h.clock.Now()
	if available.Before(observed) {
		return fmt.Errorf("%w: clock moved backwards", domain.ErrConflict)
	}
	p.AvailableAt = timestamp(available)
	return emitHistory(ctx, q, p, observed, available, scan, consume)
}
