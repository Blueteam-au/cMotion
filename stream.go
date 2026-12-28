package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"
)

// Control frames are small JSON lines. Binary payloads are length delimited.
// The controller streams between workers and never spools application state.
func line(in *bufio.Reader, value any) error {
	p, err := in.ReadSlice('\n')
	if err != nil {
		return err
	}
	if len(p) > maxMessage {
		return errors.New("oversized control frame")
	}
	return strict(p, value)
}
func writeLine(out io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) >= maxMessage {
		return errors.New("oversized control frame")
	}
	_, err = out.Write(append(b, '\n'))
	return err
}

type packet struct {
	File   string `json:"file,omitempty"`
	Offset int64  `json:"offset,omitempty"`
	Length int64  `json:"length,omitempty"`
	End    bool   `json:"end,omitempty"`
	Root   string `json:"root,omitempty"`
}
type stats struct {
	Payload, Elapsed time.Duration
	Bytes            int64 `json:"bytes"`
	Files            int   `json:"records"`
}

func sendFile(out io.Writer, p packet, reader io.Reader) error {
	if err := writeLine(out, p); err != nil {
		return err
	}
	h := sha256.New()
	if _, err := io.CopyN(io.MultiWriter(out, h), reader, p.Length); err != nil {
		return err
	}
	_, err := out.Write(h.Sum(nil))
	return err
}
func receiveFile(in io.Reader, w io.Writer, n int64) ([32]byte, error) {
	var digest [32]byte
	h := sha256.New()
	if _, err := io.CopyN(io.MultiWriter(w, h), in, n); err != nil {
		return digest, err
	}
	if _, err := io.ReadFull(in, digest[:]); err != nil {
		return digest, err
	}
	if !bytes.Equal(digest[:], h.Sum(nil)) {
		return digest, errors.New("transfer checksum mismatch")
	}
	return digest, nil
}
func relay(in *bufio.Reader, out io.Writer, limit int64) (stats, error) {
	var s stats
	for {
		var p packet
		if err := line(in, &p); err != nil {
			return s, err
		}
		if p.Length < 0 || p.Length > limit-s.Bytes || s.Files > 1000000 {
			return s, errors.New("invalid stream length")
		}
		if err := writeLine(out, p); err != nil {
			return s, err
		}
		if p.End {
			return s, nil
		}
		t := time.Now()
		if _, err := io.CopyN(out, in, p.Length+32); err != nil {
			return s, err
		}
		s.Payload += time.Since(t)
		s.Bytes += p.Length
		s.Files++
	}
}

var fileName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,199}$`)

func sendImages(dir string, out io.Writer) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		n := e.Name()
		if n == "parent" || strings.HasSuffix(n, ".log") || n == "stats-dump" {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		if !fileName.MatchString(n) || !info.Mode().IsRegular() {
			return errors.New("unexpected checkpoint entry")
		}
		f, err := os.Open(filepath.Join(dir, n))
		if err != nil {
			return err
		}
		err = sendFile(out, packet{File: n, Length: info.Size()}, f)
		f.Close()
		if err != nil {
			return err
		}
	}
	return writeLine(out, packet{End: true})
}
func recvImages(dir string, in *bufio.Reader, limit int64) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	hasInventory := false
	for n := 0; n < 100000; n++ {
		var p packet
		if err := line(in, &p); err != nil {
			return err
		}
		if p.End {
			if !hasInventory {
				return errors.New("missing CRIU inventory")
			}
			return nil
		}
		if !fileName.MatchString(p.File) || p.File == "parent" || p.Offset != 0 || p.Length < 0 || p.Length > limit {
			return errors.New("invalid image record")
		}
		f, err := os.OpenFile(filepath.Join(dir, p.File), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		_, err = receiveFile(in, f, p.Length)
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if p.File == "inventory.img" && p.Length > 0 {
			hasInventory = true
		}
		limit -= p.Length
	}
	return errors.New("too many checkpoint entries")
}

// A disk belongs to one transaction. Live passes can race writes. After
// unmount, scan the disk or the cumulative kernel dirty set. The receiver
// always verifies a complete baseline and every subsequent changed block.
type diskCopy struct {
	baselineRate int64
	path         string
	size         int64
	sums         [][32]byte
	tracked      bool
	baseline     [][32]byte
	selective    bool
	dirty        []bool
	verified     os.FileInfo
}

func (d *diskCopy) blockSize() int64 {
	if d.tracked {
		return eraBlockBytes
	}
	return mib
}
func (d *diskCopy) begin(final bool, flags int) (*os.File, error) {
	if d.size <= 0 || d.size%mib != 0 || d.size > 65536*mib || final && d.sums == nil {
		return nil, errors.New("invalid volume pass")
	}
	f, err := os.OpenFile(d.path, flags, 0)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() != d.size {
		f.Close()
		return nil, errors.New("unexpected volume size or type")
	}
	if d.sums == nil {
		// The receiver is always a fresh sparse file. A block cleared after
		// the live pass still has a different digest and MUST be transmitted.
		zero := sha256.Sum256(make([]byte, d.blockSize()))
		d.sums = make([][32]byte, d.size/d.blockSize())
		for i := range d.sums {
			d.sums[i] = zero
		}
	}
	return f, nil
}
func (d *diskCopy) root() string {
	h := sha256.New()
	for _, v := range d.sums {
		h.Write(v[:])
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// Bound memory usage, preserve stream order and use up to four CPUs for
// the two mandatory full scans on the stop path.
func (d *diskCopy) scan(f *os.File, visit func(int, []byte, [32]byte) error) error {
	return d.scanBlocks(f, nil, visit)
}
func (d *diskCopy) scanBlocks(f *os.File, selected []bool, visit func(int, []byte, [32]byte) error) error {
	if selected != nil && len(selected) != len(d.sums) {
		return errors.New("wrong dirty bitmap size")
	}
	indices := make([]int, 0, len(d.sums))
	for i := range d.sums {
		if selected == nil || selected[i] {
			indices = append(indices, i)
		}
	}
	type block struct {
		data []byte
		sum  [32]byte
		err  error
	}
	blocks := make([]block, min(4, runtime.GOMAXPROCS(0)))
	for i := range blocks {
		blocks[i].data = make([]byte, d.blockSize())
	}
	for base := 0; base < len(indices); base += len(blocks) {
		batch := blocks[:min(len(blocks), len(indices)-base)]
		var wg sync.WaitGroup
		for i := range batch {
			wg.Go(func() {
				b := &batch[i]
				_, b.err = f.ReadAt(b.data, int64(indices[base+i])*d.blockSize())
				if b.err == nil {
					b.sum = sha256.Sum256(b.data)
				}
			})
		}
		wg.Wait()
		for i, b := range batch {
			if b.err != nil {
				return b.err
			}
			if err := visit(indices[base+i], b.data, b.sum); err != nil {
				return err
			}
		}
	}
	return nil
}

// Pace only nonzero payload on the first live disk pass. Reclaiming time
// spent on sparse holes or delayed I/O would create another large burst.
type baselinePacer struct {
	rate int64 // MiB per second
	next time.Time
}

func (p *baselinePacer) delay(now time.Time, bytes int64) time.Duration {
	if p.rate == 0 {
		return 0
	}
	if p.next.Before(now.Add(-4 * time.Millisecond)) {
		p.next = now
	}
	wait := max(0, p.next.Sub(now))
	p.next = p.next.Add(time.Duration(bytes) * time.Second / time.Duration(p.rate*mib))
	return wait
}

func (d *diskCopy) send(final bool, out io.Writer) error {
	var pace baselinePacer
	if d.sums == nil && !final {
		pace.rate = d.baselineRate
	}
	if d.sums != nil && d.selective && len(d.dirty) != len(d.sums) {
		return errors.New("missing write tracking epoch")
	}
	f, err := d.begin(final, os.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	var selected []bool
	if d.selective {
		selected = d.dirty
	}
	err = d.scanBlocks(f, selected, func(i int, data []byte, sum [32]byte) error {
		// In verify mode, compare the entire offline disk to the tracker.
		// Live passes can legitimately race writes after the metadata snapshot.
		changed := d.sums[i] != sum || d.baseline != nil && d.baseline[i] != sum
		if final && changed && d.dirty != nil && (len(d.dirty) != len(d.sums) || !d.dirty[i]) {
			return fmt.Errorf("change tracking missed block %d", i)
		}
		if d.sums[i] == sum {
			return nil
		}
		if pace.rate != 0 {
			time.Sleep(pace.delay(time.Now(), int64(len(data))))
		}
		d.sums[i] = sum
		if err := writeLine(out, packet{Offset: int64(i) * d.blockSize(), Length: d.blockSize()}); err != nil {
			return err
		}
		if _, err := out.Write(data); err != nil {
			return err
		}
		_, err := out.Write(sum[:])
		return err
	})
	if err != nil {
		return err
	}
	if d.tracked && !d.selective && d.baseline == nil {
		d.baseline = append([][32]byte(nil), d.sums...)
	}
	return writeLine(out, packet{End: true, Root: d.root()})
}
func (d *diskCopy) receive(final bool, in *bufio.Reader) error {
	incremental := d.sums != nil
	f, err := d.begin(final, os.O_RDWR)
	if err != nil {
		return err
	}
	defer f.Close()
	if d.selective && incremental {
		st, err := f.Stat()
		if err != nil || d.verified == nil || !os.SameFile(d.verified, st) || !d.verified.ModTime().Equal(st.ModTime()) {
			return errors.New("staged disk changed outside the receiver")
		}
	}
	// During an incremental pass the private destination is unmounted. Read
	// the old blocks in parallel with the source scan. A block that races a
	// write is never trusted: re-read every touched block after fsync.
	var observed [][32]byte
	var touched []int
	var scanErr error
	var scan sync.WaitGroup
	if incremental && !d.selective {
		observed = make([][32]byte, len(d.sums))
		scan.Go(func() {
			scanErr = d.scan(f, func(i int, _ []byte, sum [32]byte) error {
				observed[i] = sum
				return nil
			})
		})
		defer scan.Wait()
	}
	next := int64(0)
	for {
		var p packet
		if err := line(in, &p); err != nil {
			return err
		}
		if p.End {
			if p.Root != d.root() {
				return errors.New("volume manifest mismatch")
			}
			break
		}
		if p.File != "" || p.Length != d.blockSize() || p.Offset < next || p.Offset >= d.size || p.Offset%d.blockSize() != 0 {
			return errors.New("invalid volume block")
		}
		if _, err := f.Seek(p.Offset, io.SeekStart); err != nil {
			return err
		}
		digest, err := receiveFile(in, f, p.Length)
		if err != nil {
			return err
		}
		d.sums[p.Offset/d.blockSize()] = digest
		if incremental {
			touched = append(touched, int(p.Offset/d.blockSize()))
		}
		next = p.Offset + d.blockSize()
	}
	if err := f.Sync(); err != nil {
		return err
	}
	d.verified, err = f.Stat()
	if err != nil {
		return err
	}
	if !incremental {
		return d.scan(f, func(i int, _ []byte, sum [32]byte) error {
			if sum != d.sums[i] {
				return fmt.Errorf("staged disk mismatch at block %d", i)
			}
			return nil
		})
	}
	scan.Wait()
	if scanErr != nil {
		return scanErr
	}
	buf := make([]byte, d.blockSize())
	for _, i := range touched {
		if _, err := f.ReadAt(buf, int64(i)*d.blockSize()); err != nil {
			return err
		}
		if sha256.Sum256(buf) != d.sums[i] {
			return fmt.Errorf("staged disk mismatch at block %d", i)
		}
		if !d.selective {
			observed[i] = d.sums[i]
		}
	}
	for i, sum := range observed {
		if sum != d.sums[i] {
			return fmt.Errorf("staged disk mismatch at block %d", i)
		}
	}
	return nil
}
