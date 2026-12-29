package migration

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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Control frames are small JSON lines. Binary payloads are length delimited.
// The controller streams between workers and never spools application state.
func readLine(in *bufio.Reader) ([]byte, error) {
	p, err := in.ReadSlice('\n')
	if err != nil {
		return nil, err
	}
	if len(p) > maxMessage {
		return nil, errors.New("oversized control frame")
	}
	return p, nil
}

func line(in *bufio.Reader, value any) error {
	p, err := readLine(in)
	if err != nil {
		return err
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
	DeflatedBytes int64  `json:"deflatedBytes,omitempty"`
	File          string `json:"file,omitempty"`
	Offset        int64  `json:"offset,omitempty"`
	Length        int64  `json:"length,omitempty"`
	End           bool   `json:"end,omitempty"`
	Root          string `json:"root,omitempty"`
}

// Up to a million disk headers per volume share these two wire forms.
// Recognize only canonical positive decimal offsets. For everything else
// (including the first block), keep the normal strict JSON decoder.
func diskHeader(raw []byte) (packet, bool) {
	rest, ok := bytes.CutPrefix(raw, []byte(`{"offset":`))
	if !ok {
		return packet{}, false
	}
	number, tail, ok := bytes.Cut(rest, []byte(","))
	if !ok || len(number) == 0 || len(number) > 19 || number[0] == '0' {
		return packet{}, false
	}
	offset, err := strconv.ParseUint(string(number), 10, 63)
	if err != nil {
		return packet{}, false
	}
	switch string(tail) {
	case `"length":65536}` + "\n":
		return packet{Offset: int64(offset), Length: 65536}, true
	case `"length":1048576}` + "\n":
		return packet{Offset: int64(offset), Length: 1048576}, true
	}
	return packet{}, false
}

// A canonical header may be forwarded directly before the next read.
func readPacket(in *bufio.Reader) (packet, []byte, error) {
	raw, err := readLine(in)
	if err != nil {
		return packet{}, nil, err
	}
	if p, ok := diskHeader(raw); ok {
		return p, raw, nil
	}
	var p packet
	err = strict(raw, &p)
	return p, nil, err
}

type stats struct {
	saved                     int64
	floorMS                   int64
	ReadbackBytes, ReadbackMS int64
	members                   map[string]memberStats
	Payload, Elapsed          time.Duration
	Bytes                     int64 `json:"bytes"`
	Files                     int   `json:"records"`
}

// CRIU emits many small metadata files alongside large page images. Share
// one bounded buffer per direction, without reading into the next frame.
func copyImage(dst io.Writer, src io.Reader, size int64, buf []byte) ([32]byte, error) {
	var sum [32]byte
	h := sha256.New()
	n, err := io.CopyBuffer(io.MultiWriter(dst, h), io.LimitReader(src, size), buf)
	if err != nil {
		return sum, err
	}
	if n != size {
		return sum, io.ErrUnexpectedEOF
	}
	h.Sum(sum[:0])
	return sum, nil
}

func sendFile(out io.Writer, p packet, reader io.Reader, buf []byte) error {
	if err := writeLine(out, p); err != nil {
		return err
	}
	sum, err := copyImage(out, reader, p.Length, buf)
	if err != nil {
		return err
	}
	_, err = out.Write(sum[:])
	return err
}

func receiveFile(in io.Reader, w io.Writer, n int64, buf []byte) error {
	sum, err := copyImage(w, in, n, buf)
	if err != nil {
		return err
	}
	return checkImageSum(in, sum)
}

func checkImageSum(in io.Reader, sum [32]byte) error {
	var digest [32]byte
	if _, err := io.ReadFull(in, digest[:]); err != nil {
		return err
	}
	if digest != sum {
		return errors.New("transfer checksum mismatch")
	}
	return nil
}

func relay(in *bufio.Reader, out io.Writer, limit int64) (stats, error) {
	return relayStream(in, out, limit, false)
}

func relayStream(in *bufio.Reader, out io.Writer, limit int64, compressed bool) (stats, error) {
	var s stats
	// Tracked disks have up to a million 64 KiB frames. Reuse one buffer
	// and forward each payload and its checksum with a single write.
	const capacity = eraBlockBytes + sha256.Size
	var buf []byte
	for {
		p, raw, err := readPacket(in)
		if err != nil {
			return s, err
		}
		if p.Length < 0 || p.Length > limit-s.Bytes || s.Files > (65536*mib)/eraBlockBytes {
			return s, errors.New("invalid stream length")
		}
		payload, err := p.payloadSize(compressed)
		if err != nil {
			return s, err
		}
		if raw != nil {
			if n, err := out.Write(raw); err != nil {
				return s, err
			} else if n != len(raw) {
				return s, io.ErrShortWrite
			}
		} else if err := writeLine(out, p); err != nil {
			return s, err
		}
		if p.End {
			return s, nil
		}
		t := time.Now()
		size := payload + sha256.Size
		if size <= capacity {
			if buf == nil {
				buf = make([]byte, capacity)
			}
			if _, err := io.ReadFull(in, buf[:size]); err != nil {
				return s, err
			}
			if n, err := out.Write(buf[:size]); err != nil {
				return s, err
			} else if int64(n) != size {
				return s, io.ErrShortWrite
			}
		} else if _, err := io.CopyN(out, in, size); err != nil {
			return s, err
		}
		s.Payload += time.Since(t)
		s.Bytes += p.Length
		s.saved += p.Length - payload
		s.Files++
	}
}

var fileName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,199}$`)

func sendImages(dir string, out io.Writer) error {
	return writeImages(dir, out, false)
}

func writeImages(dir string, out io.Writer, compressed bool) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	buf := make([]byte, 32<<10)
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
		p := packet{File: n, Length: info.Size()}
		if compressed && p.Length >= minDeflateImage && p.Length <= maxDeflateImage {
			err = sendCompressed(out, p, f, buf)
		} else {
			err = sendFile(out, p, f, buf)
		}
		f.Close()
		if err != nil {
			return err
		}
	}
	return writeLine(out, packet{End: true})
}
func recvImages(dir string, in *bufio.Reader, limit int64) error {
	return readImages(dir, in, limit, false)
}

func readImages(dir string, in *bufio.Reader, limit int64, compressed bool) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	buf := make([]byte, 32<<10)
	hasInventory := false
	for n := 0; n < 100000; n++ {
		var p packet
		if err := line(in, &p); err != nil {
			return err
		}
		if _, err := p.payloadSize(compressed); err != nil {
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
		if p.DeflatedBytes != 0 {
			err = receiveCompressed(in, f, p, buf)
		} else {
			err = receiveFile(in, f, p.Length, buf)
		}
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
	skipReadback  bool
	readbackBytes int64
	readbackTime  time.Duration
	baselineRate  int64
	path          string
	size          int64
	zero          [32]byte
	sums          [][32]byte
	groups        [][32]byte
	manifest      string
	refresh       []bool
	tracked       bool
	baseline      [][32]byte
	selective     bool
	dirty         blockMap
	verified      os.FileInfo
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
		d.zero = sha256.Sum256(make([]byte, d.blockSize()))
		d.sums = make([][32]byte, d.size/d.blockSize())
		for i := range d.sums {
			d.sums[i] = d.zero
		}
	}
	return f, nil
}

// Protocol 3 groups the ordered block digests into fixed groups. Every
// manifest still commits to every block. An incremental pass only rehashes
// groups touched since the last pass, and the small ordered group index.
const groupWidth = 256

func (d *diskCopy) recordBlock(i int, sum [32]byte) {
	d.manifest = ""
	d.sums[i] = sum
	if d.refresh != nil {
		d.refresh[i/groupWidth] = true
	}
}

func (d *diskCopy) root() string {
	// Only recordBlock changes the digest list after initialization.
	// A scan can revisit many dirty blocks without changing any of them.
	if d.manifest != "" {
		return d.manifest
	}
	initial := d.groups == nil
	if initial {
		count := (len(d.sums) + groupWidth - 1) / groupWidth
		d.groups = make([][32]byte, count)
		d.refresh = make([]bool, count)
	}
	h := sha256.New()
	var buf [groupWidth * sha256.Size]byte
	for group := range d.groups {
		if initial || d.refresh[group] {
			start := group * groupWidth
			n := 0
			for _, sum := range d.sums[start:min(start+groupWidth, len(d.sums))] {
				n += copy(buf[n:], sum[:])
			}
			d.groups[group] = sha256.Sum256(buf[:n])
			d.refresh[group] = false
		}
		h.Write(d.groups[group][:])
	}
	d.manifest = fmt.Sprintf("%x", h.Sum(nil))
	return d.manifest
}

// One byte per block (0 or 1) lets IndexByte skip long clean spans.
type blockMap []byte

func (m blockMap) next(offset int) int {
	if m == nil || m[offset] == 1 {
		return offset
	}
	if skip := bytes.IndexByte(m[offset:], 1); skip >= 0 {
		return offset + skip
	}
	return len(m)
}

// Linux guarantees that holes read as zero. Only skip whole holes that
// already have the zero digest. In particular, if a block was sent but is
// missing on disk we still read it. Verify mode must also audit a block
// cleared since the baseline, even if a live pass already sent the zeroes.
func (d *diskCopy) sparseBlocks(f *os.File) blockMap {
	if runtime.GOOS != "linux" {
		return nil
	}
	const seekData, seekHole = 3, 4
	block := d.blockSize()
	selected := make(blockMap, len(d.sums))
	for off := int64(0); off < d.size; {
		start, err := syscall.Seek(int(f.Fd()), off, seekData)
		if errors.Is(err, syscall.ENXIO) {
			break
		}
		if err != nil || start < off || start >= d.size {
			return nil
		}
		end, err := syscall.Seek(int(f.Fd()), start, seekHole)
		if err != nil || end <= start || end > d.size {
			return nil
		}
		if start == 0 && end == d.size {
			return nil // Dense file or filesystem reporting all bytes as data.
		}
		for i := start / block; i < (end+block-1)/block; i++ {
			selected[i] = 1
		}
		off = end
	}
	for i, sum := range d.sums {
		if sum != d.zero || d.baseline != nil && d.baseline[i] != d.zero {
			selected[i] = 1
		}
	}
	return selected
}

func (d *diskCopy) scanBlocks(f *os.File, selected blockMap, visit func(int, []byte, [32]byte) error) error {
	if selected != nil && len(selected) != len(d.sums) {
		return errors.New("wrong dirty bitmap size")
	}
	// Issue contiguous reads so the filesystem can use sequential read-ahead.
	// Preserve per-block checksums and wire ordering. Bound the read-ahead to
	// one window and join it on every error before closing the file.
	size := int(d.blockSize())
	width := min(len(d.sums), 4*mib/size)
	if width == 0 {
		return nil
	}
	type window struct {
		data    []byte
		indices []int
		sums    [][32]byte
		hashes  sync.WaitGroup
		err     error
	}
	newWindow := func() *window {
		return &window{indices: make([]int, 0, width)}
	}
	offset := 0
	fill := func(w, previous *window) {
		w.indices = w.indices[:0]
		for offset < len(d.sums) && len(w.indices) < width {
			offset = selected.next(offset)
			if offset == len(d.sums) {
				break
			}
			w.indices = append(w.indices, offset)
			offset++
		}
		count := len(w.indices)
		if count == 0 {
			return
		}
		// Only the last window can be short. Allocate on first use so a
		// small dirty set never needs two full 4 MiB buffers.
		if w.data == nil {
			w.data = make([]byte, size*count)
			w.sums = make([][32]byte, count)
		}
		for i := 0; i < count; {
			end := i + 1
			for end < count && w.indices[end] == w.indices[end-1]+1 {
				end++
			}
			_, w.err = f.ReadAt(w.data[i*size:end*size], int64(w.indices[i])*int64(size))
			if w.err != nil {
				return
			}
			i = end
		}
		// Read ahead during the previous window's checksums, but allow
		// only one window to use the hash workers at a time.
		if previous != nil {
			previous.hashes.Wait()
		}
		if count == 1 {
			w.sums[0] = sha256.Sum256(w.data[:size])
			return
		}
		workers := min(count, 4, runtime.GOMAXPROCS(0))
		for worker := range workers {
			w.hashes.Go(func() {
				for i := worker; i < count; i += workers {
					w.sums[i] = sha256.Sum256(w.data[i*size : (i+1)*size])
				}
			})
		}
	}
	current, next := newWindow(), newWindow()
	fill(current, nil)
	for len(current.indices) > 0 {
		if current.err != nil {
			return current.err
		}
		var read sync.WaitGroup
		if offset < len(d.sums) {
			read.Go(func() { fill(next, current) })
		} else {
			next.indices = next.indices[:0]
		}
		current.hashes.Wait()
		for i, index := range current.indices {
			if err := visit(index, current.data[i*size:(i+1)*size], current.sums[i]); err != nil {
				read.Wait()
				next.hashes.Wait()
				return err
			}
		}
		read.Wait()
		current, next = next, current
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
	first := d.sums == nil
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
	var selected blockMap
	if !first && d.selective {
		selected = d.dirty
	} else {
		selected = d.sparseBlocks(f)
	}
	err = d.scanBlocks(f, selected, func(i int, data []byte, sum [32]byte) error {
		// In verify mode, compare the entire offline disk to the tracker.
		// Live passes can legitimately race writes after the metadata snapshot.
		changed := d.sums[i] != sum || d.baseline != nil && d.baseline[i] != sum
		if final && changed && d.dirty != nil && (len(d.dirty) != len(d.sums) || d.dirty[i] == 0) {
			return fmt.Errorf("change tracking missed block %d", i)
		}
		// Verify mode scans everything. Advance the shadow copy only on
		// blocks a selective scan would have visited. An unreported live
		// change therefore remains visible to the final offline audit.
		if !final && d.baseline != nil && len(d.dirty) == len(d.sums) && d.dirty[i] != 0 {
			d.baseline[i] = sum
		}
		if d.sums[i] == sum {
			return nil
		}
		if pace.rate != 0 {
			time.Sleep(pace.delay(time.Now(), int64(len(data))))
		}
		d.recordBlock(i, sum)
		if err := writeLine(out, packet{Offset: int64(i) * d.blockSize(), Length: d.blockSize()}); err != nil {
			return err
		}
		if _, err := out.Write(data); err != nil {
			return err
		}
		_, err := out.Write(d.sums[i][:])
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
	return d.receiveOn(final, in, nil)
}

func (d *diskCopy) receiveOn(final bool, in *bufio.Reader, device *os.File) error {
	d.readbackBytes, d.readbackTime = 0, 0
	incremental := d.sums != nil
	raw, err := d.begin(final, os.O_RDWR)
	if err != nil {
		return err
	}
	defer raw.Close()
	if (d.selective || d.skipReadback) && incremental {
		st, err := raw.Stat()
		if err != nil || d.verified == nil || !os.SameFile(d.verified, st) || !d.verified.ModTime().Equal(st.ModTime()) {
			return errors.New("staged disk changed outside the receiver")
		}
	}
	f := raw
	if device != nil {
		if !incremental || !d.selective {
			return errors.New("unexpected mapped disk pass")
		}
		f = device
	}
	// During an incremental pass the private destination is unmounted. Read
	// the old blocks in parallel with the source scan. A block that races a
	// write is never trusted: re-read every touched block after fsync.
	var observed [][32]byte
	var touched []uint32 // At most 1,048,576 blocks per image.
	var scanErr error
	var scan sync.WaitGroup
	if incremental && !d.selective && !d.skipReadback {
		start := time.Now()
		// Snapshot holes before incoming writes change the file or d.sums.
		// Only confirmed zero holes retain their old digest. Any writes into
		// those holes are covered by the post-sync reread below.
		selected := d.sparseBlocks(f)
		observed = make([][32]byte, len(d.sums))
		if selected != nil {
			copy(observed, d.sums)
		}
		scan.Go(func() {
			scanErr = d.scanBlocks(f, selected, func(i int, _ []byte, sum [32]byte) error {
				d.readbackBytes += d.blockSize()
				observed[i] = sum
				return nil
			})
			d.readbackTime = time.Since(start)
		})
		defer scan.Wait()
	}
	// Validate the entire block before it can reach the file or mapped
	// device. The same buffer serves every frame and any post-write reads.
	block := d.blockSize()
	var frame, buf []byte
	next := int64(0)
	for {
		p, _, err := readPacket(in)
		if err != nil {
			return err
		}
		if p.DeflatedBytes != 0 {
			return errors.New("unexpected compressed disk frame")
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
		if frame == nil {
			frame = make([]byte, block+sha256.Size)
			buf = frame[:block]
		}
		if _, err := io.ReadFull(in, frame); err != nil {
			return err
		}
		digest := sha256.Sum256(buf)
		if !bytes.Equal(digest[:], frame[block:]) {
			return errors.New("transfer checksum mismatch")
		}
		if _, err := f.WriteAt(buf, p.Offset); err != nil {
			return err
		}
		d.recordBlock(int(p.Offset/d.blockSize()), digest)
		if incremental && !d.skipReadback {
			touched = append(touched, uint32(p.Offset/block))
		}
		next = p.Offset + d.blockSize()
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if device != nil {
		if err := raw.Sync(); err != nil {
			return err
		}
	}
	d.verified, err = raw.Stat()
	if err != nil {
		return err
	}
	// Both modes verify every received block and the manifest, fsync
	// the destination and retain its identity for the next round. Stream
	// mode trusts successful writes without a second local read.
	if d.skipReadback {
		return nil
	}
	scan.Wait()
	start := time.Now()
	defer func() { d.readbackTime += time.Since(start) }()
	if !incremental {
		return d.scanBlocks(f, d.sparseBlocks(f), func(i int, _ []byte, sum [32]byte) error {
			d.readbackBytes += d.blockSize()
			if sum != d.sums[i] {
				return fmt.Errorf("staged disk mismatch at block %d", i)
			}
			return nil
		})
	}
	if scanErr != nil {
		return scanErr
	}
	if len(touched) > 0 {
		if err := d.rereadBlocks(f, buf, touched, observed); err != nil {
			return err
		}
		d.readbackBytes += int64(len(touched)) * block
	}
	for i, sum := range observed {
		if sum != d.sums[i] {
			return fmt.Errorf("staged disk mismatch at block %d", i)
		}
	}
	return nil
}

// Reread disjoint ranges after synchronization. The stream enforces strictly
// increasing offsets, so each worker owns its observed entries. Give each
// additional worker at least 1 MiB of work and reuse the frame for worker 0.
func (d *diskCopy) rereadBlocks(f *os.File, buf []byte, touched []uint32, observed [][32]byte) error {
	block := d.blockSize()
	workers := min(4, runtime.GOMAXPROCS(0), max(1, len(touched)/(mib/int(block))))
	return parallel(workers, func(worker int) error {
		scratch := buf
		if worker != 0 {
			scratch = make([]byte, block)
		}
		start := worker * len(touched) / workers
		end := (worker + 1) * len(touched) / workers
		for _, i := range touched[start:end] {
			if _, err := f.ReadAt(scratch, int64(i)*block); err != nil {
				return err
			}
			sum := sha256.Sum256(scratch)
			if sum != d.sums[i] {
				return fmt.Errorf("staged disk mismatch at block %d", i)
			}
			if observed != nil {
				observed[i] = sum
			}
		}
		return nil
	})
}
