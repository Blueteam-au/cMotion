// Package native is the isolated single-process Kubernetes lab protocol.
package native

import (
	"bytes"
	"compress/flate"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"iter"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

type Witness struct {
	Persistent bool
	ID         string
	Count      uint64
	Digest     string
	FD         int
	Offset     int64
}

func (w Witness) Valid() bool {
	id, e := hex.DecodeString(w.ID)
	d, f := hex.DecodeString(w.Digest)
	stride := int64(1)
	if w.Persistent {
		stride = 65
	}
	return w.Count < 1<<40 && e == nil && f == nil && len(id) == 32 && len(d) == 32 && w.FD >= 3 && w.Offset == int64(w.Count)*stride && w.Offset >= 0
}
func Nonce() string {
	var b [32]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
func Hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type Route struct{ UID, Address, Key string }
type Disk struct {
	Size   int
	Digest string
	Data   []byte
}
type Message struct {
	ImageDigest        string `json:",omitempty"`
	Descriptors        []byte `json:",omitempty"` // runc stdio metadata for full OCI checkpoints
	Database           []byte
	DatabaseDigest     string
	Disk               Disk
	Op, UID, Tx, Error string
	Route              Route
	State              Witness
	Stopped, Ready     bool
	Build              string
	Image              *Image
	Bytes              int64
}

const maxFrame = 56 << 20

func Send(w io.Writer, m Message) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(b) > maxFrame {
		return errors.New("frame exceeds lab limit")
	}
	var flag uint32
	if len(b) >= 64<<10 {
		var buf bytes.Buffer
		z, err := flate.NewWriter(&buf, flate.BestSpeed)
		if err != nil {
			return err
		}
		if _, err = z.Write(b); err != nil {
			return err
		}
		if err = z.Close(); err != nil {
			return err
		}
		if buf.Len() < len(b)*7/8 {
			b = buf.Bytes()
			flag = 1 << 31
		}
	}
	if err = binary.Write(w, binary.BigEndian, flag|uint32(len(b))); err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}
func Receive(r io.Reader) (m Message, err error) {
	var n uint32
	if err = binary.Read(r, binary.BigEndian, &n); err != nil {
		return
	}
	compressed := n>>31 != 0
	n &^= 1 << 31
	if n > maxFrame {
		return m, errors.New("oversized frame")
	}
	b := make([]byte, n)
	if _, err = io.ReadFull(r, b); err != nil {
		return
	}
	if compressed {
		src := bytes.NewReader(b)
		z := flate.NewReader(src)
		b, err = io.ReadAll(io.LimitReader(z, maxFrame+1))
		if closeErr := z.Close(); err != nil || closeErr != nil || src.Len() != 0 || len(b) > maxFrame {
			return m, errors.New("invalid compressed frame")
		}
	}
	err = json.Unmarshal(b, &m)
	return
}

// Each layer describes a full CRIU image. Only blocks absent from the
// receiver's previous verified layer need to cross the API connection.
type File struct {
	Name, Digest string
	Parts        []string
}
type Image struct {
	Files  []File
	Blocks map[string][]byte
}

const BlockSize = 16384

// The initial, memory-only page stream can be larger than the stopped
// checkpoint. Its JSON including base64 plus 4 KiB block references must
// still fit the fixed 56 MiB frame. No disk or final image gets this limit.
const (
	MaxImage        = 24 << 20
	MaxInitialPages = 64 << 20
	// MaxBulkPages applies only to a dedicated first-pass stream on the
	// disposable worker pair. Message and Image limits remain unchanged.
	MaxBulkPages = 1536 << 20
	// MaxVerityPages is reserved for the 2 GiB Redis experiment. Both
	// sides require fs-verity, including subsequent ancestry checks.
	MaxVerityPages = 3072 << 20
)

var imageName = regexp.MustCompile(`^[a-zA-Z0-9_.-]+\.img$`)

// Blocks splits an immutable capture into independently verifiable pieces.
// Checkpoint images and mutable local volumes use the same block boundaries.
func Blocks(data []byte) iter.Seq2[string, []byte] { return chunks(data, BlockSize) }

func chunks(data []byte, size int) iter.Seq2[string, []byte] {
	return func(yield func(string, []byte) bool) {
		for len(data) > 0 {
			n := min(size, len(data))
			part := data[:n:n]
			if !yield(Hash(part), part) {
				return
			}
			data = data[n:]
		}
	}
}

func Capture(dir string, previous map[string][]byte) (*Image, map[string][]byte, int64, error) {
	return capture(dir, previous, false, false, MaxImage)
}

// CapturePages keeps independently moving 4 KiB CRIU pages reusable when
// a preceding page disappears or changes. It does not enable dirty tracking.
func CapturePages(dir string, previous map[string][]byte) (*Image, map[string][]byte, int64, error) {
	return capture(dir, previous, true, false, MaxImage)
}

// Index needs only the verified block keys and their contents, not a
// second full-file manifest or a copy of the outgoing image.
func Index(dir string, pages bool) (map[string][]byte, error) {
	_, blocks, _, err := capture(dir, nil, pages, true, MaxImage)
	return blocks, err
}

// CaptureInitialPages is restricted to the three CRIU memory pre-dump
// files. The sender cannot supply a previous layer for the first round.
func CaptureInitialPages(dir string, previous map[string][]byte) (*Image, map[string][]byte, int64, error) {
	if previous != nil {
		return nil, nil, 0, errors.New("unexpected parent of first pre-dump")
	}
	return capture(dir, nil, true, false, MaxInitialPages)
}

func IndexInitialPages(dir string) (map[string][]byte, error) {
	_, blocks, _, err := capture(dir, nil, true, true, MaxInitialPages)
	return blocks, err
}

// Overlap the file checksum with the independent block checks. The
// bytes are private and read-only until both calculations have joined.
func digestWithBlocks(data []byte, blocks func()) string {
	if len(data) < 1<<20 {
		blocks()
		return Hash(data)
	}
	var wg sync.WaitGroup
	var digest string
	wg.Go(func() { digest = Hash(data) })
	blocks()
	wg.Wait()
	return digest
}

func capture(dir string, previous map[string][]byte, pages, indexOnly bool, limit int64) (*Image, map[string][]byte, int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, 0, err
	}
	if limit == MaxInitialPages && (len(entries) != 3 || entries[0].Name() != "inventory.img" ||
		entries[1].Name() != "pagemap-1.img" || entries[2].Name() != "pages-1.img") {
		return nil, nil, 0, errors.New("unexpected first pre-dump files")
	}
	im := &Image{Blocks: map[string][]byte{}}
	next := map[string][]byte{}
	var total, sent int64
	for _, e := range entries {
		if !imageName.MatchString(e.Name()) {
			continue
		}
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() || info.Size() > limit-total {
			return nil, nil, 0, errors.New("invalid or oversized CRIU file")
		}
		total += info.Size()
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, nil, 0, err
		}
		size := BlockSize
		if pages && strings.HasPrefix(e.Name(), "pages-") {
			size = 4096
		}
		if indexOnly {
			for h, part := range chunks(b, size) {
				next[h] = part
			}
			continue
		}
		f := File{Name: e.Name()}
		f.Digest = digestWithBlocks(b, func() {
			for h, part := range chunks(b, size) {
				f.Parts = append(f.Parts, h)
				if previous[h] == nil && next[h] == nil {
					im.Blocks[h] = part
					sent += int64(len(part))
				}
				next[h] = part
			}
		})
		im.Files = append(im.Files, f)
	}
	return im, next, sent, nil
}

func (im *Image) Install(dir string, previous map[string][]byte) (map[string][]byte, error) {
	return im.install(dir, previous, false, MaxImage)
}

// InstallPreDump accepts only the three memory images observed for one
// process in a private PID namespace. It cannot install a restorable tree.
// Full checkpoint consumers always require pstree.img through Install.
func (im *Image) InstallPreDump(dir string, previous map[string][]byte) (map[string][]byte, error) {
	return im.installMemory(dir, previous, MaxImage)
}

func (im *Image) InstallInitialPages(dir string, previous map[string][]byte) (map[string][]byte, error) {
	if previous != nil {
		return nil, errors.New("unexpected parent of first pre-dump")
	}
	return im.installMemory(dir, nil, MaxInitialPages)
}

func (im *Image) installMemory(dir string, previous map[string][]byte, limit int) (map[string][]byte, error) {
	if im == nil || len(im.Files) != 3 {
		return nil, errors.New("expected a single-process CRIU pre-dump")
	}
	for _, f := range im.Files {
		switch f.Name {
		case "inventory.img", "pages-1.img", "pagemap-1.img":
		default:
			return nil, errors.New("unexpected memory image")
		}
	}
	return im.install(dir, previous, true, limit)
}

func (im *Image) install(dir string, previous map[string][]byte, memoryOnly bool, limit int) (map[string][]byte, error) {
	if im == nil || len(im.Files) > 512 {
		return nil, errors.New("invalid image")
	}
	next := map[string][]byte{}
	seen := map[string]bool{}
	total := 0
	for _, f := range im.Files {
		if seen[f.Name] || !imageName.MatchString(f.Name) {
			return nil, errors.New("invalid CRIU filename")
		}
		seen[f.Name] = true
		// Allocate for the verified lengths once. Repeated growth copies
		// multi-megabyte page files several times while traffic is held.
		length := 0
		for _, key := range f.Parts {
			part := im.Blocks[key]
			if part == nil {
				part = previous[key]
			}
			if len(part) == 0 || len(part) > BlockSize || len(part) > limit-total-length {
				return nil, errors.New("invalid CRIU block length")
			}
			length += len(part)
			next[key] = part
		}
		total += length
		data := make([]byte, 0, length)
		for _, key := range f.Parts {
			data = append(data, next[key]...)
		}
		valid := true
		sum := digestWithBlocks(data, func() {
			for _, h := range f.Parts {
				if Hash(next[h]) != h {
					valid = false
					return
				}
			}
		})
		if !valid {
			return nil, errors.New("invalid CRIU block")
		}
		if sum != f.Digest {
			return nil, errors.New("invalid CRIU file digest")
		}
		path := filepath.Join(dir, f.Name)
		if err := os.WriteFile(path, data, 0600); err != nil {
			return nil, err
		}
		if !verifyFile(path, data, f.Digest) {
			return nil, errors.New("checkpoint readback failed")
		}
	}
	if !seen["inventory.img"] || !memoryOnly && !seen["pstree.img"] {
		return nil, errors.New("incomplete checkpoint")
	}
	return next, nil
}

// Reuse the private assembly buffer. Retain an independent open and
// full SHA-256 readback, and reject both short files and trailing bytes.
func verifyFile(path string, buf []byte, digest string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	if _, err := io.ReadFull(f, buf); err != nil {
		return false
	}
	var extra [1]byte
	if n, err := f.Read(extra[:]); n != 0 || err != io.EOF {
		return false
	}
	return Hash(buf) == digest
}
