//go:build cmotion_pair

package main

import (
	"bytes"
	"compress/flate"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"io"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

// Keep the authenticated manifest and the usual block and file readback
// checks. Only the final layer on the pair can use binary block bodies.
// The receiver reconstructs keys from their contents. The normal install
// path still rejects unreferenced, missing or repeated parent blocks.
const packedManifest = 2 << 20
const packedLimit = native.MaxImage + packedManifest + 1<<20

func sendPacked(out io.Writer, m native.Message) error {
	if m.Image == nil || m.Bytes <= 0 || m.Bytes > native.MaxImage+1024 {
		return errChain
	}
	blocks := m.Image.Blocks
	m.Image = &native.Image{Files: m.Image.Files}
	manifest, err := json.Marshal(m)
	if err != nil || len(manifest) > packedManifest {
		return errChain
	}
	var buf bytes.Buffer
	level := flate.BestSpeed
	if strings.HasPrefix(m.Op, "primed-") {
		level = flate.NoCompression
		// A stored frame retains each byte. Avoid copying every prefix
		// of the frame again as the buffer doubles during the hold.
		if len(blocks) > 8192 {
			return errChain
		}
		body := 4 + len(manifest) + 2*len(blocks) + int(m.Bytes)
		buf.Grow(body + 5*(2+body/65535))
	}
	z, err := flate.NewWriter(&buf, level)
	if err != nil {
		return err
	}
	if err = binary.Write(z, binary.BigEndian, uint32(len(manifest))); err != nil {
		return err
	}
	if _, err = z.Write(manifest); err != nil {
		return err
	}
	total := int64(len(m.Descriptors))
	for _, block := range blocks {
		total += int64(len(block))
		if len(block) == 0 || len(block) > native.BlockSize || total > m.Bytes {
			return errChain
		}
		if err = binary.Write(z, binary.BigEndian, uint16(len(block))); err != nil {
			return err
		}
		if _, err = z.Write(block); err != nil {
			return err
		}
	}
	if err = z.Close(); err != nil || total != m.Bytes || buf.Len() > packedLimit {
		return errChain
	}
	if err = binary.Write(out, binary.BigEndian, uint32(buf.Len())); err != nil {
		return err
	}
	sum := sha256.Sum256(buf.Bytes())
	if n, err := out.Write(sum[:]); err != nil || n != len(sum) {
		return errChain
	}
	_, err = buf.WriteTo(out)
	return err
}

func receivePacked(in io.Reader) (m native.Message, err error) {
	var length uint32
	if err = binary.Read(in, binary.BigEndian, &length); err != nil || length == 0 || length > packedLimit {
		return m, errChain
	}
	var want [sha256.Size]byte
	if _, err = io.ReadFull(in, want[:]); err != nil {
		return m, err
	}
	frame := make([]byte, length)
	// Hash while the previous worker is still sending. Keep the whole
	// frame private until its length and checksum have both passed.
	hasher := sha256.New()
	if _, err = io.ReadFull(io.TeeReader(in, hasher), frame); err != nil {
		return m, err
	}
	if !bytes.Equal(hasher.Sum(nil), want[:]) {
		return m, errChain
	}
	buf := bytes.NewReader(frame)
	r := flate.NewReader(buf)
	defer r.Close()
	if err = binary.Read(r, binary.BigEndian, &length); err != nil || length == 0 || length > packedManifest {
		return m, errChain
	}
	manifest := make([]byte, length)
	if _, err = io.ReadFull(r, manifest); err != nil {
		return m, err
	}
	if json.Unmarshal(manifest, &m) != nil || m.Image == nil || m.Image.Blocks != nil || len(m.Image.Files) > 512 ||
		m.Bytes <= 0 || m.Bytes > native.MaxImage+1024 || len(m.Descriptors) > 1024 {
		return m, errChain
	}
	left := m.Bytes - int64(len(m.Descriptors))
	if left <= 0 || left > native.MaxImage {
		return m, errChain
	}
	m.Image.Blocks = make(map[string][]byte)
	payload := make([]byte, left)
	for len(payload) > 0 {
		var size uint16
		if err = binary.Read(r, binary.BigEndian, &size); err != nil || size == 0 || size > native.BlockSize || int(size) > len(payload) || len(m.Image.Blocks) >= 8192 {
			return m, errChain
		}
		part := payload[:size:size]
		if _, err = io.ReadFull(r, part); err != nil {
			return m, err
		}
		key := native.Hash(part)
		if m.Image.Blocks[key] != nil {
			return m, errChain
		}
		m.Image.Blocks[key] = part
		payload = payload[size:]
	}
	var tail [1]byte
	if _, err = io.ReadFull(r, tail[:]); err != io.EOF || buf.Len() != 0 {
		return m, errChain
	}
	return m, nil
}
