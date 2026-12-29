package migration

import (
	"bufio"
	"bytes"
	"compress/flate"
	"errors"
	"io"
)

// Only small negotiated memory images are eligible. Bound scratch space independently
// of workload size and keep large page files on the streaming path.
const (
	minDeflateImage = 64 << 10
	maxDeflateImage = 8 * mib
)

// Length always describes restored bytes. Charge that size against the
// workload limit even when a negotiated transfer sends a smaller payload.
func (p packet) payloadSize(allow bool) (int64, error) {
	if p.DeflatedBytes == 0 {
		return p.Length, nil
	}
	if !allow || p.End || p.Offset != 0 || p.Root != "" || !fileName.MatchString(p.File) ||
		p.File == "parent" || p.Length < minDeflateImage || p.Length > maxDeflateImage ||
		p.DeflatedBytes < 1 || p.DeflatedBytes > p.Length-p.Length/8 {
		return 0, errors.New("invalid compressed image record")
	}
	return p.DeflatedBytes, nil
}

// Compress and hash the original in one pass. Use a normal record if
// DEFLATE cannot save at least one eighth of the file.
func sendCompressed(out io.Writer, p packet, f io.ReadSeeker, buf []byte) error {
	var payload bytes.Buffer
	encoder, err := flate.NewWriter(&payload, flate.BestSpeed)
	if err != nil {
		return err
	}
	sum, err := copyImage(encoder, f, p.Length, buf)
	if err := errors.Join(err, encoder.Close()); err != nil {
		return err
	}
	if int64(payload.Len()) > p.Length-p.Length/8 {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return sendFile(out, p, f, buf)
	}
	p.DeflatedBytes = int64(payload.Len())
	if err := writeLine(out, p); err != nil {
		return err
	}
	if _, err := payload.WriteTo(out); err != nil {
		return err
	}
	_, err = out.Write(sum[:])
	return err
}

func receiveCompressed(in io.Reader, out io.Writer, p packet, buf []byte) error {
	// The byte reader prevents DEFLATE from reading beyond its end even
	// within the frame. The outer limit protects the checksum and next file.
	frame := &io.LimitedReader{R: in, N: p.DeflatedBytes}
	body := bufio.NewReader(frame)
	decoder := flate.NewReader(body)
	sum, err := copyImage(out, decoder, p.Length, buf)
	if err == nil {
		var extra [1]byte
		if n, end := decoder.Read(extra[:]); n != 0 || end != io.EOF || body.Buffered() != 0 || frame.N != 0 {
			err = errors.New("compressed image length mismatch")
		}
	}
	if err := errors.Join(err, decoder.Close()); err != nil {
		return err
	}
	return checkImageSum(in, sum)
}
