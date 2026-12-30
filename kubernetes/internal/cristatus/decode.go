package cristatus

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
)

var ErrReceipt = errors.New("invalid, incomplete or ambiguous CRI receipt")

// UnmarshalJSON requires every observation, including zero attempts and
// the explicitly empty default handler. Also reject null, duplicate and
// case-folded keys, which can otherwise look like valid zero values.
func (r *Receipt) UnmarshalJSON(data []byte) error {
	var out Receipt
	fields := map[string]any{
		"uid": &out.UID, "name": &out.Name, "namespace": &out.Namespace,
		"container": &out.Container, "id": &out.ID, "pid": &out.PID,
		"attempt": &out.Attempt, "image": &out.Image, "sandbox": &out.Sandbox,
		"sandboxAttempt": &out.SandboxAttempt, "ip": &out.IP, "handler": &out.Handler,
		"runtimeVersion": &out.RuntimeVersion, "runtimeType": &out.RuntimeType,
		"cpuNs": &out.CPUNs, "memoryBytes": &out.MemoryBytes,
	}
	var stamp string
	fields["startedAt"] = &stamp
	fields["oci"] = &out.OCI
	d := json.NewDecoder(bytes.NewReader(data))
	first, err := d.Token()
	if err != nil || first != json.Delim('{') {
		return ErrReceipt
	}
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		dst := fields[name]
		if err != nil || !ok || dst == nil {
			return ErrReceipt
		}
		delete(fields, name)
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil || bytes.Equal(raw, []byte("null")) || json.Unmarshal(raw, dst) != nil {
			return ErrReceipt
		}
	}
	if _, absent := fields["oci"]; !absent && out.OCI.ObservedAtMS == 0 {
		return ErrReceipt
	}
	delete(fields, "oci")
	end, err := d.Token()
	stampNS, parseErr := strconv.ParseInt(stamp, 10, 64)
	out.StartedAt = stampNS
	if err != nil || parseErr != nil || end != json.Delim('}') || len(fields) != 0 || strconv.FormatInt(out.StartedAt, 10) != stamp || !out.Valid() {
		return ErrReceipt
	}
	*r = out
	return nil
}

// Read accepts a sequence of JSON objects such as newline-delimited client
// output. Bound input size and item count, and never echo untrusted fields.
func Read(src io.Reader) ([]Receipt, error) {
	const limit = 8 << 20
	input := &io.LimitedReader{R: src, N: limit + 1}
	var rows []Receipt
	d := json.NewDecoder(input)
	for {
		var r Receipt
		err := d.Decode(&r)
		if err == io.EOF && len(rows) > 0 && input.N > 0 {
			return rows, nil
		}
		if err != nil || len(rows) >= 4096 || input.N == 0 {
			return nil, ErrReceipt
		}
		rows = append(rows, r)
	}
}
