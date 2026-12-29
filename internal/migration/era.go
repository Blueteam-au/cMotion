package migration

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Linux dm-era marks writes before they reach the origin. Complete
// prior filesystem writes before retiring any part of the dirty window.
// Keep the entire pre-snapshot era in the next window to cover races.
// Losing the epoch aborts the job. Every new transaction copies a full base.
const eraSectors = 128
const eraBlockBytes = eraSectors * 512

func trackingMode() string {
	switch os.Getenv("C4_MIGRATE_TRACKING") {
	case "era":
		return "era"
	case "verify":
		return "verify"
	default:
		return "full"
	}
}

func (n *node) dmName() string { return "c4m-" + filepath.Base(n.data) + "-" + n.owner.Generation }
func (n *node) device() string { return filepath.Join("/dev/mapper", n.dmName()) }
func (n *node) meta() string {
	return filepath.Join(filepath.Dir(n.slot), "tracking", n.dmName()+".meta")
}
func dm(args ...string) (string, error) { return run(10*time.Second, "dmsetup", args...) }
func (n *node) message(what string) error {
	_, err := dm("message", n.dmName(), "0", what)
	return err
}

var loopNumber = regexp.MustCompile(`^7:([0-9]+)$`)

func loopBacking(device, expected string) error {
	if !loopDevice.MatchString(device) {
		return errors.New("expected loop device")
	}
	root := filepath.Join("/sys/class/block", filepath.Base(device), "loop")
	for key, want := range map[string]string{"backing_file": expected, "offset": "0", "sizelimit": "0"} {
		b, err := os.ReadFile(filepath.Join(root, key))
		if err != nil || strings.TrimSpace(string(b)) != want {
			return errors.New("wrong loop backing file or extent")
		}
	}
	return nil
}
func (n *node) mapped() (bool, error) {
	if _, err := os.Stat(n.device()); os.IsNotExist(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	table, err := dm("table", n.dmName())
	if err != nil {
		return false, err
	}
	fields := strings.Fields(table)
	if len(fields) != 6 || fields[0] != "0" || fields[1] != strconv.FormatInt(n.w.diskBytes()/512, 10) || fields[2] != "era" || fields[5] != strconv.Itoa(eraSectors) {
		return false, errors.New("unexpected dm-era device table")
	}
	for i, path := range []string{n.meta(), n.image()} {
		matches := loopNumber.FindStringSubmatch(fields[3+i])
		if matches == nil {
			return false, errors.New("unexpected dm-era device")
		}
		if err = loopBacking("/dev/loop"+matches[1], path); err != nil {
			return false, err
		}
	}
	return true, nil
}

func runLoopUsers(path string) (string, error) {
	return run(5*time.Second, "losetup", "-j", path)
}

func attach(path string) (string, error) {
	inUse, err := runLoopUsers(path)
	if err != nil {
		return "", err
	}
	if inUse != "" {
		return "", errors.New("backing file already in use")
	}
	dev, err := run(5*time.Second, "losetup", "--find", "--show", path)
	if err != nil {
		return "", err
	}
	if err = loopBacking(dev, path); err != nil {
		return "", err
	}
	return dev, nil
}

// The metadata only serves this mount, never the authoritative data. Both
// loops autoclear when the verified dm mapping loses its last reference.
func (n *node) mapDisk() (err error) {
	if ok, err := n.mapped(); ok || err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(n.meta()), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(n.meta(), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	created := false
	defer func() {
		if !created {
			_ = os.Remove(n.meta())
		}
	}()
	if err = f.Truncate(32 * mib); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	meta, err := attach(n.meta())
	if err != nil {
		return err
	}
	defer func() { _, e := run(5*time.Second, "losetup", "-d", meta); err = errors.Join(err, e) }()
	data, err := attach(n.image())
	if err != nil {
		return err
	}
	defer func() { _, e := run(5*time.Second, "losetup", "-d", data); err = errors.Join(err, e) }()
	table := fmt.Sprintf("0 %d era %s %s %d", n.w.diskBytes()/512, meta, data, eraSectors)
	if _, err = dm("create", n.dmName(), "--table", table); err != nil {
		return err
	}
	created = true
	if ok, err := n.mapped(); err != nil {
		return err
	} else if !ok {
		return errors.New("dm-era mapping absent")
	}
	return nil
}

func (n *node) unmapDisk() error {
	if n.w.Volume == nil {
		return nil
	}
	ok, err := n.mapped()
	if err != nil {
		return err
	}
	if ok {
		if _, err = dm("remove", n.dmName()); err != nil {
			return err
		}
	}
	if err = os.Remove(n.meta()); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (n *node) eraStatus() (uint64, bool, error) {
	status, err := dm("status", n.dmName())
	if err != nil {
		return 0, false, err
	}
	f := strings.Fields(status)
	if len(f) != 7 || f[0] != "0" || f[1] != strconv.FormatInt(n.w.diskBytes()/512, 10) || f[2] != "era" {
		return 0, false, errors.New("invalid dm-era status")
	}
	epoch, err := strconv.ParseUint(f[5], 10, 32)
	if err != nil || epoch == 0 {
		return 0, false, errors.New("invalid dm-era counter")
	}
	return epoch, f[6] != "-", nil
}

// Parse only the two record types emitted by era_invalidate. Ranges are
// half open. Any unknown tag or invalid bound must prevent admission.
func changedBlocks(s string, dirty blockMap) (blockMap, error) {
	// Each report is cumulative for this epoch. Reuse the allocation,
	// but never let a prior report mask a missing tracker entry.
	clear(dirty)
	if parseEraRecords(s, dirty) {
		return dirty, nil
	}
	// Alternate XML spellings must pass the complete original decoder.
	clear(dirty)
	return changedBlocksXML(s, dirty)
}

func eraAttribute(s, prefix string) (int, string, bool) {
	rest, ok := strings.CutPrefix(s, prefix)
	if !ok {
		return 0, "", false
	}
	number, rest, ok := strings.Cut(rest, `"`)
	n, err := strconv.Atoi(number)
	return n, rest, ok && err == nil
}

// Large fragmented epochs can contain hundreds of thousands of records.
// Match the exact self-closing forms directly, without allocating XML tokens.
// On any mismatch the caller discards this result and parses from the start.
func parseEraRecords(s string, dirty blockMap) bool {
	s, ok := strings.CutPrefix(s, "<blocks>")
	if !ok {
		return false
	}
	for len(s) > 0 {
		switch s[0] {
		case ' ', '\t', '\r', '\n':
			s = s[1:]
			continue
		}
		if s == "</blocks>" {
			return true
		}
		start, rest, single := eraAttribute(s, `<block block="`)
		end := start + 1
		if !single {
			start, rest, ok = eraAttribute(s, `<range begin="`)
			if !ok {
				return false
			}
			end, rest, ok = eraAttribute(rest, ` end="`)
			if !ok {
				return false
			}
		}
		s, ok = strings.CutPrefix(rest, "/>")
		if !ok || start < 0 || end <= start || end > len(dirty) {
			return false
		}
		for i := start; i < end; i++ {
			dirty[i] = 1
		}
	}
	return false
}

func changedBlocksXML(s string, dirty blockMap) (blockMap, error) {
	count := len(dirty)
	fail := errors.New("invalid changed-block report")
	d := xml.NewDecoder(strings.NewReader(s))
	depth := 0
	complete := false
	for {
		token, err := d.Token()
		if err == io.EOF && complete {
			return dirty, nil
		}
		if err != nil {
			return nil, fail
		}
		switch v := token.(type) {
		case xml.StartElement:
			if complete || v.Name.Space != "" {
				return nil, fail
			}
			if depth == 0 {
				if v.Name.Local != "blocks" || len(v.Attr) != 0 {
					return nil, fail
				}
			} else if depth == 1 {
				values := map[string]int{}
				for _, a := range v.Attr {
					x, err := strconv.Atoi(a.Value)
					if err != nil || x < 0 || x > count || a.Name.Space != "" {
						return nil, fail
					}
					values[a.Name.Local] = x
				}
				start, end := -1, -1
				if v.Name.Local == "block" && len(v.Attr) == 1 {
					if x, ok := values["block"]; ok {
						start, end = x, x+1
					}
				} else if v.Name.Local == "range" && len(v.Attr) == 2 {
					a, ok1 := values["begin"]
					b, ok2 := values["end"]
					if ok1 && ok2 {
						start, end = a, b
					}
				}
				if start < 0 || end <= start || end > count {
					return nil, fail
				}
				for i := start; i < end; i++ {
					dirty[i] = 1
				}
			} else {
				return nil, fail
			}
			depth++
		case xml.EndElement:
			depth--
			if depth == 0 {
				complete = true
			}
		case xml.CharData:
			if strings.TrimSpace(string(v)) != "" {
				return nil, fail
			}
		default:
			return nil, fail
		}
	}
}

func (n *node) trackPass(final bool) (err error) {
	ok, err := n.mapped()
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("no verified change tracker, stop and cold-start the owner to install tracking")
	}
	current, snap, err := n.eraStatus()
	if err != nil {
		return err
	}
	if n.disk.sums == nil {
		// An interrupted previous worker might have left its snapshot held.
		if snap {
			if err = n.message("drop_metadata_snap"); err != nil {
				return err
			}
		}
		if err = n.message("checkpoint"); err != nil {
			return err
		}
		epoch, _, err := n.eraStatus()
		if err != nil || epoch < current {
			return errors.New("could not establish write tracking")
		}
		n.epoch = epoch
		// Complete all pre-epoch writes before copying a byte of the base.
		_, err = run(30*time.Second, "sync", "-f", n.mountDir())
		return err
	}
	if snap || n.epoch == 0 || current < n.epoch {
		return errors.New("change tracker out of sync")
	}
	if err = n.message("take_metadata_snap"); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, n.message("drop_metadata_snap")) }()
	after, held, err := n.eraStatus()
	if err != nil || !held || after <= current {
		return errors.New("inconsistent write tracking snapshot")
	}
	devices, err := run(5*time.Second, "losetup", "-j", n.meta(), "--noheadings", "--output", "NAME")
	if err != nil {
		return err
	}
	if err = loopBacking(devices, n.meta()); err != nil {
		return err
	}
	report, err := run(15*time.Second, "era_invalidate", "--metadata-snapshot", "--written-since", strconv.FormatUint(n.epoch, 10), devices)
	if err != nil {
		return err
	}
	if n.disk.dirty == nil {
		n.disk.dirty = make(blockMap, len(n.disk.sums))
	}
	n.disk.dirty, err = changedBlocks(report, n.disk.dirty)
	if err != nil {
		return err
	}
	return n.stageEpoch(current, final, func() error {
		_, err := run(30*time.Second, "sync", "-f", n.mountDir())
		return err
	})
}

// current is the counter from BEFORE taking the snapshot, never the
// newly opened era. Complete all older writes before starting this scan.
// An unmounted source needs no advance, and must never sync the parent FS.
func (n *node) stageEpoch(current uint64, final bool, flush func() error) error {
	if current < n.epoch || n.epoch == 0 || n.nextEpoch != 0 {
		return errors.New("invalid tracking window")
	}
	if final || current == n.epoch {
		return nil
	}
	if err := flush(); err != nil {
		return err
	}
	n.nextEpoch = current
	return nil
}

func (n *node) finishEpoch(err error) {
	if n.nextEpoch != 0 && err == nil {
		n.epoch = n.nextEpoch
	}
	n.nextEpoch = 0
}
