package migration

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type HugePageTrace struct {
	RegionMiB int   `json:"regionMiB"`
	BeforeKiB int64 `json:"beforeKiB"`
	AfterKiB  int64 `json:"afterKiB"`
	Retries   int   `json:"retries,omitempty"`
	ElapsedMS int64 `json:"elapsedMs"`
}

type hugeRegion struct {
	base    uint64
	hugeKiB int64
}

// An application must mark exactly one stable mapping of the configured
// size MADV_HUGEPAGE. Never accept an address over RPC or fault in cold pages.
func selectRegion(smaps io.Reader, sizeMiB int) (hugeRegion, error) {
	var selected, candidate hugeRegion
	var eligible, rss, anonymous, huge, flags bool
	count := 0
	finish := func() {
		if eligible && rss && anonymous && huge && flags {
			selected = candidate
			count++
		}
	}
	scanner := bufio.NewScanner(smaps)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}
		if lo, hi, mapping := strings.Cut(fields[0], "-"); mapping {
			finish()
			start, e1 := strconv.ParseUint(lo, 16, 64)
			end, e2 := strconv.ParseUint(hi, 16, 64)
			if e1 != nil || e2 != nil || end <= start || len(fields) < 5 {
				return hugeRegion{}, errors.New("invalid smaps range")
			}
			candidate = hugeRegion{base: start}
			eligible = len(fields) == 5 && fields[1] == "rw-p" && fields[2] == "00000000" &&
				fields[3] == "00:00" && fields[4] == "0" && start%(2*mib) == 0 && end-start == uint64(sizeMiB)*mib
			rss, anonymous, huge, flags = false, false, false, false
			continue
		}
		if !eligible {
			continue
		}
		switch fields[0] {
		case "Rss:", "Anonymous:", "AnonHugePages:":
			if len(fields) != 3 || fields[2] != "kB" {
				return hugeRegion{}, errors.New("invalid smaps units")
			}
			kib, err := strconv.ParseInt(fields[1], 10, 64)
			total := int64(sizeMiB) * 1024
			if err != nil || kib < 0 || kib > total {
				return hugeRegion{}, errors.New("invalid smaps size")
			}
			switch fields[0] {
			case "Rss:":
				rss = kib == total
			case "Anonymous:":
				anonymous = kib == total
			case "AnonHugePages:":
				candidate.hugeKiB, huge = kib, true
			}
		case "VmFlags:":
			flags = slices.Contains(fields, "hg")
			for _, flag := range fields {
				switch flag {
				case "nh", "lo", "pf", "io", "ht", "sh":
					eligible = false
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return hugeRegion{}, err
	}
	finish()
	if count != 1 {
		return hugeRegion{}, fmt.Errorf("expected one aligned, resident %d MiB private anonymous MADV_HUGEPAGE region, found %d", sizeMiB, count)
	}
	return selected, nil
}

func (n *node) readRegion(app *instance, size int) (hugeRegion, error) {
	current, err := n.find("app")
	if err != nil {
		return hugeRegion{}, err
	}
	if !current.live() || current.ID != app.ID || current.State.Pid != app.State.Pid {
		return hugeRegion{}, errors.New("source changed during huge-page preparation")
	}
	if err := n.verifyLimit(current); err != nil {
		return hugeRegion{}, err
	}
	f, err := os.Open(fmt.Sprintf("/proc/%d/smaps", current.State.Pid))
	if err != nil {
		return hugeRegion{}, err
	}
	defer f.Close()
	return selectRegion(f, size)
}

func (n *node) hugePages(size int, apply bool) (trace HugePageTrace, err error) {
	if !n.source || size <= 0 || size != n.hugeMiB || n.reserved != apply || n.pagesPrepared ||
		n.round != 0 || n.diskRound != 0 || n.diskIndex != 0 || n.admitted {
		return trace, errors.New("huge-page preparation requires matching worker opt-in before pre-copy")
	}
	start := time.Now()
	defer func() { trace.ElapsedMS = ms(time.Since(start)) }()
	trace.RegionMiB = size
	app, err := n.find("app")
	if err != nil {
		return trace, err
	}
	if !app.live() || app.State.Pid <= 1 {
		return trace, errors.New("missing live source for huge-page preparation")
	}
	fd, err := openProcess(app.State.Pid)
	if err != nil {
		return trace, err
	}
	defer fd.Close()
	before, err := n.readRegion(app, size)
	if err != nil {
		return trace, err
	}
	trace.BeforeKiB = before.hugeKiB
	if !apply {
		return trace, nil
	}
	n.pagesPrepared = true
	err = trace.promote(start, before, func() (hugeRegion, error) { return n.readRegion(app, size) },
		func() error { return n.capacity(false) },
		func(address, length uint64) error { return collapse(fd, address, length) })
	return trace, err
}

// MADV_COLLAPSE can promote part of a window before returning ENOMEM.
// Recheck identity and capacity before retrying the same window. Share the
// retry budget across the entire region, including very large mappings.
func (t *HugePageTrace) promote(start time.Time, before hugeRegion, read func() (hugeRegion, error),
	capacity func() error, advise func(uint64, uint64) error) error {
	measure := func() error {
		current, err := read()
		if err != nil {
			return err
		}
		if current.base != before.base {
			return errors.New("mapping changed during huge-page preparation")
		}
		t.AfterKiB = current.hugeKiB
		return nil
	}
	deadline := start.Add(time.Minute)
	delays := [...]time.Duration{50 * time.Millisecond, 200 * time.Millisecond}
	window := func(address, length uint64) error {
		if (address-before.base)%(1024*mib) == 0 {
			if err := capacity(); err != nil {
				return err
			}
		}
		for {
			if !time.Now().Before(deadline) {
				return errors.New("huge-page preparation exceeded one minute")
			}
			err := advise(address, length)
			if t.Retries == len(delays) || (!errors.Is(err, syscall.ENOMEM) && !errors.Is(err, syscall.EAGAIN)) {
				return err
			}
			delay := delays[t.Retries]
			if !time.Now().Add(delay).Before(deadline) {
				return err
			}
			time.Sleep(delay)
			if check := measure(); check != nil {
				return errors.Join(err, check)
			}
			if check := capacity(); check != nil {
				return errors.Join(err, check)
			}
			t.Retries++
		}
	}
	total := int64(t.RegionMiB) * 1024
	if before.hugeKiB < total {
		if err := collapseWindows(before.base, uint64(t.RegionMiB)*mib, window); err != nil {
			return errors.Join(fmt.Errorf("prepare huge pages: %w", err), measure())
		}
	}
	if err := measure(); err != nil {
		return err
	}
	if t.AfterKiB != total {
		return errors.New("huge-page preparation incomplete")
	}
	return capacity()
}

func collapseWindows(address, size uint64, advise func(uint64, uint64) error) error {
	for offset := uint64(0); offset < size; offset += 32 * mib {
		if err := advise(address+offset, min(32*mib, size-offset)); err != nil {
			return err
		}
	}
	return nil
}
