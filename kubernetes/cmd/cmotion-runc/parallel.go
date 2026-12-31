//go:build cmotion_pair

package main

import (
	"bufio"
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
	"syscall"
)

const (
	parallelSupported = runtime.GOOS == "linux" && runtime.GOARCH == "amd64"
	parallelDir       = "/opt/cmotion/parallel"
)

var errFill = errors.New("missing or mismatched parallel CRIU restore evidence")

// Only this one administrator-installed executable may precede the usual
// tool path. Neither the executable path nor arguments come from the Pod.
func parallelTools(sum string) error {
	if err := checkParallelBinary(parallelDir, sum, 0); err != nil {
		return err
	}
	return os.Setenv("PATH", parallelDir+":"+restorePath)
}

func checkParallelBinary(dir, sum string, owner uint32) error {
	if real, err := filepath.EvalSymlinks(dir); err != nil || real != dir {
		return errFill
	}
	st, err := os.Stat(dir)
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0700 || st.Sys().(*syscall.Stat_t).Uid != owner {
		return errFill
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "criu" {
		return errFill
	}
	f, err := os.OpenFile(filepath.Join(dir, "criu"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return errFill
	}
	defer f.Close()
	st, err = f.Stat()
	if err != nil || st.Mode() != 0700 || st.Sys().(*syscall.Stat_t).Uid != owner ||
		st.Sys().(*syscall.Stat_t).Nlink != 1 || st.Size() <= 0 || st.Size() > 16<<20 {
		return errFill
	}
	h := sha256.New()
	if n, err := io.Copy(h, io.LimitReader(f, st.Size()+1)); err != nil || n != st.Size() || fmt.Sprintf("%x", h.Sum(nil)) != sum {
		return errFill
	}
	return nil
}

func initialSize(d string) (int64, error) {
	f, err := os.OpenFile(filepath.Join(d, "images/parent/parent/pages-1.img"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return 0, errFill
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() < 128<<20 || st.Size() > maxPairPages {
		return 0, errFill
	}
	if digest, err := pageMeasurement(f); err != nil || len(digest) != sha256.Size {
		return 0, errFill
	}
	return st.Size(), nil
}

// runc 1.3.1 requests a level-4 restore.log in the private work directory.
// The patched reader emits this line after all readers finish. The
// process must still be stopped. A missing line includes a serial fallback.
var fillLine = regexp.MustCompile(`^\([0-9]+\.[0-9]{6}\) +[0-9]+: Parallel local fill ([1-9][0-9]*) bytes in ([1-9][0-9]*) jobs across ([48]) workers$`)

func checkFillLog(r io.Reader, pages int64) (int64, int, int, error) {
	scan := bufio.NewScanner(r)
	var size int64
	var jobs, workers int
	for scan.Scan() {
		line := scan.Text()
		if !strings.Contains(line, "Parallel local fill") {
			continue
		}
		m := fillLine.FindStringSubmatch(line)
		if m == nil || size != 0 {
			return 0, 0, 0, errFill
		}
		n, err := strconv.ParseInt(m[1], 10, 64)
		if err != nil || n < 128<<20 || n > pages || n%4096 != 0 {
			return 0, 0, 0, errFill
		}
		count, err := strconv.Atoi(m[2])
		if err != nil || count > 65536 || int64(count)<<20 < n || int64(count)*4096 > n {
			return 0, 0, 0, errFill
		}
		size, jobs, workers = n, count, int(m[3][0]-'0')
	}
	if scan.Err() != nil || size == 0 {
		return 0, 0, 0, errFill
	}
	return size, jobs, workers, nil
}

func confirmFill(d, id string, t ticket) error {
	pages, err := initialSize(d)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(d, "restore.log"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return errFill
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() <= 0 || st.Size() > 32<<20 {
		return errFill
	}
	n, jobs, workers, err := checkFillLog(io.LimitReader(f, st.Size()), pages)
	if err != nil {
		return err
	}
	receipt, err := os.OpenFile(filepath.Join(d, "claimed", "fill.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(receipt).Encode(map[string]any{
		"uid": t.Target.UID, "id": id, "tx": t.Transfer, "binary": t.ParallelCRIU,
		"bytes": n, "jobs": jobs, "workers": workers,
	})
	if closeErr := receipt.Close(); err != nil || closeErr != nil {
		return errFill
	}
	return nil
}
