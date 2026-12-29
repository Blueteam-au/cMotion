package migration

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Optional local post-copy. There is no page server or dependency on the source
// after restore. All pages have already been transferred and verified locally.
// A transient systemd service survives a lost worker SSH session. RemainAfterExit
// preserves the result until the journaled cleanup consumes it.
func localPaging() bool                 { return os.Getenv("C4_MIGRATE_LOCAL_PAGING") == "1" }
func (n *node) work(name string) string { return filepath.Join(n.slot, "work", name) }
func (n *node) unit() string            { return "c4-migrate-pages-" + n.h.ID + n.slotSuffix() + ".service" }
func (n *node) startPages() error {
	if !localPaging() {
		return nil
	}
	binary, err := exec.LookPath("criu")
	if err != nil {
		return err
	}
	if err = save(n.work("paging"), n.h.ID); err != nil {
		return err
	}
	_, err = run(5*time.Second, "systemd-run", "--quiet", "--unit="+n.unit(), "--service-type=exec",
		"--remain-after-exit", "--property=UMask=0077", "--property=LimitCORE=0",
		binary, "lazy-pages", "-D", n.memoryDir(0, true), "-W", n.work(""), "-o", "pages.log")
	if err != nil {
		return err
	}
	for t := time.Now(); time.Since(t) < 2*time.Second; time.Sleep(2 * time.Millisecond) {
		if st, err := os.Lstat(n.work("lazy-pages.socket")); err == nil && st.Mode()&os.ModeSocket != 0 {
			return nil
		}
	}
	return errors.New("local page handler did not open its socket")
}
func (n *node) hasPages() (bool, error) {
	if !n.reserved {
		return false, nil
	}
	var id string
	err := read(n.work("paging"), &id)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil || id != n.h.ID {
		return false, errors.New("unknown local paging reservation")
	}
	return true, nil
}
func pagingResult(output string) (string, error) {
	state := map[string]string{}
	for _, line := range strings.Split(output, "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			state[k] = v
		}
	}
	if state["LoadState"] == "not-found" {
		return "absent", nil
	}
	if state["LoadState"] != "loaded" || state["ActiveState"] != "active" || state["Result"] != "success" {
		return "", errors.New("local paging failed, keep the checkpoint and inspect the paging unit")
	}
	switch state["SubState"] {
	case "exited":
		return "complete", nil
	case "running":
		return "running", nil
	}
	return "", errors.New("unknown page handler state")
}
func (n *node) pageState() (string, error) {
	raw, err := run(5*time.Second, "systemctl", "show", "-p", "LoadState,ActiveState,SubState,Result", n.unit())
	if err != nil {
		return "", err
	}
	return pagingResult(raw)
}
func (n *node) checkPages() error {
	present, err := n.hasPages()
	if err != nil || !present {
		return err
	}
	if _, err = os.Stat(n.work("runtime")); err != nil {
		return errors.New("Docker runtime did not acknowledge local paging")
	}
	state, err := n.pageState()
	if err != nil {
		return err
	}
	if state == "absent" {
		return errors.New("missing local page handler")
	}
	return nil
}

// A failed launch can leave the old handler's socket or runtime acknowledgement
// behind. The controller has fenced all candidates, and the previous source
// container has been removed before this is called.
func (n *node) resetRollbackPages() error {
	if err := n.finishPages(true); err != nil {
		return err
	}
	for _, name := range []string{"lazy-pages.socket", "runtime"} {
		if err := os.Remove(n.work(name)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// Only an already fenced container may abandon pending faults. Successful moves
// retain their checkpoint until the local daemon reports a clean completion.
func (n *node) finishPages(abandon bool) error {
	present, err := n.hasPages()
	if err != nil || !present {
		return err
	}
	if !abandon {
		for start := time.Now(); ; time.Sleep(50 * time.Millisecond) {
			state, err := n.pageState()
			if err != nil {
				return err
			}
			if state == "complete" {
				break
			}
			if state == "absent" || time.Since(start) > 90*time.Second {
				return fmt.Errorf("local paging unconfirmed (%s), checkpoint retained", state)
			}
		}
	}
	if err = os.Remove(n.work("paging")); err != nil {
		return err
	}
	if _, err = run(10*time.Second, "systemctl", "stop", n.unit()); err != nil {
		// Recoverable if the service was never created or already removed.
		state, queryErr := n.pageState()
		if queryErr != nil || state != "absent" {
			if saveErr := save(n.work("paging"), n.h.ID); saveErr != nil {
				return errors.Join(err, saveErr)
			}
			return err
		}
	}
	return nil
}
