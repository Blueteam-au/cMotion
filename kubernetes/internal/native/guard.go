package native

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Blueteam-au/cMotion/internal/migration"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
)

type guardConfig struct {
	Cluster  kube.Kubectl
	Path, Tx string
}

// Like the host guard, a waiter may act only after reacquiring the exact
// journal lock. A paused parent retains both the pipe and the lock.
func (c *controller) arm() (*os.File, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	log, err := os.OpenFile(filepath.Join(filepath.Dir(c.path), "guard.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	defer log.Close()
	read, write, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer read.Close()
	cmd := exec.Command(exe, "internal-native-guard")
	cmd.Stdin = read
	cmd.Stderr = log
	cmd.Stdout = log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err = cmd.Start(); err != nil {
		write.Close()
		return nil, err
	}
	go cmd.Wait()
	if err = json.NewEncoder(write).Encode(guardConfig{c.k, c.path, c.j.Tx}); err != nil {
		write.Close()
		return nil, err
	}
	return write, nil
}

func Guard() error {
	var g guardConfig
	d := json.NewDecoder(os.Stdin)
	if err := d.Decode(&g); err != nil {
		return err
	}
	if g.Cluster.Namespace != "cmotion-lab" || len(g.Tx) != 24 || filepath.Base(g.Path) != "native.json" {
		return errors.New("invalid native guard")
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for {
		lock, err := migration.LockController(filepath.Dir(g.Path))
		if errors.Is(err, syscall.EWOULDBLOCK) && ctx.Err() == nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if err != nil {
			return err
		}
		defer lock.Close()
		break
	}
	c := controller{k: g.Cluster, path: g.Path, ctx: ctx}
	if err := c.load(); err != nil {
		return err
	}
	if c.j.Tx != g.Tx {
		return nil
	}
	return c.recover()
}
