package migration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

// Offsets from the start of this worker's final checkpoint. A pidfd
// notification measures process teardown independently of Docker cleanup.
type StopTrace struct {
	DumpMS      int64  `json:"dumpMs"`
	ExitMS      *int64 `json:"exitMs,omitempty"`
	DockerMS    int64  `json:"dockerMs"`
	UnmountMS   int64  `json:"unmountMs"`
	Inspections int    `json:"inspections"`
	Notified    bool   `json:"notified,omitempty"`
}

// A wait reply is only a hint. With not-running an exit before subscription
// is observable too. Failed or late notifications fall back to inspection.
func dockerExit(ctx context.Context, client *http.Client, id string) <-chan struct{} {
	wake := make(chan struct{}, 1)
	go func() {
		defer close(wake)
		if !containerID.MatchString(id) {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, engineURL+"containers/"+id+"/wait?condition=not-running", nil)
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		var body struct {
			StatusCode *int
			Error      json.RawMessage
		}
		if resp.StatusCode == http.StatusOK && json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&body) == nil &&
			body.StatusCode != nil && (len(body.Error) == 0 || string(body.Error) == "null") {
			wake <- struct{}{}
		}
	}()
	return wake
}

func observeExit(ctx context.Context, pid int) <-chan time.Time {
	ch := make(chan time.Time, 1)
	fd, err := openProcess(pid)
	if err == nil {
		go func() {
			defer fd.Close()
			if exited(ctx, fd) {
				ch <- time.Now()
			}
		}()
	}
	return ch
}

func (s *StopTrace) confirm(start time.Time, id string, wake <-chan struct{}, inspect func(context.Context) (*instance, error), unmount func() error) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()
	for {
		s.Inspections++
		app, err := inspect(ctx)
		if err != nil {
			return err
		}
		if app == nil || app.ID != id {
			return errors.New("checkpointed source identity changed")
		}
		if app.stopped() {
			s.DockerMS = ms(time.Since(start))
			if err := unmount(); err != nil {
				return err
			}
			s.UnmountMS = ms(time.Since(start))
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("source failed to exit")
		case _, ok := <-wake:
			s.Notified = ok
			wake = nil
			poll.Reset(5 * time.Millisecond)
		case <-poll.C:
		}
	}
}
