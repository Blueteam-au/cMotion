package migration

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"syscall"
	"time"
)

type hello struct {
	CompressLiveMemory  bool   `json:"compressLiveMemory,omitempty"`
	CompressFinalMemory bool   `json:"compressFinalMemory,omitempty"`
	SkipReadback        bool   `json:"skipReadback,omitempty"`
	Service             string `json:"service,omitempty"`
	BaselineDiskMiBPS   int64  `json:"baselineDiskMiBps,omitempty"`
	Cold                bool   `json:"coldStart,omitempty"`
	StageStopped        bool   `json:"stageStopped,omitempty"`
	Version             int    `json:"version"`
	ID                  string `json:"id"`
	Name                string `json:"workload"`
	Source              Owner  `json:"source"`
	Target              Owner  `json:"target"`
}

type client struct {
	cmd   *exec.Cmd
	in    *bufio.Reader
	out   io.WriteCloser
	local bool
}
type cluster struct {
	pipeline            *wanBatch
	compressFinalMemory bool
	clients             map[string]*client
	source, target      string
	spec                Workload
	mounts              []projectMount
}

func dial(ctx context.Context, c Config, configFile string, j Job) (endpoints, error) {
	h := hello{Cold: j.Cold || j.Stop, StageStopped: j.Policy != nil && j.Policy.StageStopped,
		Version: workerProtocol, ID: j.ID, Name: j.Name, Source: j.From, Target: j.To}
	if j.Policy != nil {
		h.CompressFinalMemory = j.Policy.CompressFinalMemory
		h.CompressLiveMemory = j.Policy.WANPipeline && h.CompressFinalMemory
		h.BaselineDiskMiBPS = j.Policy.BaselineDiskMiBPS
		h.SkipReadback = j.Policy.DiskVerification == "stream"
	}
	w := c.Workloads[j.Name]
	if w.project == nil {
		return connectMember(ctx, c, configFile, h, member{spec: w})
	}
	return connectProject(w.project, func(m member) (endpoints, error) {
		return connectMember(ctx, c, configFile, h, m)
	})
}

func connectMember(ctx context.Context, c Config, configFile string, h hello, m member) (endpoints, error) {
	h.Service = m.name
	e := &cluster{clients: map[string]*client{}, source: h.Source.Node, target: h.Target.Node, spec: m.spec, mounts: m.mounts}
	e.compressFinalMemory = h.CompressFinalMemory
	nodes := []string{e.target}
	if e.source != "" {
		nodes = append(nodes, e.source)
	}
	sort.Strings(nodes)
	for _, name := range nodes {
		client, err := openClient(ctx, c, configFile, name)
		if err != nil {
			e.close()
			return nil, err
		}
		e.clients[name] = client
		rep, err := client.request(h)
		if err != nil || rep.Identity != name {
			e.close()
			if err == nil {
				err = errors.New("wrong worker identity")
			}
			return nil, fmt.Errorf("handshake with %s: %w", name, err)
		}
	}
	return e, nil
}
func openClient(ctx context.Context, c Config, path, name string) (*client, error) {
	var cmd *exec.Cmd
	if name == c.Node {
		exe, err := os.Executable()
		if err != nil {
			return nil, err
		}
		cmd = exec.CommandContext(ctx, exe, "--config", path, "worker")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	} else {
		alias := c.Nodes[name].SSH
		if !safeSSH.MatchString(alias) {
			return nil, errors.New("unconfigured SSH peer")
		}
		cmd = exec.CommandContext(ctx, "ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
			"-oConnectTimeout=8", "-oControlPath=none", "-oClearAllForwardings=yes", "-oForwardAgent=no",
			"-oServerAliveInterval=5", "-oServerAliveCountMax=3", "--", alias, "cmotion", "worker")
	}
	cmd.Stderr = os.Stderr
	out, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	in, err := cmd.StdoutPipe()
	if err != nil {
		out.Close()
		return nil, err
	}
	if name == c.Node {
		// Leave the worker holding its slot lock until an in-flight runc
		// or Docker operation is finished, just as on controller death.
		cmd.Cancel = func() error { return errors.Join(out.Close(), in.Close()) }
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	return &client{cmd, bufio.NewReaderSize(in, maxMessage), out, name == c.Node}, nil
}
func (c *client) response() (Reply, error) {
	var reply Reply
	if err := line(c.in, &reply); err != nil {
		return Reply{}, fmt.Errorf("worker disconnected: %w", err)
	}
	if reply.Error != "" {
		if reply.Busy {
			return reply, fmt.Errorf("%s: %w", reply.Error, errWorkerBusy)
		}
		return reply, errors.New(reply.Error)
	}
	return reply, nil
}
func (c *client) request(r any) (Reply, error) {
	if err := writeLine(c.out, r); err != nil {
		return Reply{}, err
	}
	return c.response()
}
func (e *cluster) close() {
	for _, c := range e.clients {
		c.out.Close()
	}
	for _, c := range e.clients {
		// Closing stdin also tells a blocked receiver to abandon its partial image.
		done := make(chan struct{})
		go func() { _ = c.cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			if c.local {
				_ = c.cmd.Cancel()
				continue
			}
			_ = c.cmd.Process.Kill()
			<-done
		}
	}
}
func (e *cluster) call(node string, r Request) (Reply, error) {
	c := e.clients[node]
	if c == nil {
		return Reply{}, errors.New("unknown endpoint")
	}
	rep, err := c.request(r)
	if err != nil {
		return rep, fmt.Errorf("%s %s: %w", node, r.Op, err)
	}
	return rep, nil
}
func (e *cluster) copy(r Request) (stats, error) {
	start := time.Now()
	dst, src := e.clients[e.target], e.clients[e.source]
	r.Op = "receive"
	if e.pipeline != nil {
		if err := writeLine(dst.out, r); err != nil {
			return stats{}, err
		}
	} else if _, err := e.call(e.target, r); err != nil {
		return stats{}, err
	}
	r.Op = "send"
	if _, err := e.call(e.source, r); err != nil {
		return stats{}, err
	}
	limit := e.spec.diskBytes()
	if r.Layer == "memory" {
		limit = int64(e.spec.MemoryMiB+128) * mib
	} else if len(e.mounts) > 0 {
		limit = int64(e.mounts[r.Mount].volume.SizeMiB) * mib
	}
	s, err := relayStream(src.in, dst.out, limit, e.compressFinalMemory && r.Layer == "memory" && (r.Final || e.pipeline != nil && r.Round > 0))
	if err != nil {
		return s, fmt.Errorf("%s stream interrupted: %w", r.Layer, err)
	}
	if _, err := src.response(); err != nil {
		return s, err
	}
	if e.pipeline != nil {
		err = e.pipeline.sent(dst, r)
		s.Elapsed = time.Since(start)
		return s, err
	}
	rep, err := dst.response()
	if err != nil {
		return s, err
	}
	s.ReadbackBytes = rep.ReadbackBytes
	s.ReadbackMS = rep.ReadbackMS
	s.Elapsed = time.Since(start)
	return s, nil
}

func serve(cfg Config, base string, input io.Reader, out io.Writer) error {
	in := bufio.NewReaderSize(input, maxMessage)
	var h hello
	if err := line(in, &h); err != nil {
		return err
	}
	n, err := newNode(cfg, base, h)
	if err != nil {
		return writeLine(out, Reply{Error: err.Error(), Busy: errors.Is(err, syscall.EWOULDBLOCK)})
	}
	defer n.lock.Close()
	if err := writeLine(out, Reply{Identity: cfg.Node}); err != nil {
		return err
	}
	for {
		var r Request
		if err := line(in, &r); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		var reply Reply
		if r.Op == "send" || r.Op == "receive" {
			if err = n.allowStream(r); err != nil {
				return writeLine(out, Reply{Error: err.Error()})
			}
			if err = writeLine(out, Reply{}); err != nil {
				return err
			}
			if err = n.stream(r, in, out); err != nil {
				// Once framing is uncertain the connection must never accept another command.
				if r.Op == "receive" {
					_ = writeLine(out, Reply{Error: err.Error()})
				}
				return fmt.Errorf("%s %s: %w", r.Op, r.Layer, err)
			}
			if r.Op == "receive" && r.Layer == "disk" {
				d := n.disks()[r.Mount]
				reply.ReadbackBytes = d.disk.readbackBytes
				reply.ReadbackMS = ms(d.disk.readbackTime)
			}
		} else {
			reply, err = n.handle(r)
			if err != nil {
				reply.Error = err.Error()
				return writeLine(out, reply)
			}
		}
		if err = writeLine(out, reply); err != nil {
			return err
		}
	}
}
