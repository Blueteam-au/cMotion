// Command cmotion-lab is an experimental Pod supervisor and synthetic ledger.
// It is never installed by the Docker operator.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	n "github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

const control = "/tmp/motion.sock"
const ledger = "@cmotion-ledger"

func main() {
	if len(os.Args) != 2 {
		log.Fatal("expected agent, gateway, bridge, ledger or client")
	}
	switch os.Args[1] {
	case "bridge":
		c, err := net.Dial("unix", control)
		if err != nil {
			log.Fatal(err)
		}
		defer c.Close()
		go func() { io.Copy(c, os.Stdin); c.(*net.UnixConn).CloseWrite() }()
		if _, err = io.Copy(os.Stdout, c); err != nil {
			log.Fatal(err)
		}
	case "ledger":
		log.Fatal(serveLedger())
	case "agent", "gateway":
		log.Fatal(serve(os.Args[1] == "gateway"))
	case "client":
		log.Fatal(client())
	default:
		log.Fatal("unknown mode")
	}
}

// Only this entrypoint can create the nonce. No state-import endpoint exists.
func serveLedger() error {
	persistent := os.Getenv("LOCAL_PVC") == "1"
	var f *os.File
	var err error
	if persistent {
		if _, e := os.Lstat(database); !os.IsNotExist(e) {
			return errors.New("seed requires empty PVC")
		}
		f, err = os.OpenFile(dataPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	} else {
		f, err = os.Open("/motion")
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if persistent {
		if _, err = sqlite(database, schema, false); err != nil {
			return err
		}
	}
	w := n.Witness{Persistent: persistent, ID: n.Nonce(), Digest: n.Hash(nil), FD: int(f.Fd())}
	l, err := net.Listen("unix", ledger)
	if err != nil {
		return err
	}
	var mu sync.Mutex
	return http.Serve(l, http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == "POST" {
			var b [1]byte
			if !persistent {
				if _, err := io.ReadFull(f, b[:]); err != nil {
					os.Exit(3)
				}
			}
			w.Count++
			w.Digest = n.Hash([]byte(fmt.Sprintf("%s/%d", w.Digest, w.Count)))
			if persistent {
				if _, err := f.WriteString(w.Digest + "\n"); err != nil || f.Sync() != nil || insert(w) != nil {
					os.Exit(5)
				}
			}
		}
		offset, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			os.Exit(4)
		}
		w.Offset = offset
		json.NewEncoder(out).Encode(w)
	}))
}

var direct = &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
	if address == "ledger:80" {
		network, address = "unix", ledger
	}
	return (&net.Dialer{}).DialContext(ctx, network, address)
}}}

func request(method string, route n.Route) (n.Witness, error) {
	var w n.Witness
	req, err := http.NewRequest(method, "http://"+route.Address+"/state", nil)
	if err != nil {
		return w, err
	}
	req.Header.Set("X-Route", route.Key)
	resp, err := direct.Do(req)
	if err != nil {
		return w, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&w) != nil || !w.Valid() {
		return w, errors.New("invalid ledger response")
	}
	return w, nil
}

type server struct {
	mu         sync.Mutex
	wait       *sync.Cond
	gateway    bool
	uid, tx    string
	route      n.Route
	pid        int
	ready      bool
	cache      map[string][]byte
	firstReady chan struct{}
}

func serve(gateway bool) error {
	s := &server{gateway: gateway, uid: os.Getenv("POD_UID")}
	if s.uid == "" {
		return errors.New("POD_UID required")
	}
	if os.Getenv("LOCAL_PVC") == "1" {
		dir, err := lockDisk()
		if err != nil {
			return err
		}
		defer dir.Close()
	}
	s.firstReady = make(chan struct{})
	s.wait = sync.NewCond(&s.mu)
	if !gateway {
		go func() {
			for range time.Tick(250 * time.Millisecond) {
				s.mu.Lock()
				if s.pid != 0 {
					if _, err := task(s.pid); err != nil {
						log.Fatal(err)
					}
				}
				s.mu.Unlock()
			}
		}()
	}
	if !gateway {
		s.route = n.Route{UID: s.uid, Address: os.Getenv("POD_IP") + ":8080", Key: n.Nonce()}
	}
	l, err := net.Listen("unix", control)
	if err != nil {
		return err
	}
	if err = os.Chmod(control, 0600); err != nil {
		return err
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go s.session(c)
		}
	}()
	return (&http.Server{Addr: ":8080", Handler: s, ReadHeaderTimeout: 3 * time.Second}).ListenAndServe()
}
func (s *server) ServeHTTP(out http.ResponseWriter, r *http.Request) {
	// Let an outstanding kubelet probe finish immediately after validation.
	// A timeout still returns 503, and later stops always recheck readiness.
	if !s.gateway && r.URL.Path == "/ready" {
		select {
		case <-s.firstReady:
		case <-r.Context().Done():
			return
		case <-time.After(925 * time.Millisecond):
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.URL.Path == "/ready" {
		if !s.ready {
			out.WriteHeader(503)
		}
		return
	}
	if r.URL.Path != "/state" || (r.Method != "GET" && r.Method != "POST") {
		out.WriteHeader(404)
		return
	}
	dest := n.Route{Address: "ledger"}
	if s.gateway {
		for !s.ready {
			s.wait.Wait()
		}
		dest = s.route
	} else if !s.ready || r.Header.Get("X-Route") != s.route.Key {
		out.WriteHeader(403)
		return
	}
	w, err := request(r.Method, dest)
	if err != nil {
		out.WriteHeader(503)
		return
	}
	out.Header().Set("X-Owner", s.route.UID)
	json.NewEncoder(out).Encode(w)
}
func (s *server) session(c net.Conn) {
	defer c.Close()
	for {
		m, err := n.Receive(c)
		if err != nil {
			return
		}
		s.mu.Lock()
		reply, err := s.handle(m)
		s.mu.Unlock()
		if err != nil {
			reply = n.Message{Error: err.Error()}
		}
		if n.Send(c, reply) != nil {
			return
		}
		if err == nil && m.Op == "retire" {
			os.Exit(0)
		}
	}
}
func (s *server) handle(m n.Message) (n.Message, error) {
	if m.UID != s.uid {
		return n.Message{}, errors.New("Pod UID changed")
	}
	if !s.gateway {
		return s.agent(m)
	}
	switch m.Op {
	case "status":
	case "hold":
		if m.Tx == "" || s.route.UID != m.Route.UID || (!s.ready && s.tx != m.Tx) {
			return n.Message{}, errors.New("gateway owner changed")
		}
		s.ready = false
		s.tx = m.Tx
	case "activate":
		if m.Tx == "" || (s.route.UID != "" && (s.tx != m.Tx || s.ready && s.route != m.Route)) {
			return n.Message{}, errors.New("gateway decision conflict")
		}
		if _, err := request("GET", m.Route); err != nil {
			return n.Message{}, err
		}
		s.route = m.Route
		s.ready = true
		s.tx = m.Tx
		s.wait.Broadcast()
	default:
		return n.Message{}, errors.New("invalid gateway operation")
	}
	return n.Message{Route: s.route, Ready: s.ready, Tx: s.tx}, nil
}
