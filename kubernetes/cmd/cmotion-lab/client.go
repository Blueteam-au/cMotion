package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"os"
	"time"

	n "github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

func client() error {
	// Wait for DNS and Service programming before starting the measured
	// single connection. No retries are permitted once the trial begins.
	deadline := time.Now().Add(30 * time.Second)
	for {
		warmup := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
		resp, err := warmup.Get("http://motion:8080/state")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		if time.Now().After(deadline) {
			return errors.New("Service never became reachable")
		}
		time.Sleep(250 * time.Millisecond)
	}
	c := http.Client{Timeout: 90 * time.Second}
	var last n.Witness
	var owner string
	var peak, gap time.Duration
	prev := time.Now()
	for i := 0; ; i++ {
		method := "POST"
		if i%2 == 0 {
			method = "GET"
		}
		req, err := http.NewRequest(method, "http://motion:8080/state", nil)
		if err != nil {
			return err
		}
		reused := false
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{GotConn: func(ci httptrace.GotConnInfo) { reused = ci.Reused }}))
		start := time.Now()
		resp, err := c.Do(req)
		if err != nil {
			return err
		}
		var w n.Witness
		err = json.NewDecoder(resp.Body).Decode(&w)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || !w.Valid() || i > 0 && !reused {
			return errors.New("invalid response or lost client connection")
		}
		if i > 0 {
			if method == "POST" {
				last.Count++
				if last.Persistent {
					last.Offset += 65
				} else {
					last.Offset++
				}
				last.Digest = n.Hash([]byte(fmt.Sprintf("%s/%d", last.Digest, last.Count)))
			}
			if w != last {
				return fmt.Errorf("continuity failure at %d", i)
			}
		}
		now := time.Now()
		peak = max(peak, now.Sub(start))
		gap = max(gap, now.Sub(prev))
		prevResponse := prev
		prev = now
		uid := resp.Header.Get("X-Owner")
		if uid == "" {
			return errors.New("missing owner")
		}
		if owner != uid || i%100 == 0 || i == 1 {
			json.NewEncoder(os.Stdout).Encode(map[string]any{"owner": uid, "requests": i + 1, "state": w, "maxLatencyUs": peak.Microseconds(), "maxGapUs": gap.Microseconds(), "gapUs": now.Sub(prevResponse).Microseconds(), "latencyUs": now.Sub(start).Microseconds()})
		}
		owner = uid
		last = w
		time.Sleep(20 * time.Millisecond)
	}
}
