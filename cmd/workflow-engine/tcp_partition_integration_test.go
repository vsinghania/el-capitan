//go:build integration

package main

import (
	"context"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"
)

// tcpPartition interrupts only this test's proxied connections.
type tcpPartition struct {
	url         string
	target      string
	listener    net.Listener
	mu          sync.Mutex
	online      bool
	connections map[net.Conn]struct{}
	bridges     sync.WaitGroup
}

func newTCPPartition(t *testing.T, endpointURL, defaultPort string) *tcpPartition {
	t.Helper()
	parsed, err := url.Parse(endpointURL)
	if err != nil || parsed.Host == "" {
		t.Fatal("integration partition requires a URL with a host")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := parsed.Port()
	if port == "" {
		port = defaultPort
	}
	target := net.JoinHostPort(parsed.Hostname(), port)
	parsed.Host = listener.Addr().String()
	proxy := &tcpPartition{
		url: parsed.String(), target: target, listener: listener, online: true, connections: make(map[net.Conn]struct{}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		proxy.serve(t.Context())
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		proxy.setOnline(false)
		<-done
		proxy.bridges.Wait()
	})
	return proxy
}

func (proxy *tcpPartition) setOnline(online bool) {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	proxy.online = online
	if !online {
		for connection := range proxy.connections {
			_ = connection.Close()
		}
	}
}

func (proxy *tcpPartition) serve(ctx context.Context) {
	for {
		inbound, err := proxy.listener.Accept()
		if err != nil {
			return
		}
		proxy.mu.Lock()
		if proxy.online {
			proxy.connections[inbound] = struct{}{}
			proxy.bridges.Go(func() { proxy.bridge(ctx, inbound) })
		} else {
			_ = inbound.Close()
		}
		proxy.mu.Unlock()
	}
}

func (proxy *tcpPartition) bridge(ctx context.Context, inbound net.Conn) {
	defer func() {
		_ = inbound.Close()
		proxy.mu.Lock()
		delete(proxy.connections, inbound)
		proxy.mu.Unlock()
	}()
	dialer := net.Dialer{Timeout: time.Second}
	outbound, err := dialer.DialContext(ctx, "tcp", proxy.target)
	if err != nil {
		return
	}
	defer outbound.Close()
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(inbound, outbound)
		_ = inbound.Close()
		close(done)
	}()
	_, _ = io.Copy(outbound, inbound)
	_ = outbound.Close()
	<-done
}
