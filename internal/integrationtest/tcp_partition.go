//go:build integration

package integrationtest

import (
	"context"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"
)

// TCPPartition interrupts only this test's proxied connections.
type TCPPartition struct {
	URL            string
	target         string
	listener       net.Listener
	mu             sync.Mutex
	online         bool
	connections    map[net.Conn]struct{}
	bridges        sync.WaitGroup
	forwardReply   func(io.Writer, io.Reader)
	forwardRequest func(io.Writer, io.Reader)
}

func NewTCPPartition(t *testing.T, endpointURL, defaultPort string) *TCPPartition {
	t.Helper()
	return NewTCPPartitionWithForwarder(t, endpointURL, defaultPort, func(dst io.Writer, src io.Reader) {
		_, _ = io.Copy(dst, src)
	})
}

func NewTCPPartitionWithForwarder(t *testing.T, endpointURL, defaultPort string, forward func(io.Writer, io.Reader)) *TCPPartition {
	t.Helper()
	return NewTCPPartitionWithForwarders(t, endpointURL, defaultPort, forward, func(dst io.Writer, src io.Reader) {
		_, _ = io.Copy(dst, src)
	})
}

// NewTCPPartitionWithForwarders can inject a fault in either direction of a test connection.
func NewTCPPartitionWithForwarders(t *testing.T, endpointURL, defaultPort string, reply, request func(io.Writer, io.Reader)) *TCPPartition {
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
	proxy := &TCPPartition{
		URL: parsed.String(), target: target, listener: listener, online: true, connections: make(map[net.Conn]struct{}), forwardReply: reply, forwardRequest: request,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		proxy.serve(t.Context())
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		proxy.SetOnline(false)
		<-done
		proxy.bridges.Wait()
	})
	return proxy
}

func (proxy *TCPPartition) SetOnline(online bool) {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	proxy.online = online
	if !online {
		for connection := range proxy.connections {
			_ = connection.Close()
		}
	}
}

func (proxy *TCPPartition) serve(ctx context.Context) {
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

func (proxy *TCPPartition) bridge(ctx context.Context, inbound net.Conn) {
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
		proxy.forwardReply(inbound, outbound)
		_ = inbound.Close()
		close(done)
	}()
	proxy.forwardRequest(outbound, inbound)
	_ = outbound.Close()
	<-done
}
