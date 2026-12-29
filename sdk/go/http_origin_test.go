package workflow

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
)

const (
	testInsecureOrigin = "http://engine:8080"
	testOriginAPIKey   = "tenant-test-key"
)

// Both public constructors, reduced to the transport that they build.
var originConstructors = map[string]func(endpoint, origin string) (engineHTTP, error){
	"client": func(endpoint, origin string) (engineHTTP, error) {
		client, err := NewClient(ClientOptions{Endpoint: endpoint, APIKey: testOriginAPIKey, InsecureHTTPOrigin: origin})
		if err != nil {
			return engineHTTP{}, err
		}
		return client.engineHTTP, nil
	},
	"worker": func(endpoint, origin string) (engineHTTP, error) {
		worker, err := NewWorker(WorkerOptions{
			ServiceURL:         endpoint,
			APIKey:             testOriginAPIKey,
			InsecureHTTPOrigin: origin,
			BrokerURL:          "amqps://worker:secret@broker.invalid/%2F",
			WorkerID:           "worker",
			Handlers: map[DefinitionReference]HandlerRegistration{
				{Name: "demo.echo", Version: 1}: {Handler: func(context.Context, Task) (HandlerResult, error) { return HandlerResult{}, nil }},
			},
		})
		if err != nil {
			return engineHTTP{}, err
		}
		return worker.apiClient.engineHTTP, nil
	},
}

func TestInsecureHTTPOriginPermitsOnlyTheExactOrigin(t *testing.T) {
	accepted := []struct{ endpoint, origin string }{
		{testInsecureOrigin, testInsecureOrigin},
		{"http://engine:8080/proxy/", testInsecureOrigin},
		{"HTTP://ENGINE:8080", testInsecureOrigin},
		{"http://engine:80", "http://engine"},
		{"http://172.18.0.2:8080", "http://172.18.0.2:8080"},
		{"http://[fd00::2]:8080", "http://[fd00::2]:8080"},
		{"https://engine.invalid", testInsecureOrigin},
		{"https://engine.invalid", ""},
		{"http://127.0.0.1:8080", testInsecureOrigin},
		{"http://localhost:8080", ""},
	}
	refused := []struct{ endpoint, origin string }{
		{testInsecureOrigin, ""},
		{"http://*", ""},
		{"http://engine", testInsecureOrigin},
		{"http://engine:8081", testInsecureOrigin},
		{"http://engine.:8080", testInsecureOrigin},
		{"http://engine.invalid:8080", testInsecureOrigin},
		{"http://my-engine:8080", testInsecureOrigin},
		{"http://172.18.0.2:8080", testInsecureOrigin},
		{"http://user:secret@engine:8080", testInsecureOrigin},
	}
	for name, construct := range originConstructors {
		t.Run(name, func(t *testing.T) {
			for _, test := range accepted {
				if _, err := construct(test.endpoint, test.origin); err != nil {
					t.Errorf("endpoint %q with origin %q: %v", test.endpoint, test.origin, err)
				}
			}
			for _, test := range refused {
				if _, err := construct(test.endpoint, test.origin); err == nil {
					t.Errorf("endpoint %q was accepted with origin %q", test.endpoint, test.origin)
				}
			}
		})
	}
}

func TestInsecureHTTPOriginMustBeCanonical(t *testing.T) {
	const want = "InsecureHTTPOrigin must be an HTTP origin such as http://engine:8080"
	origins := []string{
		" ", "*", "true", "engine:8080", "http://", "http://*", "http://*:8080", "http://:8080", "http://engine:",
		"http://engine:80", "http://engine:08080", "http://engine:65536", "http://ENGINE:8080", "HTTP://engine:8080",
		"http://engine:8080/", "http://engine:8080/proxy", "http://engine:8080?", "http://engine:8080#",
		"http://user:secret@engine:8080", "http://engine:8080 ", "http://eng ine:8080", "http://127.1", "http://0x7f000001",
		"http://[fd00:0::2]", "http://[fe80::1%25en0]", "https://engine:8080",
	}
	for name, construct := range originConstructors {
		t.Run(name, func(t *testing.T) {
			for _, origin := range origins {
				_, err := construct("https://engine.invalid", origin)
				if err == nil || err.Error() != want {
					t.Errorf("origin %q: %v", origin, err)
				}
			}
		})
	}
}

func TestInsecureHTTPOriginKeepsTheAPIKeyAtTheEngine(t *testing.T) {
	for name, construct := range originConstructors {
		t.Run(name, func(t *testing.T) {
			transport, err := construct(testInsecureOrigin, testInsecureOrigin)
			if err != nil {
				t.Fatal(err)
			}
			direct, ok := transport.httpClient.Transport.(*http.Transport)
			if !ok || direct.Proxy != nil {
				t.Fatal("an unencrypted API key could reach an HTTP proxy")
			}
			encrypted, err := construct("https://engine.invalid", testInsecureOrigin)
			if err != nil || encrypted.httpClient.Transport != nil {
				t.Fatalf("an HTTPS endpoint should keep the default transport: %v", err)
			}

			var hosts []string
			transport.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
				hosts = append(hosts, request.URL.Host)
				if request.Header.Get("Authorization") != "Bearer "+testOriginAPIKey {
					t.Error("the request to the engine was not authenticated")
				}
				response := definitionTestResponse(http.StatusTemporaryRedirect, `{}`)
				response.Header = http.Header{"Location": []string{"http://elsewhere.invalid/"}}
				return response, nil
			})
			request, err := transport.newRequest(t.Context(), http.MethodGet, "/v1/tasks", nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := transport.httpClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != http.StatusTemporaryRedirect || strings.Join(hosts, " ") != "engine:8080" {
				t.Fatalf("the redirect was followed: status=%d, hosts=%v", response.StatusCode, hosts)
			}
			failure := transport.requestError("request failed", errors.New("rejected "+testOriginAPIKey))
			if strings.Contains(failure.Error(), testOriginAPIKey) {
				t.Fatal("an error exposed the API key")
			}
		})
	}
}
