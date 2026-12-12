/*
 * Copyright (c) 2026 sosoihd
 *
 * Permission to use, copy, modify, and distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 */

package pcloud

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/connectors/storage"
)

// A 307/308 redirect makes net/http replay a POST body (which holds the
// session token or password digest) to the new location. Redirects to another
// host must therefore be refused before any byte reaches it.
func TestCrossHostRedirectDoesNotLeakCredentials(t *testing.T) {
	var leaked atomic.Int32
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Add(1)
		writeJSON(w, map[string]any{"result": 0, "auth": "x", "digest": "d"})
	}))
	t.Cleanup(evil.Close)
	// Same IP, different host name: a different origin for net/http.
	evilURL := strings.Replace(evil.URL, "127.0.0.1", "localhost", 1)

	var apiHits atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiHits.Add(1)
		http.Redirect(w, r, evilURL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(api.Close)
	apiURL, _ := url.Parse(api.URL)

	for name, cfg := range map[string]ClientConfig{
		"session": {AuthToken: fakeSession},
		"oauth":   {AccessToken: fakeToken},
		"digest":  {Username: fakeUser, Password: fakePass},
	} {
		t.Run(name, func(t *testing.T) {
			cfg.Scheme, cfg.Host = "http", apiURL.Host
			c, err := NewClient(cfg)
			if err != nil {
				t.Fatal(err)
			}
			speedUp(c)
			before := apiHits.Load()
			err = c.Ping(t.Context())
			if !errors.Is(err, errUnsafeRedirect) {
				t.Fatalf("Ping error = %v, want errUnsafeRedirect", err)
			}
			if hits := apiHits.Load() - before; hits != 1 {
				t.Errorf("unsafe redirect was retried: %d requests", hits)
			}
		})
	}
	if n := leaked.Load(); n != 0 {
		t.Fatalf("%d request(s) reached the redirect target", n)
	}
}

func TestRedirectOnSameHostIsFollowed(t *testing.T) {
	s := newFakePCloud(t)
	s.seedFile("/f.txt", []byte("hello"))
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved/userinfo" {
			r.URL.Path = "/userinfo"
			s.ServeHTTP(w, r)
			return
		}
		http.Redirect(w, r, "/moved"+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(front.Close)
	u, _ := url.Parse(front.URL)

	c, err := NewClient(ClientConfig{Scheme: "http", Host: u.Host, AuthToken: fakeSession, HTTPClient: front.Client()})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatalf("same-host redirect should be followed: %v", err)
	}
	if front.Client().CheckRedirect != nil {
		t.Errorf("NewClient must not mutate the caller's http.Client")
	}
}

func TestImportSkipsUnsafeEntryNames(t *testing.T) {
	s := newFakePCloud(t)
	conn := newTestConnector(t, s, nil)

	file := func(name string) Metadata { return Metadata{Name: name, Size: 1} }
	tree := Metadata{Name: "backups", IsFolder: true, Contents: []Metadata{
		file("ok.txt"),
		file(".."),
		file("."),
		file(""),
		file("a/b"),
		file("nul\x00byte"),
		{Name: "..", IsFolder: true, Contents: []Metadata{file("passwd")}},
	}}

	records := make(chan *connectors.Record, 64)
	conn.walkTree(t.Context(), "/backups", tree, records)
	close(records)

	var got []string
	for rec := range records {
		got = append(got, rec.Pathname)
		if rec.Reader != nil {
			_ = rec.Close()
		}
	}
	if want := "/backups,/backups/ok.txt"; strings.Join(got, ",") != want {
		t.Fatalf("imported %q, want %s", got, want)
	}
}

func TestIsSafeEntryName(t *testing.T) {
	for name, want := range map[string]bool{
		"file.txt": true, "..hidden": true, "a..b": true, "é": true,
		"": false, ".": false, "..": false, "a/b": false, "/": false, "x\x00": false,
	} {
		if got := isSafeEntryName(name); got != want {
			t.Errorf("isSafeEntryName(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestStorageRejectsOverflowingRange(t *testing.T) {
	s := newFakePCloud(t)
	st := newTestConnector(t, s, nil)
	if _, err := st.Put(t.Context(), storage.StorageResourcePackfile, macOf(1), strings.NewReader("data")); err != nil {
		t.Fatal(err)
	}
	for _, rg := range []*storage.Range{
		{Offset: math.MaxUint64, Length: 1},
		{Offset: math.MaxInt64, Length: 1},
		{Offset: 1 << 63, Length: 16},
	} {
		if _, err := st.Get(t.Context(), storage.StorageResourcePackfile, macOf(1), rg); err == nil {
			t.Errorf("Get(%+v) succeeded, want an error", *rg)
		}
	}
	if rd, err := st.Get(t.Context(), storage.StorageResourcePackfile, macOf(1), &storage.Range{Offset: 1, Length: 2}); err != nil {
		t.Fatalf("valid range: %v", err)
	} else {
		rd.Close()
	}
}

// handshake connects to a local TLS server configured by tune, using the
// client's production TLS policy for download hosts.
func handshake(t *testing.T, tune func(*tls.Config)) (tls.ConnectionState, error) {
	t.Helper()
	return handshakeWith(t, newTLSConfig(), tune)
}

func handshakeWith(t *testing.T, cfg *tls.Config, tune func(*tls.Config)) (tls.ConnectionState, error) {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.TLS = &tls.Config{}
	tune(srv.TLS)
	srv.StartTLS()
	t.Cleanup(srv.Close)

	cfg.RootCAs = srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	cfg.ServerName = "example.com"
	conn, err := tls.Dial("tcp", srv.Listener.Addr().String(), cfg)
	if err != nil {
		return tls.ConnectionState{}, err
	}
	defer conn.Close()
	return conn.ConnectionState(), nil
}

func TestTLSPolicy(t *testing.T) {
	t.Run("post-quantum hybrid is negotiated when the server supports it", func(t *testing.T) {
		st, err := handshake(t, func(*tls.Config) {})
		if err != nil {
			t.Fatal(err)
		}
		if st.Version != tls.VersionTLS13 || st.CurveID != tls.X25519MLKEM768 {
			t.Fatalf("negotiated %s", describeTLS(&st))
		}
	})
	t.Run("every hybrid group is usable", func(t *testing.T) {
		for _, g := range []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024} {
			st, err := handshake(t, func(c *tls.Config) { c.CurvePreferences = []tls.CurveID{g} })
			if err != nil || st.CurveID != g || !isPostQuantum(st.CurveID) {
				t.Errorf("group %s: negotiated %s, err %v", g, st.CurveID, err)
			}
		}
	})
	t.Run("classical P-384 fallback for hosts without a hybrid group", func(t *testing.T) {
		st, err := handshake(t, func(c *tls.Config) { c.CurvePreferences = []tls.CurveID{tls.CurveP384} })
		if err != nil {
			t.Fatal(err)
		}
		if st.Version != tls.VersionTLS13 || st.CurveID != tls.CurveP384 || isPostQuantum(st.CurveID) {
			t.Fatalf("negotiated %s", describeTLS(&st))
		}
	})
	t.Run("TLS 1.2 servers are refused", func(t *testing.T) {
		if _, err := handshake(t, func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12 }); err == nil {
			t.Fatal("handshake with a TLS 1.2-only server succeeded")
		}
	})
	t.Run("classical P-256 only servers are refused", func(t *testing.T) {
		if _, err := handshake(t, func(c *tls.Config) { c.CurvePreferences = []tls.CurveID{tls.CurveP256} }); err == nil {
			t.Fatal("handshake over classical P-256 succeeded")
		}
	})
}

// The API host receives the credentials: it must negotiate a post-quantum
// key exchange, with no classical fallback.
func TestAPITLSPolicyRequiresPostQuantum(t *testing.T) {
	st, err := handshakeWith(t, newAPITLSConfig(), func(*tls.Config) {})
	if err != nil || !isPostQuantum(st.CurveID) {
		t.Fatalf("post-quantum server: negotiated %s, err %v", st.CurveID, err)
	}
	for _, g := range []tls.CurveID{tls.CurveP384, tls.CurveP521, tls.X25519} {
		_, err := handshakeWith(t, newAPITLSConfig(), func(c *tls.Config) { c.CurvePreferences = []tls.CurveID{g} })
		if !errors.Is(err, errClassicalKeyExchange) {
			t.Errorf("classical %s: err = %v, want errClassicalKeyExchange", g, err)
		}
	}
}

// End to end: against an API host limited to classical key exchange, the
// client gives up during the handshake, without retrying and without sending
// any request.
func TestClassicalAPIHostNeverReceivesCredentials(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	srv.TLS = &tls.Config{CurvePreferences: []tls.CurveID{tls.CurveP384}}
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)

	c, err := NewClient(ClientConfig{Host: srv.Listener.Addr().String(), AuthToken: fakeSession})
	if err != nil {
		t.Fatal(err)
	}
	speedUp(c)
	tr := c.httpClient.Transport.(*http.Transport)
	tr.TLSClientConfig.RootCAs = srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	dials := 0
	dial := tr.DialContext
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials++
		return dial(ctx, network, addr)
	}

	if err := c.Ping(t.Context()); !errors.Is(err, errClassicalKeyExchange) {
		t.Fatalf("Ping error = %v, want errClassicalKeyExchange", err)
	}
	if dials != 1 {
		t.Errorf("%d connection attempts, want 1 (no retry)", dials)
	}
	if n := requests.Load(); n != 0 {
		t.Fatalf("%d request(s) were sent over a classical key exchange", n)
	}
}

func TestDefaultClientUsesTLSPolicy(t *testing.T) {
	c, err := NewClient(ClientConfig{AccessToken: fakeToken})
	if err != nil {
		t.Fatal(err)
	}
	api, ok := c.httpClient.Transport.(*http.Transport)
	if !ok || api.TLSClientConfig == nil || api.TLSClientConfig.VerifyConnection == nil {
		t.Fatalf("API transport %T does not enforce the post-quantum policy", c.httpClient.Transport)
	}
	if c.dlClient == c.httpClient || c.dlClient.CheckRedirect == nil {
		t.Fatal("downloads must use their own client, with the redirect policy")
	}
	tr, ok := c.dlClient.Transport.(*http.Transport)
	if !ok || tr.TLSClientConfig == nil {
		t.Fatalf("unexpected transport %T", c.dlClient.Transport)
	}
	if tr.TLSClientConfig.VerifyConnection != nil {
		t.Error("download hosts must keep the classical fallback")
	}
	if api.TLSClientConfig.MinVersion != tls.VersionTLS13 {
		t.Error("API transport must require TLS 1.3")
	}
	cfg := tr.TLSClientConfig
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Errorf("MinVersion = %s, want TLS 1.3", tls.VersionName(cfg.MinVersion))
	}
	if cfg.InsecureSkipVerify {
		t.Error("certificate verification must stay enabled")
	}
	if !slices.Contains(cfg.CurvePreferences, tls.X25519MLKEM768) {
		t.Errorf("X25519MLKEM768 is not offered: %v", cfg.CurvePreferences)
	}
	if slices.Contains(cfg.CurvePreferences, tls.CurveP256) {
		t.Errorf("classical P-256 must not be offered: %v", cfg.CurvePreferences)
	}
	if len(cfg.CurvePreferences) == 0 {
		t.Error("key exchange groups must be explicit, not left to GODEBUG-tunable defaults")
	}
}

func TestDescribeTLS(t *testing.T) {
	if got := describeTLS(nil); got != "plaintext" {
		t.Errorf("describeTLS(nil) = %q", got)
	}
	pq := describeTLS(&tls.ConnectionState{Version: tls.VersionTLS13, CurveID: tls.X25519MLKEM768})
	if pq != "TLS 1.3, X25519MLKEM768 key exchange (post-quantum hybrid)" {
		t.Errorf("describeTLS = %q", pq)
	}
	if got := describeTLS(&tls.ConnectionState{Version: tls.VersionTLS13, CurveID: tls.CurveP384}); !strings.Contains(got, "classical") {
		t.Errorf("describeTLS = %q", got)
	}
}

func TestIsBareHost(t *testing.T) {
	for host, want := range map[string]bool{
		"p-def1.pcloud.com": true, "edef2.pcloud.com:443": true, "127.0.0.1:8080": true, "[::1]:443": true,
		"": false, "evil.com/x": false, "user:pw@evil.com": false, "evil.com?x=1": false,
		"evil.com#f": false, "a b": false, "evil.com\r\nHost: x": false, `evil.com\x`: false,
	} {
		if got := isBareHost(host); got != want {
			t.Errorf("isBareHost(%q) = %v, want %v", host, got, want)
		}
	}
}
