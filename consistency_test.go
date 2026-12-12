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
	"errors"
	"io/fs"
	"strings"
	"testing"

	"github.com/PlakarKorp/kloset/connectors/storage"
)

// Some real pCloud API servers lag about a second behind writes: right after
// an upload, getfilelink answers "file not found" and listings miss the file.
// These tests emulate such a server (replicaLag) and check that the connector
// still reads its own writes.

func laggingServer(t *testing.T, lag int) *fakePCloud {
	t.Helper()
	s := newFakePCloud(t)
	s.configure(func(s *fakePCloud) { s.replicaLag = lag })
	return s
}

func TestStorageReadsItsOwnWritesOnLaggingServer(t *testing.T) {
	s := laggingServer(t, 3)
	st := newTestConnector(t, s, nil)
	ctx := t.Context()

	if err := st.Create(ctx, []byte("config")); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if cfg, err := st.Open(ctx); err != nil || string(cfg) != "config" {
		t.Fatalf("Open right after Create = %q, %v", cfg, err)
	}

	for _, res := range []storage.StorageResource{storage.StorageResourcePackfile, storage.StorageResourceState, storage.StorageResourceLock} {
		mac := macOf(byte(res) + 1)
		if _, err := st.Put(ctx, res, mac, strings.NewReader("payload")); err != nil {
			t.Fatalf("%s Put: %v", res, err)
		}
		if got, err := getAll(t, st, res, mac, nil); err != nil || string(got) != "payload" {
			t.Fatalf("%s Get right after Put = %q, %v", res, got, err)
		}

		other := macOf(byte(res) + 100)
		if _, err := st.Put(ctx, res, other, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
		if macs, err := st.List(ctx, res); err != nil || len(macs) != 2 {
			t.Fatalf("%s List right after Put = %d objects, %v; want 2", res, len(macs), err)
		}

		if err := st.Delete(ctx, res, other); err != nil {
			t.Fatalf("%s Delete: %v", res, err)
		}
		if macs, err := st.List(ctx, res); err != nil || len(macs) != 1 || macs[0] != mac {
			t.Fatalf("%s List right after Delete = %v, %v; want only %x", res, macs, err, mac[:4])
		}
	}
}

func TestImportSeesFilesJustUploadedOnLaggingServer(t *testing.T) {
	s := laggingServer(t, 2)
	conn := newTestConnector(t, s, nil)
	for _, p := range []string{"/backups/a.txt", "/backups/sub/b.txt", "/backups/sub/deeper/c.txt"} {
		if _, err := conn.client.UploadBytes(t.Context(), p, []byte(p), UploadOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := runImport(t, conn)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/backups/a.txt", "/backups/sub/b.txt", "/backups/sub/deeper/c.txt"} {
		if got[p].content != p {
			t.Errorf("%s = %q, want its own path as content", p, got[p].content)
		}
	}
}

// A file this client did not write is not retried: "not found" is final.
func TestMissingFileIsNotRetriedWithoutARecentWrite(t *testing.T) {
	s := newFakePCloud(t)
	c := newTestClient(t, s, ClientConfig{AccessToken: fakeToken})
	if _, err := c.OpenFile(t.Context(), "/nope.bin", 0, -1); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want fs.ErrNotExist", err)
	}
	if n := s.countRequests("/getfilelink"); n != 1 {
		t.Errorf("%d getfilelink requests, want 1", n)
	}
}

// When the file really is gone (deleted by someone else), the retries are
// bounded and the truth is reported.
func TestConsistencyRetriesAreBounded(t *testing.T) {
	s := newFakePCloud(t)
	c := newTestClient(t, s, ClientConfig{AccessToken: fakeToken, MaxRetries: 3})
	if _, err := c.UploadBytes(t.Context(), "/dir/f.bin", []byte("x"), UploadOptions{}); err != nil {
		t.Fatal(err)
	}
	s.remove("/dir/f.bin")

	if _, err := c.OpenFile(t.Context(), "/dir/f.bin", 0, -1); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("OpenFile err = %v, want fs.ErrNotExist", err)
	}
	if n := s.countRequests("/getfilelink"); n != 4 {
		t.Errorf("%d getfilelink requests, want 4 (1 + 3 retries)", n)
	}
	meta, err := c.ListFolder(t.Context(), "/dir", false)
	if err != nil || len(meta.Contents) != 0 {
		t.Fatalf("ListFolder = %+v, %v; want an empty folder", meta, err)
	}
	if n := s.countRequests("/listfolder"); n != 4 {
		t.Errorf("%d listfolder requests, want 4 (1 + 3 retries)", n)
	}
}

func TestListingIsStale(t *testing.T) {
	s := newFakePCloud(t)
	c := newTestClient(t, s, ClientConfig{AccessToken: fakeToken})
	c.noteChange("/r/new.txt", false)
	c.noteChange("/r/sub/deep.txt", false)
	c.noteChange("/r/gone.txt", true)
	c.noteChange("/elsewhere/x", false)

	file := func(name string) Metadata { return Metadata{Name: name} }
	sub := func(items ...Metadata) Metadata { return Metadata{Name: "sub", IsFolder: true, Contents: items} }

	for name, tc := range map[string]struct {
		items     []Metadata
		recursive bool
		stale     bool
	}{
		"up to date, recursive":      {[]Metadata{file("new.txt"), sub(file("deep.txt"))}, true, false},
		"missing new file":           {[]Metadata{sub(file("deep.txt"))}, true, true},
		"missing nested file":        {[]Metadata{file("new.txt"), sub()}, true, true},
		"deleted file still listed":  {[]Metadata{file("new.txt"), file("gone.txt"), sub(file("deep.txt"))}, true, true},
		"shallow ignores nested":     {[]Metadata{file("new.txt"), sub()}, false, false},
		"shallow missing direct":     {[]Metadata{sub()}, false, true},
		"a folder is not the file":   {[]Metadata{{Name: "new.txt", IsFolder: true}, sub(file("deep.txt"))}, true, true},
		"unrelated extra files fine": {[]Metadata{file("new.txt"), file("other"), sub(file("deep.txt"))}, true, false},
	} {
		got := c.listingIsStale("/r", &Metadata{Name: "r", IsFolder: true, Contents: tc.items}, tc.recursive)
		if got != tc.stale {
			t.Errorf("%s: stale = %v, want %v", name, got, tc.stale)
		}
	}

	c.forgetChanges("/r")
	if c.listingIsStale("/r", &Metadata{IsFolder: true}, true) {
		t.Error("forgotten changes must not make a listing stale")
	}
	if !c.recentlyWritten("/elsewhere/x") {
		t.Error("forgetChanges must only drop entries under the given folder")
	}
}
