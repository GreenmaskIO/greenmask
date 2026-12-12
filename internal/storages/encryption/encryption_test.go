// Copyright 2026 Greenmask
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package encryption

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"filippo.io/age"
	"github.com/greenmaskio/storages"
	"github.com/greenmaskio/storages/encrypted"
	"github.com/greenmaskio/storages/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/greenmaskio/greenmask/internal/domains"
)

const ageHeader = "age-encryption.org/v1"

// testKey is an age secret key and its recipient.
type testKey struct {
	secret    string
	recipient string
}

func (k *testKey) String() string { return k.secret }

// keyKinds generate the key types encryption accepts.
var keyKinds = map[string]func() (*testKey, error){
	"hybrid": func() (*testKey, error) {
		id, err := age.GenerateHybridIdentity()
		if err != nil {
			return nil, err
		}
		return &testKey{secret: id.String(), recipient: id.Recipient().String()}, nil
	},
	"x25519": func() (*testKey, error) {
		id, err := age.GenerateX25519Identity()
		if err != nil {
			return nil, err
		}
		return &testKey{secret: id.String(), recipient: id.Recipient().String()}, nil
	},
}

func newKeyOf(t *testing.T, kind string) *testKey {
	t.Helper()
	id, err := keyKinds[kind]()
	require.NoError(t, err)
	return id
}

// forEachKind runs f once per key type, with a key generator of that type.
func forEachKind(t *testing.T, f func(t *testing.T, newKey func(t *testing.T) *testKey)) {
	for kind := range keyKinds {
		t.Run(kind, func(t *testing.T) {
			f(t, func(t *testing.T) *testKey { return newKeyOf(t, kind) })
		})
	}
}

func cfgFor(id *testKey) domains.EncryptionConfig {
	if id == nil {
		return domains.EncryptionConfig{}
	}
	return domains.EncryptionConfig{Key: id.String()}
}

// open wraps root for cfgFor(id) and returns the existing dump dumpId.
func open(t *testing.T, root storages.Storager, id *testKey, dumpId string) storages.Storager {
	t.Helper()
	st, err := NewStorage(root, cfgFor(id), "heartbeat")
	require.NoError(t, err)
	dump, err := st.SubStorage(dumpId, true)
	require.NoError(t, err)
	return dump
}

// create wraps root for cfgFor(id) and returns the new dump dumpId.
func create(t *testing.T, root storages.Storager, id *testKey, dumpId string) storages.Storager {
	t.Helper()
	st, err := NewStorage(root, cfgFor(id), "heartbeat")
	require.NoError(t, err)
	dump, err := NewDumpStorage(context.Background(), st, dumpId)
	require.NoError(t, err)
	return dump
}

func put(t *testing.T, st storages.Storager, name, data string) {
	t.Helper()
	require.NoError(t, st.PutObject(context.Background(), name, strings.NewReader(data)))
}

func get(t *testing.T, st storages.Storager, name string) string {
	t.Helper()
	r, err := st.GetObject(context.Background(), name)
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	return string(data)
}

func raw(t *testing.T, root storages.Storager, dumpId string) storages.Storager {
	t.Helper()
	dir, err := root.SubStorage(dumpId, true)
	require.NoError(t, err)
	return dir
}

// writeEncrypted writes a finished dump 100 encrypted to id into a new root.
func writeEncrypted(t *testing.T, id *testKey) storages.Storager {
	t.Helper()
	root := inmemory.New("")
	dump := create(t, root, id, "100")
	put(t, dump, "heartbeat", "done")
	put(t, dump, "metadata.json", `{"a":1}`)
	return root
}

func TestParse(t *testing.T) {
	hybrid := newKeyOf(t, "hybrid")
	x25519 := newKeyOf(t, "x25519")
	tests := []struct {
		name    string
		cfg     domains.EncryptionConfig
		wantErr bool
		want    *testKey
	}{
		{name: "no key", cfg: domains.EncryptionConfig{}},
		{name: "blank key", cfg: domains.EncryptionConfig{Key: " \n"}},
		{name: "hybrid key", cfg: cfgFor(hybrid), want: hybrid},
		{name: "x25519 key", cfg: cfgFor(x25519), want: x25519},
		{
			name: "key with surrounding whitespace",
			cfg:  domains.EncryptionConfig{Key: " \t" + hybrid.String() + "\n"},
			want: hybrid,
		},
		{
			name: "age-keygen key file",
			cfg: domains.EncryptionConfig{
				Key: "# created: 2026-12-12T10:00:00Z\n# public key: " + hybrid.recipient + "\n" + hybrid.String() + "\n",
			},
			want: hybrid,
		},
		{name: "garbage key", cfg: domains.EncryptionConfig{Key: "AGE-SECRET-KEY-1GARBAGE"}, wantErr: true},
		{name: "garbage hybrid key", cfg: domains.EncryptionConfig{Key: "AGE-SECRET-KEY-PQ-1GARBAGE"}, wantErr: true},
		{name: "public key", cfg: domains.EncryptionConfig{Key: x25519.recipient}, wantErr: true},
		{
			name:    "two keys",
			cfg:     domains.EncryptionConfig{Key: hybrid.String() + "\n" + x25519.String()},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key, err := parse(tt.cfg)
			require.Equal(t, err, Validate(tt.cfg))
			_, newErr := NewStorage(inmemory.New(""), tt.cfg)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrInvalidKey)
				require.ErrorIs(t, newErr, ErrInvalidKey)
				assert.Equal(t, "invalid encryption key: need one age secret key", err.Error())
				return
			}
			require.NoError(t, err)
			require.NoError(t, newErr)
			if tt.want == nil {
				assert.Nil(t, key)
				return
			}
			assert.Equal(t, tt.want.recipient, key.Recipient())
		})
	}
}

func TestShortRecipient(t *testing.T) {
	x25519 := newKeyOf(t, "x25519").recipient
	assert.Equal(t, x25519, shortRecipient(x25519), "an X25519 recipient is kept whole")

	hybrid := newKeyOf(t, "hybrid").recipient
	short := shortRecipient(hybrid)
	assert.Less(t, len(short), 30)
	assert.True(t, strings.HasPrefix(short, "age1pq1"))
	assert.True(t, strings.HasSuffix(short, hybrid[len(hybrid)-8:]))
}

func TestMixedKeyKinds(t *testing.T) {
	ctx := context.Background()
	for _, kinds := range [][2]string{{"hybrid", "x25519"}, {"x25519", "hybrid"}} {
		t.Run(kinds[0]+" dump, "+kinds[1]+" key", func(t *testing.T) {
			id := newKeyOf(t, kinds[0])
			root := writeEncrypted(t, id)
			_, err := open(t, root, newKeyOf(t, kinds[1]), "100").GetObject(ctx, "metadata.json")
			require.ErrorIs(t, err, ErrWrongKey)
			assert.Contains(t, err.Error(), shortRecipient(id.recipient))
		})
	}
}

func TestPlainDump(t *testing.T) {
	forEachKind(t, func(t *testing.T, newKey func(t *testing.T) *testKey) {
		ctx := context.Background()
		id := newKey(t)
		for name, key := range map[string]*testKey{"no key": nil, "with key": id} {
			t.Run(name, func(t *testing.T) {
				root := inmemory.New("")
				put(t, raw(t, root, "100"), "metadata.json", `{"a":1}`)
				dump := open(t, root, key, "100")
				assert.Equal(t, `{"a":1}`, get(t, dump, "metadata.json"))
				encrypted, _, err := Inspect(ctx, dump)
				require.NoError(t, err)
				assert.False(t, encrypted)
			})
		}

		t.Run("without a key a new dump is plain", func(t *testing.T) {
			root := inmemory.New("")
			put(t, create(t, root, nil, "100"), "metadata.json", `{"a":1}`)
			assert.Equal(t, `{"a":1}`, get(t, raw(t, root, "100"), "metadata.json"))
			ok, err := raw(t, root, "100").Exists(ctx, MarkerFileName)
			require.NoError(t, err)
			assert.False(t, ok)
		})
	})
}

func TestEncryptedDump(t *testing.T) {
	forEachKind(t, func(t *testing.T, newKey func(t *testing.T) *testKey) {
		ctx := context.Background()
		id := newKey(t)
		other := newKey(t)
		root := writeEncrypted(t, id)
		dir := raw(t, root, "100")

		t.Run("layout", func(t *testing.T) {
			assert.JSONEq(t, `{"recipient":"`+id.recipient+`"}`, get(t, dir, MarkerFileName))
			assert.Equal(t, "done", get(t, dir, "heartbeat"), "the heartbeat stays plain")
			assert.True(t, strings.HasPrefix(get(t, dir, "metadata.json"), ageHeader))
		})

		t.Run("with the key", func(t *testing.T) {
			dump := open(t, root, id, "100")
			assert.Equal(t, `{"a":1}`, get(t, dump, "metadata.json"))
			encrypted, _, err := Inspect(ctx, dump)
			require.NoError(t, err)
			assert.True(t, encrypted)
		})

		t.Run("another key", func(t *testing.T) {
			dump := open(t, root, other, "100")
			_, err := dump.GetObject(ctx, "metadata.json")
			require.ErrorIs(t, err, ErrWrongKey)
			assert.Contains(t, err.Error(), shortRecipient(id.recipient))
			_, err = dump.GetObjectRange(ctx, "metadata.json", 0, 1)
			require.ErrorIs(t, err, ErrWrongKey)

			assert.Equal(t, "done", get(t, dump, "heartbeat"), "the heartbeat needs no key")
			ok, err := dump.Exists(ctx, "metadata.json")
			require.NoError(t, err)
			assert.True(t, ok, "names need no key")
			encrypted, _, err := Inspect(ctx, dump)
			require.NoError(t, err)
			assert.True(t, encrypted)
		})

		t.Run("without a key the storage is not wrapped", func(t *testing.T) {
			st, err := NewStorage(root, cfgFor(nil), "heartbeat")
			require.NoError(t, err)
			assert.Same(t, root, st)

			dump := open(t, root, nil, "100")
			assert.True(t, strings.HasPrefix(get(t, dump, "metadata.json"), ageHeader), "the ciphertext is read as it is")
			assert.Equal(t, "done", get(t, dump, "heartbeat"))
			encrypted, _, err := Inspect(ctx, dump)
			require.NoError(t, err)
			assert.True(t, encrypted)
		})

		t.Run("writing with another key fails", func(t *testing.T) {
			root := writeEncrypted(t, id)
			err := open(t, root, other, "100").PutObject(ctx, "toc.dat", strings.NewReader("x"))
			require.ErrorIs(t, err, ErrWrongKey)
		})

		t.Run("a plaintext object of an encrypted dump fails to read", func(t *testing.T) {
			root := writeEncrypted(t, id)
			put(t, raw(t, root, "100"), "toc.dat", "plain")
			_, err := open(t, root, id, "100").GetObject(ctx, "toc.dat")
			require.Error(t, err)
		})

		broken := map[string]string{"empty marker": "{}", "not json": ageHeader}
		for name, body := range broken {
			t.Run(name, func(t *testing.T) {
				root := inmemory.New("")
				put(t, raw(t, root, "100"), MarkerFileName, body)
				_, err := open(t, root, id, "100").GetObject(ctx, "metadata.json")
				require.Error(t, err)
				assert.NotErrorIs(t, err, ErrWrongKey)
			})
		}
	})
}

func TestInspect(t *testing.T) {
	forEachKind(t, func(t *testing.T, newKey func(t *testing.T) *testKey) {
		ctx := context.Background()
		id := newKey(t)
		encRoot := writeEncrypted(t, id)
		plainRoot := inmemory.New("")
		put(t, raw(t, plainRoot, "100"), "metadata.json", `{"a":1}`)

		tests := []struct {
			name      string
			root      storages.Storager
			key       *testKey
			encrypted bool
			readable  bool
		}{
			{name: "plain without a key", root: plainRoot, readable: true},
			{name: "plain with a key", root: plainRoot, key: id, readable: true},
			{name: "encrypted with its key", root: encRoot, key: id, encrypted: true, readable: true},
			{name: "encrypted with another key", root: encRoot, key: newKey(t), encrypted: true},
			{name: "encrypted without a key", root: encRoot, encrypted: true},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				encrypted, readable, err := Inspect(ctx, open(t, tt.root, tt.key, "100"))
				require.NoError(t, err)
				assert.Equal(t, tt.encrypted, encrypted)
				assert.Equal(t, tt.readable, readable)
			})
		}

		t.Run("a broken marker is an error", func(t *testing.T) {
			root := inmemory.New("")
			put(t, raw(t, root, "100"), MarkerFileName, "{}")
			_, _, err := Inspect(ctx, open(t, root, id, "100"))
			require.Error(t, err)
		})
	})
}

func TestPlainFilesArePassedIn(t *testing.T) {
	forEachKind(t, func(t *testing.T, newKey func(t *testing.T) *testKey) {
		ctx := context.Background()
		id := newKey(t)
		root := inmemory.New("")
		st, err := NewStorage(root, cfgFor(id))
		require.NoError(t, err)
		dump, err := NewDumpStorage(ctx, st, "100")
		require.NoError(t, err)
		put(t, dump, "metadata.json", `{"a":1}`)
		put(t, dump, "heartbeat", "done")

		assert.True(t, strings.HasPrefix(get(t, raw(t, root, "100"), "heartbeat"), ageHeader),
			"without plain files, the heartbeat is encrypted like any object")
		ok, err := raw(t, root, "100").Exists(ctx, MarkerFileName)
		require.NoError(t, err)
		assert.True(t, ok, "the marker stays plain")
		assert.JSONEq(t, `{"recipient":"`+id.recipient+`"}`, get(t, raw(t, root, "100"), MarkerFileName))
	})
}

func TestStat(t *testing.T) {
	forEachKind(t, func(t *testing.T, newKey func(t *testing.T) *testKey) {
		id := newKey(t)
		root := writeEncrypted(t, id)
		dump := open(t, root, id, "100")

		stored, err := raw(t, root, "100").Stat("metadata.json")
		require.NoError(t, err)

		stat, err := dump.Stat("metadata.json")
		require.NoError(t, err)
		assert.True(t, stat.Exist)
		assert.Equal(t, stored.Size, stat.Size, "Stat reports the stored object")

		assert.Equal(t, `{"a":1}`, get(t, dump, "metadata.json"))
		stat, err = dump.Stat("metadata.json")
		require.NoError(t, err)
		assert.Equal(t, stored.Size, stat.Size, "reading the object does not change Stat")

		stat, err = dump.Stat("heartbeat")
		require.NoError(t, err)
		assert.EqualValues(t, len("done"), stat.Size)
	})
}

// countingStorage counts marker writes and fails the first failMarker of them.
type countingStorage struct {
	storages.Storager
	markerPuts atomic.Int32
	failMarker atomic.Int32
}

func (s *countingStorage) PutObject(ctx context.Context, filePath string, body io.Reader) error {
	if filePath == MarkerFileName {
		if s.failMarker.Load() > 0 {
			s.failMarker.Add(-1)
			return errors.New("marker write failed")
		}
		s.markerPuts.Add(1)
	}
	return s.Storager.PutObject(ctx, filePath, body)
}

func newCountingDump(t *testing.T, id *testKey) (*countingStorage, storages.Storager) {
	t.Helper()
	dir := &countingStorage{Storager: inmemory.New("")}
	key, err := encrypted.ParseKey(id.String())
	require.NoError(t, err)
	return dir, wrapDump(dir, &key, map[string]bool{MarkerFileName: true, "heartbeat": true}, modeNew)
}

func TestWrite(t *testing.T) {
	forEachKind(t, func(t *testing.T, newKey func(t *testing.T) *testKey) {
		ctx := context.Background()
		id := newKey(t)

		t.Run("marker is written before the first encrypted object", func(t *testing.T) {
			root := inmemory.New("")
			dump := create(t, root, id, "100")
			put(t, dump, "heartbeat", "in-progress")
			ok, err := raw(t, root, "100").Exists(ctx, MarkerFileName)
			require.NoError(t, err)
			assert.False(t, ok, "a heartbeat alone writes no marker")

			put(t, dump, "metadata.json", `{"a":1}`)
			ok, err = raw(t, root, "100").Exists(ctx, MarkerFileName)
			require.NoError(t, err)
			assert.True(t, ok)
		})

		t.Run("concurrent writes put the marker once", func(t *testing.T) {
			dir, dump := newCountingDump(t, id)
			var wg sync.WaitGroup
			for i := range 16 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					name := string(rune('a'+i)) + ".dat"
					assert.NoError(t, dump.PutObject(ctx, name, bytes.NewReader([]byte(name))))
				}()
			}
			wg.Wait()
			assert.EqualValues(t, 1, dir.markerPuts.Load())
		})

		t.Run("failed marker write is retried", func(t *testing.T) {
			dir, dump := newCountingDump(t, id)
			dir.failMarker.Store(1)
			require.Error(t, dump.PutObject(ctx, "a.dat", strings.NewReader("a")))
			ok, err := dir.Exists(ctx, "a.dat")
			require.NoError(t, err)
			assert.False(t, ok, "object is not written without its marker")

			put(t, dump, "a.dat", "a")
			assert.EqualValues(t, 1, dir.markerPuts.Load())
		})

		t.Run("first write through a sub-directory marks the dump root", func(t *testing.T) {
			root := inmemory.New("")
			sub, err := create(t, root, id, "100").SubStorage("blobs", true)
			require.NoError(t, err)
			put(t, sub, "heartbeat", "blob")
			assert.JSONEq(t, `{"recipient":"`+id.recipient+`"}`, get(t, raw(t, root, "100"), MarkerFileName))

			rawSub, err := raw(t, root, "100").SubStorage("blobs", true)
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(get(t, rawSub, "heartbeat"), ageHeader), "only the dump root has plain files")

			readSub, err := open(t, root, id, "100").SubStorage("blobs", true)
			require.NoError(t, err)
			assert.Equal(t, "blob", get(t, readSub, "heartbeat"))
		})

		t.Run("encrypting into a plain dump fails", func(t *testing.T) {
			root := inmemory.New("")
			put(t, raw(t, root, "100"), "metadata.json", `{"a":1}`)
			err := open(t, root, id, "100").PutObject(ctx, "toc.dat", strings.NewReader("x"))
			require.ErrorIs(t, err, ErrPlainDump)
			ok, err := raw(t, root, "100").Exists(ctx, MarkerFileName)
			require.NoError(t, err)
			assert.False(t, ok)
		})
	})
}

func TestRoot(t *testing.T) {
	forEachKind(t, func(t *testing.T, newKey func(t *testing.T) *testKey) {
		ctx := context.Background()
		id := newKey(t)
		root := writeEncrypted(t, id)
		st, err := NewStorage(root, cfgFor(id), "heartbeat")
		require.NoError(t, err)

		_, err = st.GetObject(ctx, "100/metadata.json")
		require.ErrorIs(t, err, ErrRootObject)
		_, err = st.GetObjectRange(ctx, "100/metadata.json", 0, 1)
		require.ErrorIs(t, err, ErrRootObject)
		require.ErrorIs(t, st.PutObject(ctx, "100/x", strings.NewReader("x")), ErrRootObject)

		ok, err := st.Exists(ctx, "100/metadata.json")
		require.NoError(t, err)
		assert.True(t, ok)

		_, dirs, err := st.ListDir(ctx)
		require.NoError(t, err)
		require.Len(t, dirs, 1)
		assert.Equal(t, "100", dirs[0].Dirname())
		assert.Equal(t, `{"a":1}`, get(t, dirs[0], "metadata.json"), "listed dumps are decrypted")

		require.NoError(t, st.DeleteAll(ctx, "100"))
		_, dirs, err = st.ListDir(ctx)
		require.NoError(t, err)
		assert.Empty(t, dirs)
	})
}

// tempCopyStorage writes the heartbeat as a file backend does: to a temporary copy that stays
// listed until release is closed, then into place.
type tempCopyStorage struct {
	storages.Storager
	started chan struct{}
	release chan struct{}
}

func (s *tempCopyStorage) PutObject(ctx context.Context, filePath string, body io.Reader) error {
	if filePath != "heartbeat" {
		return s.Storager.PutObject(ctx, filePath, body)
	}
	if err := s.Storager.PutObject(ctx, ".copy-1", strings.NewReader("")); err != nil {
		return err
	}
	close(s.started)
	<-s.release
	if err := s.Delete(ctx, ".copy-1"); err != nil {
		return err
	}
	return s.Storager.PutObject(ctx, filePath, body)
}

func TestWrite_heartbeat_during_first_encrypted_write(t *testing.T) {
	ctx := context.Background()
	key, err := encrypted.ParseKey(newKeyOf(t, "hybrid").String())
	require.NoError(t, err)
	dir := &tempCopyStorage{
		Storager: inmemory.New(""),
		started:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	dump := wrapDump(dir, &key, map[string]bool{MarkerFileName: true, "heartbeat": true}, modeNew)

	heartbeat := make(chan error, 1)
	go func() { heartbeat <- dump.PutObject(ctx, "heartbeat", strings.NewReader("in-progress")) }()
	<-dir.started

	// The heartbeat's temporary copy is still listed: the encrypted write must not look at it.
	require.NoError(t, dump.PutObject(ctx, "toc.dat", strings.NewReader("toc")))
	close(dir.release)
	require.NoError(t, <-heartbeat)
	assert.Equal(t, "toc", get(t, dump, "toc.dat"))
}

func TestNewDumpStorage_existing(t *testing.T) {
	ctx := context.Background()
	id := newKeyOf(t, "hybrid")
	encRoot := writeEncrypted(t, id)
	plainRoot := inmemory.New("")
	put(t, raw(t, plainRoot, "100"), "metadata.json", `{"a":1}`)
	heartbeatRoot := inmemory.New("")
	put(t, raw(t, heartbeatRoot, "100"), "heartbeat", "in-progress")
	subDirRoot := inmemory.New("")
	sub, err := raw(t, subDirRoot, "100").SubStorage("blobs", true)
	require.NoError(t, err)
	put(t, sub, "blob_1.dat.gz", "x")

	tests := []struct {
		name string
		root storages.Storager
		key  *testKey
	}{
		{name: "plain dump, no key", root: plainRoot},
		{name: "plain dump, key", root: plainRoot, key: id},
		{name: "encrypted dump, no key", root: encRoot},
		{name: "encrypted dump, its key", root: encRoot, key: id},
		{name: "encrypted dump, another key", root: encRoot, key: newKeyOf(t, "x25519")},
		{name: "heartbeat only", root: heartbeatRoot, key: id},
		{name: "sub-directory only", root: subDirRoot, key: id},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, err := NewStorage(tt.root, cfgFor(tt.key), "heartbeat")
			require.NoError(t, err)
			_, err = NewDumpStorage(ctx, st, "100")
			require.ErrorIs(t, err, ErrDumpExists)

			_, err = NewDumpStorage(ctx, st, "200")
			require.NoError(t, err, "another id is free")
		})
	}
}
