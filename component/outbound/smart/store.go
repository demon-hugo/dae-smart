// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

type storage struct {
	mu   sync.Mutex
	root *os.Root
	file string
}
type snapshot struct {
	Speeds  map[string]speedHistory
	Version int
	At      time.Time
	Nodes   map[string]*node
	Sites   map[string]*site
}
type envelope struct {
	Data json.RawMessage
	MAC  string
}

const smartStateBudget = int64(64 << 20)

var stateBudgetMu sync.Mutex

func isSnapshotFileName(name string) bool {
	if len(name) != 64+len(".json") || !strings.HasSuffix(name, ".json") {
		return false
	}
	_, err := hex.DecodeString(name[:64])
	return err == nil
}

// directorySnapshotBytes sums every persisted snapshot in the state directory.
// A per-file limit alone would allow one large file per Smart group. `replacing`
// excludes the snapshot that an atomic Save will replace.
func directorySnapshotBytes(root *os.Root, replacing string) (int64, error) {
	dir, err := root.Open(".")
	if err != nil {
		return 0, err
	}
	entries, err := dir.ReadDir(-1)
	dir.Close()
	if err != nil {
		return 0, err
	}
	var total int64
	for _, entry := range entries {
		name := entry.Name()
		if !isSnapshotFileName(name) || name == replacing {
			continue
		}
		info, err := root.Lstat(name)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return 0, err
		}
		if !info.Mode().IsRegular() {
			return 0, fmt.Errorf("unsafe smart snapshot entry %s", name)
		}
		total += info.Size()
		if total > smartStateBudget {
			return total, errors.New("smart state directory exceeds budget")
		}
	}
	return total, nil
}

func checkSnapshotBudget(root *os.Root, replacing string, replacementSize int64) error {
	if replacementSize > smartStateBudget {
		return errors.New("smart snapshot exceeds budget")
	}
	total, err := directorySnapshotBytes(root, replacing)
	if err != nil {
		return err
	}
	if replacementSize > smartStateBudget-total {
		return errors.New("smart state directory exceeds budget")
	}
	return nil
}

func secureOpen(root *os.Root, name string, flags int) (*os.File, error) {
	// O_NONBLOCK prevents a FIFO or other special file from blocking startup
	// or reload before Stat can reject it as non-regular. Regular files are
	// unaffected by O_NONBLOCK.
	f, err := root.OpenFile(name, flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	s, err := f.Stat()
	if err != nil || !s.Mode().IsRegular() || s.Mode().Perm() != 0600 {
		f.Close()
		return nil, fmt.Errorf("unsafe smart state file permissions")
	}
	return f, nil
}

// Open enables authenticated local persistence. Call before the first Pick.
// Errors leave the engine usable in memory, and preserve existing damaged data.
func (e *Engine) Open(dir, group string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	fail := func(err error) error { e.stats["persistence_errors"]++; return err }
	if e.store != nil || len(e.nodes) > 0 || len(e.sites) > 0 {
		return fail(errors.New("smart state must open before learning"))
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fail(err)
	}
	s, err := os.Lstat(dir)
	if err != nil {
		return fail(err)
	}
	if !s.IsDir() || s.Mode()&os.ModeSymlink != 0 || s.Mode().Perm() != 0700 {
		return fail(errors.New("unsafe smart state directory"))
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fail(err)
	}
	ok := false
	defer func() {
		if !ok {
			root.Close()
		}
	}()
	key, err := secureOpen(root, "key", os.O_RDONLY)
	if errors.Is(err, os.ErrNotExist) {
		key, err = secureOpen(root, "key", os.O_WRONLY|os.O_CREATE|os.O_EXCL)
		if err == nil {
			_, err = key.Write(e.key[:])
			if err == nil {
				err = key.Sync()
			}
			key.Close()
			if err != nil {
				return fail(err)
			}
			key, err = secureOpen(root, "key", os.O_RDONLY)
		}
		if errors.Is(err, os.ErrExist) {
			key, err = secureOpen(root, "key", os.O_RDONLY)
		}
	}
	if err != nil {
		return fail(err)
	}
	data, err := io.ReadAll(io.LimitReader(key, 33))
	key.Close()
	if err != nil {
		return fail(err)
	}
	if len(data) != 32 {
		return fail(errors.New("invalid smart state key"))
	}
	copy(e.key[:], data)
	e.lookupMAC = nil
	clear(e.lookup[:])
	e.nodeIDs = nil
	stateBudgetMu.Lock()
	defer stateBudgetMu.Unlock()
	if err := checkSnapshotBudget(root, "", 0); err != nil {
		return fail(err)
	}
	file := e.hash("group", group) + ".json"
	state, err := secureOpen(root, file, os.O_RDONLY)
	if errors.Is(err, os.ErrNotExist) {
		e.store = &storage{root: root, file: file}
		e.group = group
		ok = true
		return nil
	}
	if err != nil {
		return fail(err)
	}
	data, err = io.ReadAll(io.LimitReader(state, smartStateBudget+1))
	state.Close()
	if err != nil {
		return fail(err)
	}
	if int64(len(data)) > smartStateBudget {
		return fail(errors.New("smart snapshot exceeds budget"))
	}
	var env envelope
	if err = json.Unmarshal(data, &env); err != nil {
		return fail(err)
	}
	mac := hmac.New(sha256.New, e.key[:])
	mac.Write([]byte(file))
	mac.Write(env.Data)
	sum, err := hex.DecodeString(env.MAC)
	if err != nil || !hmac.Equal(mac.Sum(nil), sum) {
		return fail(errors.New("smart snapshot authentication failed"))
	}
	var snap snapshot
	if err = json.Unmarshal(env.Data, &snap); err != nil {
		return fail(err)
	}
	now := e.now()
	if snap.Version != 1 || snap.At.After(now.Add(time.Minute)) || len(snap.Nodes) > maxNodes || len(snap.Sites) > maxSites {
		return fail(errors.New("invalid smart snapshot metadata"))
	}
	for id, n := range snap.Nodes {
		if !digestID(id) || n == nil || n.Used.After(now.Add(time.Minute)) {
			return fail(errors.New("invalid smart node state"))
		}
		if len(n.Probes) > maxProbeSamples {
			return fail(errors.New("excessive smart probe history"))
		}
		for _, p := range n.Probes {
			if !validBucket(p.Bucket) || (p.Config != "" && !digestID(p.Config)) || p.Average.At.After(now.Add(time.Minute)) || p.Average.Value < 0 || p.Average.Value > 5000 {
				return fail(errors.New("invalid smart probe"))
			}
		}
		for b := 0; b < 4; b++ {
			for _, a := range []average{n.Real[b], n.Media[b], n.Jitter[b], n.Loss[b]} {
				if a.At.After(now.Add(time.Minute)) || a.Value < 0 || a.Value > 5000 {
					return fail(errors.New("invalid smart sample"))
				}
			}
		}
	}
	for id, s := range snap.Sites {
		if !digestID(id) || s == nil || !digestID(s.Preferred) || len(s.Nodes) > 8 || s.Until.After(now.Add(siteTTL)) {
			return fail(errors.New("invalid smart site state"))
		}
		for b := 0; b < 4; b++ {
			if s.Exceptions[b] != "" && !digestID(s.Exceptions[b]) {
				return fail(errors.New("invalid smart site exception"))
			}
			if !s.ConfirmedUntil[b].IsZero() && s.ConfirmedUntil[b].After(now.Add(siteTTL)) {
				return fail(errors.New("invalid smart confirmation expiry"))
			}
		}
		for nid, r := range s.Nodes {
			if !digestID(nid) || r == nil {
				return fail(errors.New("invalid smart site node"))
			}
			for b := 0; b < 4; b++ {
				for _, a := range []average{r.Real[b], r.Media[b]} {
					if a.At.After(now.Add(time.Minute)) || a.Value < 0 || a.Value > 5000 {
						return fail(errors.New("invalid smart site sample"))
					}
				}
			}
		}
	}
	if len(snap.Speeds) > maxSites {
		return fail(errors.New("excessive speed histories"))
	}
	for id, h := range snap.Speeds {
		if !digestID(id) || len(h.Minima) > speedHistoryLimit {
			return fail(errors.New("invalid speed history"))
		}
		for _, v := range h.Minima {
			if v.Elapsed <= 0 || v.Elapsed > 24*time.Hour || v.At.After(now.Add(time.Minute)) {
				return fail(errors.New("invalid speed point"))
			}
		}
		h.expire(now)
		if len(h.Minima) > 0 {
			e.speeds[id] = &speedState{speedHistory: h}
		}
	}
	e.nodes = snap.Nodes
	if e.nodes == nil {
		e.nodes = map[string]*node{}
	}
	e.sites = snap.Sites
	if e.sites == nil {
		e.sites = map[string]*site{}
	}
	for _, s := range e.sites {
		e.initLoadedSite(s, now)
	}
	// Rebuild transient links from the last-use times in existing snapshots.
	for _, id := range slices.SortedFunc(maps.Keys(e.sites), func(a, b string) int {
		return e.sites[a].Used.Compare(e.sites[b].Used)
	}) {
		e.sites[id].entry = e.recency.PushFront(id)
	}
	e.prune(now)
	e.store = &storage{root: root, file: file}
	e.group = group
	ok = true
	return nil
}
func digestID(s string) bool { v, err := hex.DecodeString(s); return err == nil && len(v) == 32 }

// initLoadedSite restores per-bucket confirmation metadata. New snapshots
// persist confirmed members in Exceptions with their own ConfirmedUntil
// deadlines. Legacy snapshots only have the shared lease and records, so infer
// confirmation from an actually successful bucket sample and never fabricate
// confirmations for unused buckets.
func (e *Engine) initLoadedSite(s *site, now time.Time) {
	e.sequence++
	s.Seq = e.sequence
	s.seq = [4]uint64{}
	for b := range s.seq {
		s.seq[b] = e.sequence
	}
	s.confirmed = [4]string{}
	s.candidateUntil = [4]time.Time{}
	s.recent = [4]leaseHint{}
	s.slowAt = [4]time.Time{}
	newFormat := false
	for b := 0; b < 4; b++ {
		if !s.ConfirmedUntil[b].IsZero() {
			newFormat = true
			break
		}
	}
	if newFormat {
		for b := 0; b < 4; b++ {
			nodeID := s.Exceptions[b]
			if s.ConfirmedUntil[b].After(now) && nodeID != "" && digestID(nodeID) {
				s.confirmed[b] = nodeID
				s.Exceptions[b] = nodeID
			} else {
				s.ConfirmedUntil[b] = time.Time{}
				s.Exceptions[b] = ""
			}
			if s.confirmed[b] == "" {
				s.Exceptions[b] = ""
			}
		}
	} else {
		oldExceptions := s.Exceptions
		oldPreferred := s.Preferred
		s.Exceptions = [4]string{}
		for b := 0; b < 4; b++ {
			cand := oldExceptions[b]
			if cand == "" {
				cand = oldPreferred
			}
			if cand == "" {
				continue
			}
			if r := s.Nodes[cand]; r != nil && r.Real[b].Count > 0 && s.Until.After(now) {
				s.confirmed[b] = cand
				s.ConfirmedUntil[b] = s.Until
			}
		}
	}
	s.Exceptions = s.confirmed
	s.refreshPreferred(now)
	if !s.Confirmed {
		// Unknown legacy confirmation falls back to a short provisional lease.
		if maxUntil := now.Add(10 * time.Second); s.Until.After(maxUntil) {
			s.Until = maxUntil
		}
	}
}

// Save serializes writers, then atomically replaces a bounded authenticated
// snapshot. Transient failure windows and unconfirmed leases are excluded.
func (e *Engine) Save() error {
	e.mu.Lock()
	st := e.store
	e.mu.Unlock()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	e.mu.Lock()
	now := e.now()
	snap := snapshot{Version: 1, At: now, Nodes: map[string]*node{}, Sites: map[string]*site{}}
	for id, n := range e.nodes {
		copy := *n
		copy.Probes = slices.Clone(n.Probes)
		copy.Failure = [4]float64{}
		copy.FailureAt = [4]time.Time{}
		snap.Nodes[id] = &copy
	}
	for id, s := range e.sites {
		if !s.Confirmed || !now.Before(s.Until) {
			continue
		}
		copy := *s
		copy.entry = nil
		copy.Seq = 0
		copy.seq = [4]uint64{}
		copy.Slow = [4]int{}
		copy.SlowWindow = [4]int64{}
		copy.SwitchAt = [4]time.Time{}
		copy.slowAt = [4]time.Time{}
		copy.candidateUntil = [4]time.Time{}
		copy.recent = [4]leaseHint{}
		copy.ConfirmedUntil = [4]time.Time{}
		copy.Exceptions = [4]string{}
		copy.Preferred = s.livePreferred(now)
		if copy.Preferred == "" {
			continue
		}
		copy.Until = time.Time{}
		for b, id := range s.confirmed {
			if id == "" || !now.Before(s.ConfirmedUntil[b]) {
				continue
			}
			copy.ConfirmedUntil[b] = s.ConfirmedUntil[b]
			copy.Exceptions[b] = id
			if copy.Until.Before(s.ConfirmedUntil[b]) {
				copy.Until = s.ConfirmedUntil[b]
			}
		}
		copy.Nodes = map[string]*record{}
		for nid, r := range s.Nodes {
			v := *r
			v.Fails = [4]int{}
			v.TrialUntil = [4]time.Time{}
			v.FailureAt = [4]time.Time{}
			copy.Nodes[nid] = &v
		}
		snap.Sites[id] = &copy
	}
	snap.Speeds = make(map[string]speedHistory)
	for id, v := range e.speeds {
		h := v.speedHistory
		h.expire(now)
		if len(h.Minima) > 0 {
			h.Minima = append([]speedPoint(nil), h.Minima...)
			snap.Speeds[id] = h
		}
	}
	key := e.key
	e.mu.Unlock()
	data, err := json.Marshal(snap)
	fail := func(err error) error { e.mu.Lock(); e.stats["persistence_errors"]++; e.mu.Unlock(); return err }
	if err != nil {
		return fail(err)
	}
	if int64(len(data)) > smartStateBudget {
		return fail(errors.New("smart snapshot exceeds budget"))
	}
	h := hmac.New(sha256.New, key[:])
	h.Write([]byte(st.file))
	h.Write(data)
	data, err = json.Marshal(envelope{data, hex.EncodeToString(h.Sum(nil))})
	if err != nil {
		return fail(err)
	}
	if int64(len(data)) > smartStateBudget {
		return fail(errors.New("smart snapshot exceeds budget"))
	}
	stateBudgetMu.Lock()
	defer stateBudgetMu.Unlock()
	if err := checkSnapshotBudget(st.root, st.file, int64(len(data))); err != nil {
		return fail(err)
	}
	var token [16]byte
	if _, err = rand.Read(token[:]); err != nil {
		return fail(err)
	}
	name := "." + hex.EncodeToString(token[:]) + ".tmp"
	f, err := secureOpen(st.root, name, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return fail(err)
	}
	defer st.root.Remove(name)
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return fail(err)
	}
	if s, err := st.root.Lstat(st.file); err == nil && (s.Mode()&os.ModeSymlink != 0 || !s.Mode().IsRegular() || s.Mode().Perm() != 0600) {
		return fail(errors.New("unsafe smart snapshot target"))
	}
	if err = st.root.Rename(name, st.file); err != nil {
		return fail(err)
	}
	directory, err := os.Open(st.root.Name())
	if err != nil {
		return fail(err)
	}
	err = directory.Sync()
	directory.Close()
	if err != nil {
		return fail(err)
	}
	return nil
}

// Close releases the local directory handle after the host stops callbacks.
func (e *Engine) Close() error {
	e.mu.Lock()
	st := e.store
	e.store = nil
	e.mu.Unlock()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.root.Close()
}

// StatePath returns the opaque snapshot path, without exposing the group name.
func (e *Engine) StatePath() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.store == nil {
		return ""
	}
	return filepath.Join(e.store.root.Name(), e.store.file)
}
