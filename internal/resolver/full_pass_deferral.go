package resolver

import (
	"sync"
	"sync/atomic"

	"go.uber.org/zap"
)

// fullPassStates holds one record per store resolve mutex. The mutex is shared
// by every Resolver on a store, so the record must be keyed by it, not by the
// Resolver that happens to run the pass.
var fullPassStates sync.Map // *sync.Mutex -> *fullPassState

// fullPassState tracks whole-graph passes holding the store resolve mutex and
// the per-file resolves that arrived meanwhile. A whole-graph pass can hold the
// mutex for tens of minutes on a large store; a save must not wait for it.
type fullPassState struct {
	active atomic.Int32
	mu     sync.Mutex
	files  map[string]struct{}
	names  map[string]struct{}
	repos  map[string]struct{}
}

func fullPassStateFor(mu *sync.Mutex) *fullPassState {
	state, _ := fullPassStates.LoadOrStore(mu, &fullPassState{})
	return state.(*fullPassState)
}

// beginFullPass marks a whole-graph pass. The returned func ends it and runs
// the per-file work that was deferred while it held the mutex; call it after
// the mutex is released.
func (r *Resolver) beginFullPass() func() {
	state := fullPassStateFor(r.mu)
	state.active.Add(1)
	return func() {
		if state.active.Add(-1) == 0 {
			r.drainDeferred(state)
		}
	}
}

// lockOrDefer takes the resolve mutex, or records the work and returns false
// when a whole-graph pass holds it. Contention from another per-file pass still
// waits: that wait is short and keeps ordering unchanged.
func (r *Resolver) lockOrDefer(files, names, repos []string) bool {
	if r.mu.TryLock() {
		return true
	}
	state := fullPassStateFor(r.mu)
	if state.active.Load() == 0 {
		r.mu.Lock()
		return true
	}
	state.mu.Lock()
	for _, file := range files {
		if state.files == nil {
			state.files = map[string]struct{}{}
		}
		state.files[file] = struct{}{}
	}
	for _, name := range names {
		if state.names == nil {
			state.names = map[string]struct{}{}
		}
		state.names[name] = struct{}{}
	}
	for _, repo := range repos {
		if state.repos == nil {
			state.repos = map[string]struct{}{}
		}
		state.repos[repo] = struct{}{}
	}
	pending := len(state.files) + len(state.names)
	state.mu.Unlock()
	r.logger.Info("resolver: per-file resolve deferred behind a whole-graph pass",
		zap.Int("files", len(files)), zap.Int("names", len(names)), zap.Int("deferred_total", pending))
	return false
}

// DeferredFileCount reports per-file resolves waiting for the running
// whole-graph pass; zero when none.
func (r *Resolver) DeferredFileCount() int {
	state := fullPassStateFor(r.mu)
	state.mu.Lock()
	defer state.mu.Unlock()
	return len(state.files) + len(state.names)
}

func (r *Resolver) drainDeferred(state *fullPassState) {
	state.mu.Lock()
	files, names, repos := keysOf(state.files), keysOf(state.names), keysOf(state.repos)
	state.files, state.names, state.repos = nil, nil, nil
	state.mu.Unlock()
	if len(files) > 0 {
		r.resolveFilesAndIncoming(files, nil, 0)
	}
	if len(names) > 0 {
		r.ResolveIncomingForNames(names, repos)
	}
}

func keysOf(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	return keys
}
