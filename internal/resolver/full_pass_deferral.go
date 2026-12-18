package resolver

import (
	"sync"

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
	mu     sync.Mutex // guards every field: the active count and the sets change together
	active int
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
	state.mu.Lock()
	state.active++
	state.mu.Unlock()
	return func() {
		state.mu.Lock()
		state.active--
		if state.active > 0 {
			state.mu.Unlock()
			return
		}
		r.drainDeferredLocked(state)
	}
}

// deferralRaceHook is a test seam between a failed TryLock and the decision
// to defer; production leaves it nil.
var deferralRaceHook func()

func (r *Resolver) lockOrDefer(files, names, repos []string) bool {
	if r.mu.TryLock() {
		return true
	}
	if hook := deferralRaceHook; hook != nil {
		hook()
	}
	state := fullPassStateFor(r.mu)
	// The pass count and the record change under one lock, so a pass cannot
	// end and drain between the check and the record.
	state.mu.Lock()
	if state.active == 0 {
		state.mu.Unlock()
		r.mu.Lock()
		return true
	}
	if state.files == nil {
		state.files = map[string]struct{}{}
	}
	if state.names == nil {
		state.names = map[string]struct{}{}
	}
	if state.repos == nil {
		state.repos = map[string]struct{}{}
	}
	for _, file := range files {
		state.files[file] = struct{}{}
	}
	for _, name := range names {
		state.names[name] = struct{}{}
	}
	for _, repo := range repos {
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

// drainDeferredLocked takes the deferred sets and unlocks state.mu, then runs them.
func (r *Resolver) drainDeferredLocked(state *fullPassState) {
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
