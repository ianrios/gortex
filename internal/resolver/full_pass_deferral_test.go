package resolver

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zzet/gortex/internal/graph"
)

func deferralGraph() (graph.Store, *graph.Edge) {
	g := graph.New()
	g.AddNode(&graph.Node{ID: "a.go", Kind: graph.KindFile, Name: "a.go", FilePath: "a.go", Language: "go"})
	g.AddNode(&graph.Node{ID: "a.go::Foo", Kind: graph.KindFunction, Name: "Foo", FilePath: "a.go", Language: "go"})
	g.AddNode(&graph.Node{ID: "b.go", Kind: graph.KindFile, Name: "b.go", FilePath: "b.go", Language: "go"})
	g.AddNode(&graph.Node{ID: "b.go::Bar", Kind: graph.KindFunction, Name: "Bar", FilePath: "b.go", Language: "go"})
	edge := &graph.Edge{From: "a.go::Foo", To: "unresolved::Bar", Kind: graph.EdgeCalls, FilePath: "a.go", Line: 5}
	g.AddEdge(edge)
	return g, edge
}

// A per-file resolve that arrives while a whole-graph pass holds the shared
// resolve mutex must return at once and run when the pass ends.
func assertDeferredUntilPassEnds(t *testing.T, call func(r *Resolver)) {
	t.Helper()
	g, edge := deferralGraph()
	r := New(g)
	endPass := r.beginFullPass()
	g.ResolveMutex().Lock()

	returned := make(chan struct{})
	go func() {
		call(r)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		g.ResolveMutex().Unlock()
		endPass()
		<-returned
		t.Fatal("per-file resolve waited for the whole-graph pass instead of deferring")
	}
	assert.Equal(t, "unresolved::Bar", edge.To, "deferred work must not run while the pass holds the mutex")

	g.ResolveMutex().Unlock()
	endPass()
	assert.Equal(t, "b.go::Bar", edge.To, "deferred work must run when the pass ends")
}

func TestResolveFileDefersBehindFullPass(t *testing.T) {
	assertDeferredUntilPassEnds(t, func(r *Resolver) { r.ResolveFile("a.go") })
}

func TestResolveFileAndIncomingDefersBehindFullPass(t *testing.T) {
	assertDeferredUntilPassEnds(t, func(r *Resolver) { r.ResolveFileAndIncoming("a.go") })
}

func TestResolveFilesAndIncomingDefersBehindFullPass(t *testing.T) {
	assertDeferredUntilPassEnds(t, func(r *Resolver) { r.ResolveFilesAndIncoming([]string{"a.go"}) })
}

func TestResolveIncomingForFileDefersBehindFullPass(t *testing.T) {
	assertDeferredUntilPassEnds(t, func(r *Resolver) { r.ResolveIncomingForFile("b.go") })
}

func TestResolveIncomingForNamesDefersBehindFullPass(t *testing.T) {
	assertDeferredUntilPassEnds(t, func(r *Resolver) { r.ResolveIncomingForNames([]string{"Bar"}, nil) })
}

func TestDeferredResolveIsReportedAsPending(t *testing.T) {
	g, _ := deferralGraph()
	r := New(g)
	endPass := r.beginFullPass()
	g.ResolveMutex().Lock()
	returned := make(chan struct{})
	go func() {
		r.ResolveFileAndIncoming("a.go")
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		g.ResolveMutex().Unlock()
		endPass()
		<-returned
		t.Fatal("per-file resolve waited for the whole-graph pass instead of deferring")
	}
	g.ResolveMutex().Unlock()
	require.Equal(t, 1, r.DeferredFileCount())
	endPass()
	assert.Equal(t, 0, r.DeferredFileCount())
}

func TestResolveFilesOutgoingDefersBehindFullPass(t *testing.T) {
	assertDeferredUntilPassEnds(t, func(r *Resolver) { r.ResolveFilesOutgoing([]string{"a.go"}) })
}

// runPassWithPerFileCallInside runs a real ResolveAllContext and, while the
// pass holds the mutex, makes a per-file call from another goroutine.
func runPassWithPerFileCallInside(t *testing.T, cancelPass bool) (*Resolver, *graph.Edge, error) {
	t.Helper()
	g, edge := deferralGraph()
	r := New(g)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var once sync.Once
	r.SetRetryStateBridge(func(RetryTakeOpts) (MasterRetryState, uint64) {
		once.Do(func() { callFromInsidePass(t, r, cancel, cancelPass) })
		return MasterRetryState{}, 0
	}, nil, nil, nil)
	_, err := r.ResolveAllContext(ctx)
	return r, edge, err
}

func callFromInsidePass(t *testing.T, r *Resolver, cancel context.CancelFunc, cancelPass bool) {
	t.Helper()
	{
		returned := make(chan struct{})
		go func() {
			r.ResolveFile("a.go")
			close(returned)
		}()
		select {
		case <-returned:
			assert.Equal(t, 1, r.DeferredFileCount(), "the call must be recorded while the pass runs")
		case <-time.After(2 * time.Second):
			t.Error("per-file resolve waited for a real whole-graph pass instead of deferring")
		}
		if cancelPass {
			cancel()
		}
	}
}

func TestResolveAllContextDefersPerFileCalls(t *testing.T) {
	r, edge, err := runPassWithPerFileCallInside(t, false)
	require.NoError(t, err)
	assert.Equal(t, 0, r.DeferredFileCount(), "the pass must drain what it deferred")
	assert.Equal(t, "b.go::Bar", edge.To)
}

func TestResolveAllContextCancelledStillRunsDeferredCalls(t *testing.T) {
	r, edge, err := runPassWithPerFileCallInside(t, true)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 0, r.DeferredFileCount())
	assert.Equal(t, "b.go::Bar", edge.To, "a pass that ends by cancel must still run the work it deferred")
}

// A pass that ends between a per-file call's failed TryLock and its decision to
// defer must not lose the call: it runs, because no pass is left to drain it.
func assertNotLostWhenPassEndsMidDecision(t *testing.T, call func(r *Resolver)) {
	t.Helper()
	g, edge := deferralGraph()
	r := New(g)
	endPass := r.beginFullPass()
	g.ResolveMutex().Lock()
	fired := false
	deferralRaceHook = func() {
		if fired {
			return
		}
		fired = true
		g.ResolveMutex().Unlock()
		endPass()
	}
	t.Cleanup(func() { deferralRaceHook = nil })

	call(r)

	require.True(t, fired, "the call never reached the deferral decision")
	assert.Equal(t, "b.go::Bar", edge.To, "a call racing the end of the pass was lost")
	assert.Equal(t, 0, r.DeferredFileCount())
}

func TestResolveFileSurvivesPassEndingMidDecision(t *testing.T) {
	assertNotLostWhenPassEndsMidDecision(t, func(r *Resolver) { r.ResolveFile("a.go") })
}

func TestResolveFileAndIncomingSurvivesPassEndingMidDecision(t *testing.T) {
	assertNotLostWhenPassEndsMidDecision(t, func(r *Resolver) { r.ResolveFileAndIncoming("a.go") })
}

func TestResolveFilesAndIncomingSurvivesPassEndingMidDecision(t *testing.T) {
	assertNotLostWhenPassEndsMidDecision(t, func(r *Resolver) { r.ResolveFilesAndIncoming([]string{"a.go"}) })
}

func TestResolveIncomingForFileSurvivesPassEndingMidDecision(t *testing.T) {
	assertNotLostWhenPassEndsMidDecision(t, func(r *Resolver) { r.ResolveIncomingForFile("b.go") })
}

func TestResolveIncomingForNamesSurvivesPassEndingMidDecision(t *testing.T) {
	assertNotLostWhenPassEndsMidDecision(t, func(r *Resolver) { r.ResolveIncomingForNames([]string{"Bar"}, nil) })
}

func TestResolveFilesOutgoingSurvivesPassEndingMidDecision(t *testing.T) {
	assertNotLostWhenPassEndsMidDecision(t, func(r *Resolver) { r.ResolveFilesOutgoing([]string{"a.go"}) })
}
