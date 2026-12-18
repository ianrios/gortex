package resolver

import (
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
