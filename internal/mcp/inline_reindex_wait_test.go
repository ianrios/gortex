package mcp

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zzet/gortex/internal/indexer"
)

// With no watcher ticket, the committed file is reconciled directly. That
// reconcile can queue behind a whole-graph pass for longer than the tool
// deadline, so the call answers pending after the publication wait.
func assertInlineReindexDoesNotHoldTheCall(t *testing.T, admit func(s *Server) sourceMutationAdmission) {
	t.Helper()
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	finished := make(chan struct{})
	s := &Server{mutationReindexWait: 50 * time.Millisecond}
	s.reindexFileOverride = func(string) *indexer.IndexResult {
		started <- struct{}{}
		<-release
		close(finished)
		return &indexer.IndexResult{}
	}

	begun := time.Now()
	outcome := s.awaitSourceMutations(context.Background(), admit(s))
	elapsed := time.Since(begun)

	<-started
	assert.True(t, outcome.Pending, "a reconcile still queued must be reported pending")
	assert.Less(t, elapsed, 5*time.Second, "the call must not wait for the queued reconcile")
	close(release)
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		require.Fail(t, "the reconcile must keep running after the call returns")
	}
}

func TestInlineReindexPendingDoesNotHoldWriteCall(t *testing.T) {
	assertInlineReindexDoesNotHoldTheCall(t, func(*Server) sourceMutationAdmission {
		return sourceMutationAdmission{inlinePath: "x.go"}
	})
}

func TestInlineMoveReindexPendingDoesNotHoldCall(t *testing.T) {
	assertInlineReindexDoesNotHoldTheCall(t, func(s *Server) sourceMutationAdmission {
		return sourceMutationAdmission{
			inlinePath: "x.go",
			move:       &moveObservation{server: s, records: map[string]*mutationCommitRecord{}},
		}
	})
}

func TestInlineReindexThatFinishesInTimeIsReindexed(t *testing.T) {
	s := &Server{mutationReindexWait: time.Minute}
	s.reindexFileOverride = func(string) *indexer.IndexResult { return &indexer.IndexResult{} }
	outcome := s.awaitSourceMutations(context.Background(), sourceMutationAdmission{inlinePath: "x.go"})
	assert.True(t, outcome.Reindexed)
	assert.False(t, outcome.Pending)
}
