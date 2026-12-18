package mcp

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	mcplib "github.com/mark3labs/mcp-go/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func countDispatchRetentions(t *testing.T) *atomic.Int64 {
	t.Helper()
	var retained atomic.Int64
	original := retainDispatchCompletion
	retainDispatchCompletion = func(ctx context.Context) func() {
		retained.Add(1)
		return original(ctx)
	}
	t.Cleanup(func() { retainDispatchCompletion = original })
	return &retained
}

func registerCommitThenBlockTool(srv *Server, name string, commit bool, release <-chan struct{}) {
	srv.addTool(
		mcplib.NewTool(name, mcplib.WithDescription("test-only tool that commits then waits for the graph")),
		func(ctx context.Context, _ mcplib.CallToolRequest) (*mcplib.CallToolResult, error) {
			if commit {
				mutationCommitNoteFrom(ctx).observe(&mutationCommitRecord{
					kind: physicalMutationCommit, disk: mutationDiskCommitted, commitSeq: 1,
				})
			}
			<-release
			return mcplib.NewToolResultText("late"), nil
		},
	)
}

// An edit whose bytes are on disk has only graph refresh left. Its abandoned
// handler must not stay charged to the dispatcher's mutating lane.
func TestAbandonedCommittedEditReleasesDispatchSlotAtDeadline(t *testing.T) {
	srv, _ := setupTestServer(t)
	srv.ToolCallTimeout = 50 * time.Millisecond
	retained := countDispatchRetentions(t)
	release := make(chan struct{})
	defer close(release)
	registerCommitThenBlockTool(srv, "test_commits_then_waits", true, release)

	res := callToolByName(t, srv, context.Background(), "test_commits_then_waits", nil)
	require.True(t, res.IsError)
	assert.Contains(t, toolText(res), "COMMITTED")
	assert.Zero(t, retained.Load(), "a committed edit's graph wait must not hold dispatcher capacity")
}

// A read that is abandoned mid-scan still reads the store, so it keeps its
// charge against the dispatcher's drain bound.
func TestAbandonedUncommittedCallKeepsDispatchCharge(t *testing.T) {
	srv, _ := setupTestServer(t)
	srv.ToolCallTimeout = 50 * time.Millisecond
	retained := countDispatchRetentions(t)
	release := make(chan struct{})
	defer close(release)
	registerCommitThenBlockTool(srv, "test_reads_then_waits", false, release)

	res := callToolByName(t, srv, context.Background(), "test_reads_then_waits", nil)
	require.True(t, res.IsError)
	assert.Equal(t, int64(1), retained.Load())
}

// The caller-cancel arm shares the release: a client that hangs up after the
// bytes are on disk must not leave the handler charged to the dispatcher.
func TestCancelledCommittedEditReleasesDispatchSlot(t *testing.T) {
	srv, _ := setupTestServer(t)
	srv.ToolCallTimeout = 10 * time.Second
	retained := countDispatchRetentions(t)
	release := make(chan struct{})
	defer close(release)
	committed := make(chan struct{})
	srv.addTool(
		mcplib.NewTool("test_commits_then_caller_leaves", mcplib.WithDescription("test-only")),
		func(ctx context.Context, _ mcplib.CallToolRequest) (*mcplib.CallToolResult, error) {
			mutationCommitNoteFrom(ctx).observe(&mutationCommitRecord{
				kind: physicalMutationCommit, disk: mutationDiskCommitted, commitSeq: 1,
			})
			close(committed)
			<-release
			return mcplib.NewToolResultText("late"), nil
		},
	)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-committed
		cancel()
	}()
	tool := srv.MCPServer().GetTool("test_commits_then_caller_leaves")
	require.NotNil(t, tool)
	_, err := tool.Handler(ctx, mcplib.CallToolRequest{
		Params: mcplib.CallToolParams{Name: "test_commits_then_caller_leaves"},
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, retained.Load(), "a committed edit abandoned by its caller must not hold dispatcher capacity")
}

func registerPartialCommitTool(srv *Server, name string, committed chan<- struct{}, release <-chan struct{}) {
	srv.addTool(
		mcplib.NewTool(name, mcplib.WithDescription("test-only multi-file edit")),
		func(ctx context.Context, _ mcplib.CallToolRequest) (*mcplib.CallToolResult, error) {
			note := mutationCommitNoteFrom(ctx)
			note.observe(&mutationCommitRecord{kind: physicalMutationCommit, disk: mutationDiskCommitted, commitSeq: 1})
			note.observe(&mutationCommitRecord{kind: physicalMutationCommit, disk: mutationDiskInFlight})
			if committed != nil {
				close(committed)
			}
			<-release
			return mcplib.NewToolResultText("late"), nil
		},
	)
}

// One file written and a second write still running is physical work, not
// graph refresh: the call keeps its dispatcher charge.
func TestAbandonedPartlyCommittedEditKeepsDispatchCharge(t *testing.T) {
	srv, _ := setupTestServer(t)
	srv.ToolCallTimeout = 50 * time.Millisecond
	retained := countDispatchRetentions(t)
	release := make(chan struct{})
	defer close(release)
	registerPartialCommitTool(srv, "test_partial_commit_deadline", nil, release)

	res := callToolByName(t, srv, context.Background(), "test_partial_commit_deadline", nil)
	require.True(t, res.IsError)
	assert.Equal(t, int64(1), retained.Load())
}

func TestCancelledPartlyCommittedEditKeepsDispatchCharge(t *testing.T) {
	srv, _ := setupTestServer(t)
	srv.ToolCallTimeout = 10 * time.Second
	retained := countDispatchRetentions(t)
	release := make(chan struct{})
	defer close(release)
	committed := make(chan struct{})
	registerPartialCommitTool(srv, "test_partial_commit_cancel", committed, release)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-committed
		cancel()
	}()
	tool := srv.MCPServer().GetTool("test_partial_commit_cancel")
	require.NotNil(t, tool)
	_, err := tool.Handler(ctx, mcplib.CallToolRequest{
		Params: mcplib.CallToolParams{Name: "test_partial_commit_cancel"},
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int64(1), retained.Load())
}
