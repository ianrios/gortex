package store_sqlite

import (
	"context"

	"github.com/zzet/gortex/internal/graph"
)

// The name filter and +view_gen steer the planner to nodes_by_repo_language_name, so an absent language is a seek, not a repo scan.
const repoHasLanguageSQL = `SELECT EXISTS(
 SELECT 1 FROM nodes
 WHERE repo_prefix = ? AND language = ? AND name <> '' AND kind <> ?
   AND (kind <> ? OR data_class IS NOT 'content') AND +view_gen = ?
 )`

// RepoHasLanguageContext answers the existence question with the node
// exclusions of RepoLanguageFileCounts, counting only named nodes, without
// grouping every file/language.
// Cancellation and read errors are distinct from an absent language.
func (s *Store) RepoHasLanguageContext(ctx context.Context, repoPrefix, language string) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if language == "" {
		return false, nil
	}
	var present bool
	err := s.db.QueryRowContext(ctx, repoHasLanguageSQL, repoPrefix, language, string(graph.KindModule), string(graph.KindDoc), s.viewGen).Scan(&present)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return present, nil
}
