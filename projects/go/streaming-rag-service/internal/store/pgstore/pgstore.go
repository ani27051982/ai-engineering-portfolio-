// Author: Animesh Kumar Dubey

// Package pgstore is the PostgreSQL + pgvector Store. Keyword search runs as
// Postgres full-text search (tsvector, ts_rank_cd); vector search is a pgvector
// nearest neighbour query served by an HNSW index with cosine distance. Writes are
// single transactions: a document's chunks, its status and the tenant's revision
// change together or not at all.
package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Options configure the connection pool.
type Options struct {
	// Schema is put first on the search_path (tests and the eval isolate
	// themselves in their own schema). Empty means the server default.
	Schema   string
	MaxConns int32
	// EfSearch sets hnsw.ef_search per connection; it is raised per query when
	// more rows than that are requested.
	EfSearch int
}

// Store is a store.Store backed by PostgreSQL.
type Store struct {
	pool     *pgxpool.Pool
	efSearch int
}

var _ store.Store = (*Store)(nil)

// PoolConfig parses url (sslmode and the other libpq parameters are honoured) and
// applies opts.
func PoolConfig(url string, opts Options) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("pgstore: parse DATABASE_URL: %w", err)
	}
	if opts.MaxConns > 0 {
		cfg.MaxConns = opts.MaxConns
	}
	if opts.Schema != "" {
		if !validIdent(opts.Schema) {
			return nil, fmt.Errorf("pgstore: invalid schema name %q", opts.Schema)
		}
		cfg.ConnConfig.RuntimeParams["search_path"] = opts.Schema + ",public"
	}
	if opts.EfSearch > 0 {
		cfg.ConnConfig.RuntimeParams["hnsw.ef_search"] = strconv.Itoa(opts.EfSearch)
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = "ragsvc"
	return cfg, nil
}

// Open connects and pings.
func Open(ctx context.Context, url string, opts Options) (*Store, error) {
	cfg, err := PoolConfig(url, opts)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pgstore: ping: %w", err)
	}
	ef := opts.EfSearch
	if ef <= 0 {
		ef = 40 // pgvector's default
	}
	return &Store{pool: pool, efSearch: ef}, nil
}

// Pool exposes the pool (migrations, tests).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Kind implements store.Store.
func (s *Store) Kind() string { return "postgres" }

// Ping implements store.Store.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Close implements store.Store.
func (s *Store) Close() { s.pool.Close() }

const docCols = `tenant_id, doc_id, title, source, body, content_hash, metadata, status,
	coalesce(error, ''), chunk_count, coalesce(embedder, ''), created_at, updated_at, indexed_at`

func scanDoc(row pgx.Row) (domain.Document, error) {
	var d domain.Document
	var meta []byte
	err := row.Scan(&d.TenantID, &d.ID, &d.Title, &d.Source, &d.Body, &d.ContentHash, &meta, &d.Status,
		&d.Error, &d.ChunkCount, &d.Embedder, &d.CreatedAt, &d.UpdatedAt, &d.IndexedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, domain.ErrNotFound
	}
	if err != nil {
		return d, err
	}
	if err := json.Unmarshal(meta, &d.Metadata); err != nil {
		return d, fmt.Errorf("pgstore: metadata of %s: %w", d.ID, err)
	}
	if len(d.Metadata) == 0 {
		d.Metadata = nil
	}
	return d, nil
}

func metaJSON(m map[string]string) []byte {
	if m == nil {
		m = map[string]string{}
	}
	b, _ := json.Marshal(m) // a map[string]string always marshals
	return b
}

// PutDocument implements store.Store.
func (s *Store) PutDocument(ctx context.Context, doc domain.Document) (store.PutOutcome, domain.Document, error) {
	var outcome store.PutOutcome
	var out domain.Document
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO tenants (tenant_id) VALUES ($1) ON CONFLICT DO NOTHING`, doc.TenantID); err != nil {
			return err
		}
		for range 2 { // second pass only after losing an insert race
			var hash, status string
			err := tx.QueryRow(ctx, `SELECT content_hash, status FROM documents
				WHERE tenant_id = $1 AND doc_id = $2 FOR UPDATE`, doc.TenantID, doc.ID).Scan(&hash, &status)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
				d, err := scanDoc(tx.QueryRow(ctx, `INSERT INTO documents
					(tenant_id, doc_id, title, source, body, content_hash, metadata, status)
					VALUES ($1, $2, $3, $4, $5, $6, $7, 'queued')
					ON CONFLICT (tenant_id, doc_id) DO NOTHING
					RETURNING `+docCols,
					doc.TenantID, doc.ID, doc.Title, doc.Source, doc.Body, doc.ContentHash, metaJSON(doc.Metadata)))
				if errors.Is(err, domain.ErrNotFound) {
					continue // a concurrent insert won; lock its row instead
				}
				outcome, out = store.Created, d
				return err
			case err != nil:
				return err
			case hash == doc.ContentHash && status == domain.StatusIndexed:
				d, err := scanDoc(tx.QueryRow(ctx, `SELECT `+docCols+` FROM documents WHERE tenant_id = $1 AND doc_id = $2`,
					doc.TenantID, doc.ID))
				outcome, out = store.Unchanged, d
				return err
			default:
				d, err := scanDoc(tx.QueryRow(ctx, `UPDATE documents SET title = $3, source = $4, body = $5,
					content_hash = $6, metadata = $7, status = 'queued', error = NULL, updated_at = now()
					WHERE tenant_id = $1 AND doc_id = $2 RETURNING `+docCols,
					doc.TenantID, doc.ID, doc.Title, doc.Source, doc.Body, doc.ContentHash, metaJSON(doc.Metadata)))
				outcome, out = store.Updated, d
				return err
			}
		}
		return errors.New("pgstore: document insert kept conflicting")
	})
	return outcome, out, err
}

// GetDocument implements store.Store.
func (s *Store) GetDocument(ctx context.Context, tenant, id string) (domain.Document, error) {
	return scanDoc(s.pool.QueryRow(ctx, `SELECT `+docCols+` FROM documents WHERE tenant_id = $1 AND doc_id = $2`, tenant, id))
}

// ListDocuments implements store.Store; bodies are omitted.
func (s *Store) ListDocuments(ctx context.Context, tenant string) ([]domain.Document, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+strings.Replace(docCols, "body,", "'' AS body,", 1)+
		` FROM documents WHERE tenant_id = $1 ORDER BY doc_id`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []domain.Document{}
	for rows.Next() {
		d, err := scanDoc(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// DeleteDocument implements store.Store.
func (s *Store) DeleteDocument(ctx context.Context, tenant, id string) (int64, error) {
	var rev int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM documents WHERE tenant_id = $1 AND doc_id = $2`, tenant, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return domain.ErrNotFound
		}
		rev, err = bumpRevision(ctx, tx, tenant)
		return err
	})
	return rev, err
}

func bumpRevision(ctx context.Context, tx pgx.Tx, tenant string) (int64, error) {
	var rev int64
	err := tx.QueryRow(ctx, `INSERT INTO tenants (tenant_id, revision) VALUES ($1, 1)
		ON CONFLICT (tenant_id) DO UPDATE SET revision = tenants.revision + 1, updated_at = now()
		RETURNING revision`, tenant).Scan(&rev)
	return rev, err
}

// ReplaceChunks implements store.Store.
func (s *Store) ReplaceChunks(ctx context.Context, tenant, docID, contentHash, embedder string, chunks []domain.Chunk) (store.IndexResult, error) {
	var res store.IndexResult
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var hash, title string
		var meta []byte
		err := tx.QueryRow(ctx, `SELECT content_hash, title, metadata FROM documents
			WHERE tenant_id = $1 AND doc_id = $2 FOR UPDATE`, tenant, docID).Scan(&hash, &title, &meta)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrNotFound
		}
		if err != nil {
			return err
		}
		if hash != contentHash {
			return domain.ErrStale
		}
		var stored string
		err = tx.QueryRow(ctx, `SELECT value FROM index_meta WHERE key = 'embedder'`).Scan(&stored)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if stored != "" && len(chunks) > 0 && stored != embedderKey(embedder, len(chunks[0].Embedding)) {
			return fmt.Errorf("%w: index built with %s, got %s", domain.ErrDimension, stored, embedder)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM chunks WHERE tenant_id = $1 AND doc_id = $2`, tenant, docID); err != nil {
			return err
		}
		batch := &pgx.Batch{}
		for _, c := range chunks {
			batch.Queue(`INSERT INTO chunks (tenant_id, doc_id, ord, title, heading_path, heading, content,
				start_offset, end_offset, token_estimate, metadata, terms, embedding)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::vector)`,
				tenant, docID, c.Ord, title, nonNil(c.HeadingPath), c.Heading(), c.Text, c.Start, c.End, c.Tokens,
				meta, nonNil(textproc.UniqueTokens(c.IndexText())), pgvector.NewVector(c.Embedding).String())
		}
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return dimensionErr(err)
		}
		if _, err := tx.Exec(ctx, `UPDATE documents SET status = 'indexed', error = NULL, chunk_count = $3,
			embedder = $4, indexed_at = now(), updated_at = now() WHERE tenant_id = $1 AND doc_id = $2`,
			tenant, docID, len(chunks), embedder); err != nil {
			return err
		}
		rev, err := bumpRevision(ctx, tx, tenant)
		res = store.IndexResult{Revision: rev, Chunks: len(chunks)}
		return err
	})
	return res, err
}

func dimensionErr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && strings.Contains(pgErr.Message, "dimensions") {
		return fmt.Errorf("%w: %s", domain.ErrDimension, pgErr.Message)
	}
	return err
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// MarkFailed implements store.Store.
func (s *Store) MarkFailed(ctx context.Context, tenant, docID, contentHash, reason string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE documents SET status = 'failed', error = $4, updated_at = now()
		WHERE tenant_id = $1 AND doc_id = $2 AND content_hash = $3`, tenant, docID, contentHash, reason)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		if _, err := s.GetDocument(ctx, tenant, docID); err != nil {
			return err
		}
		return domain.ErrStale
	}
	return nil
}

// Revision implements store.Store.
func (s *Store) Revision(ctx context.Context, tenant string) (int64, error) {
	var rev int64
	err := s.pool.QueryRow(ctx, `SELECT revision FROM tenants WHERE tenant_id = $1`, tenant).Scan(&rev)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return rev, err
}

// Stats implements store.Store.
func (s *Store) Stats(ctx context.Context, tenant string) (store.Stats, error) {
	st := store.Stats{ByStatus: map[string]int{}}
	rows, err := s.pool.Query(ctx, `SELECT status, count(*), coalesce(sum(chunk_count) FILTER (WHERE status = 'indexed'), 0)
		FROM documents WHERE tenant_id = $1 GROUP BY status`, tenant)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var status string
		var n, chunks int
		if err := rows.Scan(&status, &n, &chunks); err != nil {
			rows.Close()
			return st, err
		}
		st.ByStatus[status] = n
		st.Documents += n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM chunks WHERE tenant_id = $1`, tenant).Scan(&st.Chunks); err != nil {
		return st, err
	}
	st.Revision, err = s.Revision(ctx, tenant)
	return st, err
}

const chunkCols = `doc_id, ord, title, heading_path, content, start_offset, end_offset, token_estimate, metadata, embedding::text`

func scanChunk(tenant string, row pgx.Row, extra ...any) (domain.Chunk, error) {
	var c domain.Chunk
	var meta []byte
	var vec string
	dest := append([]any{&c.DocID, &c.Ord, &c.Title, &c.HeadingPath, &c.Text, &c.Start, &c.End, &c.Tokens, &meta, &vec}, extra...)
	if err := row.Scan(dest...); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c, domain.ErrNotFound
		}
		return c, err
	}
	c.TenantID = tenant
	if err := json.Unmarshal(meta, &c.Metadata); err != nil {
		return c, err
	}
	if len(c.Metadata) == 0 {
		c.Metadata = nil
	}
	var v pgvector.Vector
	if err := v.Parse(vec); err != nil {
		return c, fmt.Errorf("pgstore: parse vector: %w", err)
	}
	c.Embedding = v.Slice()
	return c, nil
}

// filterSQL appends the metadata and document id conditions; args continue at next.
func filterSQL(f domain.Filter, args []any) (string, []any) {
	var b strings.Builder
	if len(f.Metadata) > 0 {
		args = append(args, metaJSON(f.Metadata))
		fmt.Fprintf(&b, " AND metadata @> $%d::jsonb", len(args))
	}
	if len(f.DocIDs) > 0 {
		args = append(args, f.DocIDs)
		fmt.Fprintf(&b, " AND doc_id = ANY($%d::text[])", len(args))
	}
	return b.String(), args
}

// OrTSQuery builds a to_tsquery input that ORs the query's words. Only
// [a-z0-9] survives, so no tsquery operator can be injected; stopwords are
// dropped here and Postgres stems with its English dictionary.
func OrTSQuery(query string) string {
	seen := map[string]bool{}
	var terms []string
	for _, w := range textproc.Words(query) {
		if textproc.IsStopword(w) || seen[w] {
			continue
		}
		clean := strings.Map(func(r rune) rune {
			if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
				return r
			}
			return -1
		}, w)
		if clean == "" {
			continue
		}
		seen[w] = true
		terms = append(terms, clean)
	}
	return strings.Join(terms, " | ")
}

// KeywordSearch implements store.Store with ts_rank_cd (normalisation 1: divide
// by 1 + log of the document length).
func (s *Store) KeywordSearch(ctx context.Context, tenant, query string, k int, f domain.Filter) ([]domain.Hit, error) {
	tsq := OrTSQuery(query)
	if tsq == "" || k <= 0 {
		return nil, nil
	}
	cond, args := filterSQL(f, []any{tenant, tsq})
	args = append(args, k)
	sql := `SELECT ` + chunkCols + `, ts_rank_cd(tsv, q, 1) AS score
		FROM chunks, to_tsquery('english', $2) AS q
		WHERE tenant_id = $1 AND tsv @@ q` + cond + `
		ORDER BY score DESC, doc_id, ord LIMIT $` + strconv.Itoa(len(args))
	return s.searchRows(ctx, tenant, sql, args, false)
}

// VectorSearch implements store.Store. The ORDER BY on the distance operator is
// what lets the planner use the HNSW index.
func (s *Store) VectorSearch(ctx context.Context, tenant string, vec []float32, k int, f domain.Filter) ([]domain.Hit, error) {
	if k <= 0 {
		return nil, nil
	}
	cond, args := filterSQL(f, []any{tenant, pgvector.NewVector(vec).String()})
	args = append(args, k)
	sql := `SELECT ` + chunkCols + `, 1 - (embedding <=> $2::vector) AS score
		FROM chunks WHERE tenant_id = $1` + cond + `
		ORDER BY embedding <=> $2::vector, doc_id, ord LIMIT $` + strconv.Itoa(len(args))
	if k > s.efSearch {
		// ef_search bounds how many rows the index scan can return
		var hits []domain.Hit
		err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SELECT set_config('hnsw.ef_search', $1, true)`, strconv.Itoa(k)); err != nil {
				return err
			}
			var err error
			hits, err = searchRows(ctx, tx, tenant, sql, args, true)
			return err
		})
		return hits, err
	}
	return s.searchRows(ctx, tenant, sql, args, true)
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (s *Store) searchRows(ctx context.Context, tenant, sql string, args []any, vector bool) ([]domain.Hit, error) {
	return searchRows(ctx, s.pool, tenant, sql, args, vector)
}

func searchRows(ctx context.Context, q querier, tenant, sql string, args []any, vector bool) ([]domain.Hit, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hits []domain.Hit
	for rows.Next() {
		var score float64
		c, err := scanChunk(tenant, rows, &score)
		if err != nil {
			return nil, err
		}
		sig := &domain.Signal{Rank: len(hits) + 1, Score: score}
		h := domain.Hit{Chunk: c, Score: score}
		if vector {
			h.Vector = sig
		} else {
			h.Keyword = sig
		}
		hits = append(hits, h)
	}
	return hits, rows.Err()
}

// TermStats implements store.Store, counting document frequencies in SQL over the
// terms column (GIN indexed), which holds the same tokens as the in-memory BM25.
func (s *Store) TermStats(ctx context.Context, tenant string, terms []string) (store.TermStats, error) {
	ts := store.TermStats{DF: map[string]int{}}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM chunks WHERE tenant_id = $1`, tenant).Scan(&ts.N); err != nil {
		return ts, err
	}
	if len(terms) == 0 {
		return ts, nil
	}
	rows, err := s.pool.Query(ctx, `SELECT t, (SELECT count(*) FROM chunks c WHERE c.tenant_id = $1 AND c.terms @> ARRAY[t])
		FROM unnest($2::text[]) AS t`, tenant, terms)
	if err != nil {
		return ts, err
	}
	defer rows.Close()
	for rows.Next() {
		var t string
		var n int
		if err := rows.Scan(&t, &n); err != nil {
			return ts, err
		}
		ts.DF[t] = n
	}
	return ts, rows.Err()
}

// Chunk implements store.Store.
func (s *Store) Chunk(ctx context.Context, tenant, docID string, ord int) (domain.Chunk, error) {
	return scanChunk(tenant, s.pool.QueryRow(ctx, `SELECT `+chunkCols+` FROM chunks
		WHERE tenant_id = $1 AND doc_id = $2 AND ord = $3`, tenant, docID, ord))
}

func embedderKey(name string, dim int) string { return fmt.Sprintf("%s|%d", name, dim) }

// EnsureEmbedder implements store.Store. On an empty chunks table it records the
// embedder and, if the dimension differs from the column's, retypes the column
// (Postgres rebuilds the HNSW index). With stored chunks a different embedder is
// refused: mixing vector spaces would make similarity meaningless.
func (s *Store) EnsureEmbedder(ctx context.Context, name string, dim int) error {
	want := embedderKey(name, dim)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7042026002)`); err != nil {
			return err
		}
		var stored string
		err := tx.QueryRow(ctx, `SELECT value FROM index_meta WHERE key = 'embedder'`).Scan(&stored)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if stored == want {
			return nil
		}
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM chunks`).Scan(&n); err != nil {
			return err
		}
		if n > 0 {
			if stored == "" {
				stored = "an unrecorded embedder"
			}
			return fmt.Errorf("%w: %d chunks were embedded with %s, configured %s; re-index into an empty database",
				domain.ErrDimension, n, stored, want)
		}
		var colType string
		if err := tx.QueryRow(ctx, `SELECT format_type(atttypid, atttypmod) FROM pg_attribute
			WHERE attrelid = 'chunks'::regclass AND attname = 'embedding'`).Scan(&colType); err != nil {
			return err
		}
		if colType != fmt.Sprintf("vector(%d)", dim) {
			if dim > 2000 {
				return fmt.Errorf("%w: pgvector HNSW indexes at most 2000 dimensions, got %d", domain.ErrDimension, dim)
			}
			if _, err := tx.Exec(ctx, fmt.Sprintf(`ALTER TABLE chunks ALTER COLUMN embedding TYPE vector(%d)`, dim)); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO index_meta (key, value) VALUES ('embedder', $1)
			ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, want)
		return err
	})
}

func validIdent(s string) bool {
	if s == "" || len(s) > 63 {
		return false
	}
	for i, r := range s {
		if r == '_' || r >= 'a' && r <= 'z' || i > 0 && r >= '0' && r <= '9' {
			continue
		}
		return false
	}
	return true
}
