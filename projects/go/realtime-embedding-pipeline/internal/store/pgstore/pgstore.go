// Author: Animesh Kumar Dubey

// Package pgstore is the PostgreSQL store: entities, chunks and versions in
// tables keyed by tenant first, pgvector HNSW indexes on the chunk and entity
// vectors, and an idempotent Apply that writes an entity version, its chunks
// and its history row in one transaction under a row lock.
package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/migrate"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/migrations"
)

// Store is the PostgreSQL store.
type Store struct {
	Pool     *pgxpool.Pool
	EfSearch int
}

// opTimeout bounds every query and every index write. A database host that
// vanishes without closing its connections would otherwise block the caller for
// as long as the kernel keeps retransmitting.
const opTimeout = 30 * time.Second

// permanent marks an error that the same record would cause again: PostgreSQL
// refused the data itself (class 22, data exception, and 23, constraint
// violation; 54, a value over a server limit). Everything else, a lost
// connection, a failover, a full disk, a deadlock, is the database's state.
// 22000 stays retryable: pgvector reports vectors of the wrong dimension with it,
// which is a configuration mistake and not the record's.
func permanent(err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) && len(pe.Code) == 5 && pe.Code != "22000" {
		switch pe.Code[:2] {
		case "22", "23", "54":
			return retry.Permanent(err)
		}
	}
	return err
}

var _ store.Store = (*Store)(nil)

// Options configure Open.
type Options struct {
	URL      string
	Schema   string // search_path; empty for the default
	MaxConns int32
	Migrate  bool
	EfSearch int
}

// Open connects (sslmode comes from the URL), optionally migrates, and pings.
func Open(ctx context.Context, o Options) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(o.URL)
	if err != nil {
		return nil, fmt.Errorf("pgstore: %w", err)
	}
	if o.MaxConns > 0 {
		cfg.MaxConns = o.MaxConns
	}
	if o.Schema != "" {
		cfg.ConnConfig.RuntimeParams["search_path"] = o.Schema + ",public"
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = "embedpipe"
	if cfg.ConnConfig.ConnectTimeout == 0 {
		cfg.ConnConfig.ConnectTimeout = 10 * time.Second
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("pgstore: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pgstore: ping: %w", err)
	}
	s := &Store{Pool: pool, EfSearch: max(o.EfSearch, 40)}
	if o.Migrate {
		if _, err := s.Migrate(ctx); err != nil {
			pool.Close()
			return nil, err
		}
	}
	return s, nil
}

// Migrate applies the embedded migrations.
func (s *Store) Migrate(ctx context.Context) ([]int, error) {
	ms, err := migrate.Load(migrations.FS)
	if err != nil {
		return nil, err
	}
	return migrate.Apply(ctx, s.Pool, ms)
}

// Kind implements store.Store.
func (s *Store) Kind() string { return "postgres" }

// Ping implements store.Store.
func (s *Store) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	return s.Pool.Ping(ctx)
}

// Close implements store.Store.
func (s *Store) Close() { s.Pool.Close() }

// CheckEmbedder implements store.Store. The vector columns are created with
// 384 dimensions (the stand-in); another dimension retypes them, which is
// allowed only while nothing is stored.
func (s *Store) CheckEmbedder(ctx context.Context, name string, dim int) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `LOCK TABLE index_meta IN EXCLUSIVE MODE`); err != nil {
			return err
		}
		var stored, storedDim string
		err := tx.QueryRow(ctx, `SELECT
			coalesce((SELECT value FROM index_meta WHERE key = 'embedder'), ''),
			coalesce((SELECT value FROM index_meta WHERE key = 'dim'), '')`).Scan(&stored, &storedDim)
		if err != nil {
			return err
		}
		want := fmt.Sprint(dim)
		if stored == name && storedDim == want {
			return nil
		}
		var n int64
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM entity_chunks`).Scan(&n); err != nil {
			return err
		}
		if stored != "" && n > 0 {
			return fmt.Errorf("pgstore: the index was built with %s (%s dimensions), not %s (%d); start from an empty index",
				stored, storedDim, name, dim)
		}
		var cur int
		if err := tx.QueryRow(ctx, `SELECT atttypmod FROM pg_attribute
			WHERE attrelid = 'entity_chunks'::regclass AND attname = 'embedding'`).Scan(&cur); err != nil {
			return err
		}
		if cur != dim {
			for _, q := range []string{
				`DROP INDEX IF EXISTS entity_chunks_embedding_idx`,
				`DROP INDEX IF EXISTS entities_embedding_idx`,
				`UPDATE entities SET embedding = NULL`,
				fmt.Sprintf(`ALTER TABLE entity_chunks ALTER COLUMN embedding TYPE vector(%d)`, dim),
				fmt.Sprintf(`ALTER TABLE entities ALTER COLUMN embedding TYPE vector(%d)`, dim),
				`CREATE INDEX entity_chunks_embedding_idx ON entity_chunks USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64)`,
				`CREATE INDEX entities_embedding_idx ON entities USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64)`,
			} {
				if _, err := tx.Exec(ctx, q); err != nil {
					return fmt.Errorf("pgstore: retype vectors to %d dimensions: %w", dim, err)
				}
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO index_meta (key, value) VALUES ('embedder', $1), ('dim', $2)
			ON CONFLICT (key) DO UPDATE SET value = excluded.value`, name, want)
		return err
	})
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// Apply implements store.Store.
func (s *Store) Apply(ctx context.Context, rec domain.IndexRecord) (domain.ApplyResult, error) {
	if rec.TenantID == "" || rec.EntityID == "" || rec.Version < 1 {
		return domain.ApplyResult{}, retry.Permanent(errors.New("pgstore: record without tenant, entity id or version"))
	}
	if !rec.Deleted() && len(rec.Chunks) != len(rec.Vectors) {
		return domain.ApplyResult{}, retry.Permanent(fmt.Errorf("pgstore: %d chunks but %d vectors", len(rec.Chunks), len(rec.Vectors)))
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	var res domain.ApplyResult
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		var prev int64
		err := tx.QueryRow(ctx, `SELECT version FROM entities WHERE tenant_id = $1 AND entity_id = $2 FOR UPDATE`,
			rec.TenantID, rec.EntityID).Scan(&prev)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		res.Previous = prev
		if prev >= rec.Version {
			return nil // this or a newer version is already stored
		}
		// FOR UPDATE locks nothing when the row does not exist yet, so two first
		// versions can race to insert it: every write below is conditional on
		// the stored version being older, and one that changes no row lost.
		if rec.Deleted() {
			// a delete of an entity never seen keeps a tombstone, so that a late
			// create of an older version is still rejected
			tag, err := tx.Exec(ctx, `INSERT INTO entities (tenant_id, entity_id, kind, version, deleted, source_ts)
				VALUES ($1, $2, $3, $4, true, $5)
				ON CONFLICT (tenant_id, entity_id) DO UPDATE SET version = excluded.version, deleted = true,
					embedding = NULL, chunk_count = 0, source_ts = excluded.source_ts, indexed_at = now(),
					title = '', body = '', product = '', status = '', priority = '', channel = '', tags = '{}',
					category = '', sentiment = '', summary = '', enrichment = '{}', content_hash = '', embedder = ''
				WHERE entities.version < excluded.version`,
				rec.TenantID, rec.EntityID, rec.Kind, rec.Version, rec.SourceTime)
			if err != nil || tag.RowsAffected() == 0 {
				return err
			}
			res.Applied = true
			if _, err := tx.Exec(ctx, `DELETE FROM entity_chunks WHERE tenant_id = $1 AND entity_id = $2`,
				rec.TenantID, rec.EntityID); err != nil {
				return err
			}
			// what the deleted text said goes from the history too; its versions, labels and times stay
			if _, err := tx.Exec(ctx, `UPDATE entity_versions SET title = '', summary = ''
				WHERE tenant_id = $1 AND entity_id = $2 AND (title <> '' OR summary <> '')`,
				rec.TenantID, rec.EntityID); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO entity_versions (tenant_id, entity_id, version, op, event_id, source_ts)
				VALUES ($1, $2, $3, 'd', $4, $5) ON CONFLICT DO NOTHING`,
				rec.TenantID, rec.EntityID, rec.Version, rec.EventID, rec.SourceTime); err != nil {
				return err
			}
			return announce(ctx, tx, rec)
		}
		st, e := rec.State, rec.Enrichment
		enr, err := json.Marshal(map[string]any{"source": e.Source, "model": e.Model, "pii": e.PII, "error": e.Error})
		if err != nil {
			return err
		}
		tags := st.Tags
		if tags == nil {
			tags = []string{}
		}
		var vec any
		if len(rec.EntityVector) > 0 {
			vec = pgvector.NewVector(rec.EntityVector)
		}
		tag, err := tx.Exec(ctx, `INSERT INTO entities (tenant_id, entity_id, kind, version, deleted, title, body, product,
				status, priority, channel, tags, category, sentiment, summary, enrichment, content_hash, chunk_count,
				embedder, embedding, created_at, updated_at, source_ts, indexed_at)
			VALUES ($1, $2, $3, $4, false, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, now())
			ON CONFLICT (tenant_id, entity_id) DO UPDATE SET kind = excluded.kind, version = excluded.version,
				deleted = false, title = excluded.title, body = excluded.body, product = excluded.product,
				status = excluded.status, priority = excluded.priority, channel = excluded.channel, tags = excluded.tags,
				category = excluded.category, sentiment = excluded.sentiment, summary = excluded.summary,
				enrichment = excluded.enrichment, content_hash = excluded.content_hash, chunk_count = excluded.chunk_count,
				embedder = excluded.embedder, embedding = excluded.embedding, created_at = excluded.created_at,
				updated_at = excluded.updated_at, source_ts = excluded.source_ts, indexed_at = now()
			WHERE entities.version < excluded.version`,
			rec.TenantID, rec.EntityID, rec.Kind, rec.Version, st.Title, st.Body, st.Product, st.Status, st.Priority,
			st.Channel, tags, e.Category, e.Sentiment, e.Summary, enr, rec.ContentHash, len(rec.Chunks), rec.Embedder,
			vec, nullTime(st.CreatedAt), nullTime(st.UpdatedAt), rec.SourceTime)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		res.Applied = true
		if _, err := tx.Exec(ctx, `DELETE FROM entity_chunks WHERE tenant_id = $1 AND entity_id = $2`,
			rec.TenantID, rec.EntityID); err != nil {
			return err
		}
		if len(rec.Chunks) > 0 {
			// one round trip for all chunks; vectors travel as text and are cast by the server
			ords, texts, tokens, vecs := make([]int32, len(rec.Chunks)), make([]string, len(rec.Chunks)),
				make([]int32, len(rec.Chunks)), make([]string, len(rec.Chunks))
			for i, c := range rec.Chunks {
				ords[i], texts[i], tokens[i] = int32(c.Ord), c.Text, int32(c.Tokens)
				vecs[i] = pgvector.NewVector(rec.Vectors[i]).String()
			}
			if _, err := tx.Exec(ctx, `INSERT INTO entity_chunks (tenant_id, entity_id, ord, kind, category, sentiment,
					updated_at, content, tokens, embedding)
				SELECT $1, $2, c.ord, $3, $4, $5, $6, c.content, c.tokens, c.embedding::vector
				FROM unnest($7::int[], $8::text[], $9::int[], $10::text[]) AS c(ord, content, tokens, embedding)`,
				rec.TenantID, rec.EntityID, rec.Kind, e.Category, e.Sentiment, nullTime(st.UpdatedAt),
				ords, texts, tokens, vecs); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO entity_versions (tenant_id, entity_id, version, op, title, status, category,
				sentiment, summary, content_hash, event_id, source_ts)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT DO NOTHING`,
			rec.TenantID, rec.EntityID, rec.Version, rec.Op, st.Title, st.Status, e.Category, e.Sentiment, e.Summary,
			rec.ContentHash, rec.EventID, rec.SourceTime); err != nil {
			return err
		}
		return announce(ctx, tx, rec)
	})
	if err != nil {
		return domain.ApplyResult{}, fmt.Errorf("pgstore: apply %s v%d: %w", rec.EntityID, rec.Version, permanent(err))
	}
	return res, nil
}

// announce notes, in the transaction of the write, that it must be published.
func announce(ctx context.Context, tx pgx.Tx, rec domain.IndexRecord) error {
	_, err := tx.Exec(ctx, `INSERT INTO index_announcements (tenant_id, entity_id, version, event)
		VALUES ($1, $2, $3, $4) ON CONFLICT (tenant_id, entity_id, version) DO UPDATE SET event = excluded.event`,
		rec.TenantID, rec.EntityID, rec.Version, rec.Announcement(time.Now()))
	return err
}

// Unannounced implements store.Store.
func (s *Store) Unannounced(ctx context.Context, tenant, id string) ([]domain.Announcement, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	rows, err := s.Pool.Query(ctx, `SELECT event FROM index_announcements WHERE tenant_id = $1 AND entity_id = $2
		ORDER BY version`, tenant, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[domain.Announcement])
}

// Announced implements store.Store in one statement.
func (s *Store) Announced(ctx context.Context, as ...domain.Announcement) error {
	if len(as) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	tenants, ids, versions := make([]string, len(as)), make([]string, len(as)), make([]int64, len(as))
	for i, a := range as {
		tenants[i], ids[i], versions[i] = a.TenantID, a.EntityID, a.Version
	}
	_, err := s.Pool.Exec(ctx, `DELETE FROM index_announcements a
		USING unnest($1::text[], $2::text[], $3::bigint[]) AS d(tenant_id, entity_id, version)
		WHERE a.tenant_id = d.tenant_id AND a.entity_id = d.entity_id AND a.version <= d.version`, tenants, ids, versions)
	return err
}

// Version implements store.Store.
func (s *Store) Version(ctx context.Context, tenant, id string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	var v int64
	err := s.Pool.QueryRow(ctx, `SELECT version FROM entities WHERE tenant_id = $1 AND entity_id = $2`, tenant, id).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return v, err
}

const entityCols = `tenant_id, entity_id, kind, version, deleted, title, body, product, status, priority, channel, tags,
	category, sentiment, summary, enrichment, content_hash, chunk_count, embedder,
	coalesce(created_at, 'epoch'::timestamptz), coalesce(updated_at, 'epoch'::timestamptz), source_ts, indexed_at`

func scanEntity(row pgx.Row) (domain.Entity, error) {
	var e domain.Entity
	var enr []byte
	err := row.Scan(&e.TenantID, &e.EntityID, &e.Kind, &e.Version, &e.Deleted, &e.Title, &e.Body, &e.Product, &e.Status,
		&e.Priority, &e.Channel, &e.Tags, &e.Category, &e.Sentiment, &e.Summary, &enr, &e.ContentHash, &e.ChunkCount,
		&e.Embedder, &e.CreatedAt, &e.UpdatedAt, &e.SourceTime, &e.IndexedAt)
	if err != nil {
		return e, err
	}
	var m struct {
		Source string         `json:"source"`
		Model  string         `json:"model"`
		PII    map[string]int `json:"pii"`
	}
	if json.Unmarshal(enr, &m) == nil {
		e.EnrichmentSource, e.EnrichmentModel, e.PII = m.Source, m.Model, m.PII
	}
	for _, t := range []*time.Time{&e.CreatedAt, &e.UpdatedAt, &e.SourceTime, &e.IndexedAt} {
		if t.Unix() == 0 {
			*t = time.Time{}
		}
		*t = t.UTC()
	}
	if len(e.Tags) == 0 {
		e.Tags = nil
	}
	if e.Deleted { // a replica of the previous version may have left the text in the row
		e.EraseText()
	}
	return e, nil
}

// Get implements store.Store.
func (s *Store) Get(ctx context.Context, tenant, id string) (domain.Entity, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	e, err := scanEntity(s.Pool.QueryRow(ctx, `SELECT `+entityCols+` FROM entities WHERE tenant_id = $1 AND entity_id = $2`, tenant, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return e, domain.ErrNotFound
	}
	return e, err
}

// EntityVector implements store.Store.
func (s *Store) EntityVector(ctx context.Context, tenant, id string) ([]float32, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	var v pgvector.Vector
	err := s.Pool.QueryRow(ctx, `SELECT embedding FROM entities
		WHERE tenant_id = $1 AND entity_id = $2 AND NOT deleted AND embedding IS NOT NULL`, tenant, id).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	return v.Slice(), err
}

// History implements store.Store (newest first).
func (s *Store) History(ctx context.Context, tenant, id string, limit int) ([]domain.VersionEntry, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.Pool.Query(ctx, `SELECT version, op, title, status, category, sentiment, summary, content_hash, event_id,
			source_ts, applied_at FROM entity_versions WHERE tenant_id = $1 AND entity_id = $2
		ORDER BY version DESC LIMIT $3`, tenant, id, limit)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (domain.VersionEntry, error) {
		var v domain.VersionEntry
		err := r.Scan(&v.Version, &v.Op, &v.Title, &v.Status, &v.Category, &v.Sentiment, &v.Summary, &v.ContentHash,
			&v.EventID, &v.SourceTime, &v.AppliedAt)
		v.SourceTime, v.AppliedAt = v.SourceTime.UTC(), v.AppliedAt.UTC()
		v.LagMS = v.AppliedAt.Sub(v.SourceTime).Milliseconds()
		return v, err
	})
	if err != nil {
		return nil, err
	}
	erased := false
	for i := range out { // newest first; a delete by a replica of the previous version left the older text
		if erased {
			out[i].Title, out[i].Summary = "", ""
		}
		erased = erased || out[i].Op == domain.OpDelete
	}
	if len(out) == 0 {
		if _, err := s.Get(ctx, tenant, id); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// List implements store.Store (newest updated first).
func (s *Store) List(ctx context.Context, tenant string, q domain.ListQuery) ([]domain.Entity, int, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	where := `tenant_id = $1 AND ($2 = '' OR kind = $2) AND ($3 OR NOT deleted)`
	var total int
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM entities WHERE `+where, tenant, q.Kind, q.IncludeDeleted).Scan(&total); err != nil {
		return nil, 0, err
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 1000
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+entityCols+` FROM entities WHERE `+where+`
		ORDER BY updated_at DESC NULLS LAST, entity_id LIMIT $4 OFFSET $5`, tenant, q.Kind, q.IncludeDeleted, limit, max(q.Offset, 0))
	if err != nil {
		return nil, 0, err
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (domain.Entity, error) { return scanEntity(r) })
	return out, total, err
}

// filterSQL appends the filter's conditions on table alias a, starting at parameter n.
func filterSQL(a string, f domain.Filter, args []any) (string, []any) {
	var conds []string
	add := func(cond string, v any) {
		args = append(args, v)
		conds = append(conds, strings.ReplaceAll(cond, "?", fmt.Sprintf("$%d", len(args))))
	}
	if len(f.Kinds) > 0 {
		add(a+".kind = ANY(?)", f.Kinds)
	}
	if f.Category != "" {
		add(a+".category = ?", f.Category)
	}
	if f.Sentiment != "" {
		add(a+".sentiment = ?", f.Sentiment)
	}
	if !f.From.IsZero() {
		add(a+".updated_at >= ?", f.From)
	}
	if !f.To.IsZero() {
		add(a+".updated_at < ?", f.To)
	}
	if f.ExcludeID != "" {
		add(a+".entity_id <> ?", f.ExcludeID)
	}
	if len(conds) == 0 {
		return "", args
	}
	return " AND " + strings.Join(conds, " AND "), args
}

// score is the cosine similarity of col to the query vector $2. A vector without
// content (a text of stopwords only, with the hashing embedder) has no direction:
// its distance is NaN, which JSON cannot carry, and its similarity counts as 0.
func score(col string) string {
	return "coalesce(nullif(1 - (" + col + " <=> $2), 'NaN'), 0)"
}

// twice runs an approximate search and, when it returns fewer than want rows, the
// same search exactly. The HNSW scan returns about hnsw.ef_search nearest rows of
// all tenants and PostgreSQL applies the tenant and the filters afterwards, so a
// small tenant or a narrow filter can come back short or empty although enough
// rows match. The exact run cannot use the vector index; it finds the tenant's
// rows through the ordinary indexes.
func (s *Store) twice(ctx context.Context, want int, query func(tx pgx.Tx) (rows int, err error)) error {
	return s.withEf(ctx, max(s.EfSearch, want), func(tx pgx.Tx) error {
		n, err := query(tx)
		if err != nil || n >= want {
			return err
		}
		// the other settings are the defaults; were they off too, the planner could still take the vector index
		if _, err := tx.Exec(ctx, `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = on;
			SET LOCAL enable_seqscan = on; SET LOCAL enable_sort = on`); err != nil {
			return err
		}
		_, err = query(tx)
		return err
	})
}

// SearchChunks implements store.Store: the nearest chunks that pass the filter,
// then the best chunk per entity.
func (s *Store) SearchChunks(ctx context.Context, tenant string, vec []float32, f domain.Filter, k, candidates int) ([]domain.Hit, error) {
	candidates = max(candidates, k)
	cond, args := filterSQL("c", f, []any{tenant, pgvector.NewVector(vec), candidates})
	q := `SELECT c.entity_id, c.ord, c.content, c.score, e.kind, e.title, e.category, e.sentiment, e.status, e.summary,
			e.version, coalesce(e.updated_at, 'epoch'::timestamptz)
		FROM (SELECT c.tenant_id, c.entity_id, c.ord, c.content, ` + score("c.embedding") + ` AS score
		      FROM entity_chunks c WHERE c.tenant_id = $1` + cond + `
		      ORDER BY c.embedding <=> $2 LIMIT $3) c
		JOIN entities e ON e.tenant_id = c.tenant_id AND e.entity_id = c.entity_id AND NOT e.deleted
		ORDER BY c.score DESC, c.entity_id, c.ord`
	var hits []domain.Hit
	err := s.twice(ctx, candidates, func(tx pgx.Tx) (int, error) {
		hits = nil
		rows, err := tx.Query(ctx, q, args...)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		n := 0
		seen := map[string]bool{}
		for rows.Next() {
			n++
			var h domain.Hit
			var content string
			if err := rows.Scan(&h.EntityID, &h.ChunkOrd, &content, &h.Score, &h.Kind, &h.Title, &h.Category,
				&h.Sentiment, &h.Status, &h.Summary, &h.Version, &h.UpdatedAt); err != nil {
				return n, err
			}
			if seen[h.EntityID] || len(hits) >= k {
				continue
			}
			seen[h.EntityID] = true
			h.Snippet = store.Snippet(content)
			h.UpdatedAt = utc(h.UpdatedAt)
			hits = append(hits, h)
		}
		return n, rows.Err()
	})
	return hits, err
}

func utc(t time.Time) time.Time {
	if t.Unix() == 0 {
		return time.Time{}
	}
	return t.UTC()
}

// SearchEntities implements store.Store over the entity vectors.
func (s *Store) SearchEntities(ctx context.Context, tenant string, vec []float32, f domain.Filter, k int) ([]domain.Hit, error) {
	cond, args := filterSQL("e", f, []any{tenant, pgvector.NewVector(vec), k})
	q := `SELECT e.entity_id, e.kind, e.title, e.category, e.sentiment, e.status, e.summary, e.version,
			coalesce(e.updated_at, 'epoch'::timestamptz), ` + score("e.embedding") + `,
			coalesce((SELECT content FROM entity_chunks c WHERE c.tenant_id = e.tenant_id AND c.entity_id = e.entity_id AND c.ord = 0), e.summary)
		FROM entities e WHERE e.tenant_id = $1 AND NOT e.deleted AND e.embedding IS NOT NULL` + cond + `
		ORDER BY e.embedding <=> $2, e.entity_id LIMIT $3`
	var hits []domain.Hit
	err := s.twice(ctx, k, func(tx pgx.Tx) (int, error) {
		hits = nil
		rows, err := tx.Query(ctx, q, args...)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		for rows.Next() {
			var h domain.Hit
			var text string
			if err := rows.Scan(&h.EntityID, &h.Kind, &h.Title, &h.Category, &h.Sentiment, &h.Status, &h.Summary,
				&h.Version, &h.UpdatedAt, &h.Score, &text); err != nil {
				return len(hits), err
			}
			h.Snippet = store.Snippet(text)
			h.UpdatedAt = utc(h.UpdatedAt)
			hits = append(hits, h)
		}
		return len(hits), rows.Err()
	})
	return hits, err
}

// withEf runs fn in a read-only transaction with hnsw.ef_search set for it.
// pgvector 0.8 and newer can go on scanning while the filters leave too few rows
// (up to hnsw.max_scan_tuples; off by default in 0.8); older versions cannot.
func (s *Store) withEf(ctx context.Context, ef int, fn func(pgx.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	return pgx.BeginTxFunc(ctx, s.Pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('hnsw.ef_search', $1, true),
			CASE WHEN string_to_array(extversion, '.')::int[] >= '{0,8}'
				THEN set_config('hnsw.iterative_scan', 'strict_order', true) END
			FROM pg_extension WHERE extname = 'vector'`, fmt.Sprint(min(ef, 1000))); err != nil {
			return err
		}
		return fn(tx)
	})
}

// AddDeadLetter implements store.Store.
func (s *Store) AddDeadLetter(ctx context.Context, dl domain.DeadLetter) error {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	dl = store.CleanDeadLetter(dl)
	headers, err := json.Marshal(dl.Headers)
	if err != nil {
		return err
	}
	failed := dl.FailedAt
	if failed.IsZero() {
		failed = time.Now().UTC()
	}
	_, err = s.Pool.Exec(ctx, `INSERT INTO dead_letters (tenant_id, entity_id, topic, partition, record_offset, record_key,
			reason, stage, error_type, error_message, attempts, payload, headers, failed_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		ON CONFLICT (topic, partition, record_offset) DO UPDATE SET tenant_id = excluded.tenant_id,
			entity_id = excluded.entity_id, record_key = excluded.record_key, reason = excluded.reason,
			stage = excluded.stage, error_type = excluded.error_type, error_message = excluded.error_message,
			attempts = excluded.attempts, payload = excluded.payload, headers = excluded.headers, failed_at = excluded.failed_at`,
		dl.TenantID, dl.EntityID, dl.Topic, dl.Partition, dl.Offset, dl.Key, dl.Reason, dl.Stage, dl.ErrorType,
		dl.ErrorMessage, dl.Attempts, dl.Payload, headers, failed)
	return permanent(err)
}

// DeadLetters implements store.Store.
func (s *Store) DeadLetters(ctx context.Context, tenant string, withUnattributed bool, limit int) ([]domain.DeadLetter, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.Pool.Query(ctx, `SELECT id, tenant_id, entity_id, topic, partition, record_offset, record_key, reason,
			stage, error_type, error_message, attempts, payload, headers, failed_at
		FROM dead_letters WHERE tenant_id = $1 OR ($2 AND tenant_id = '')
		ORDER BY failed_at DESC, id DESC LIMIT $3`, tenant, withUnattributed, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (domain.DeadLetter, error) {
		var d domain.DeadLetter
		var headers []byte
		err := r.Scan(&d.ID, &d.TenantID, &d.EntityID, &d.Topic, &d.Partition, &d.Offset, &d.Key, &d.Reason, &d.Stage,
			&d.ErrorType, &d.ErrorMessage, &d.Attempts, &d.Payload, &headers, &d.FailedAt)
		if err == nil {
			err = json.Unmarshal(headers, &d.Headers)
		}
		d.FailedAt = d.FailedAt.UTC()
		return d, err
	})
}

// Stats implements store.Store.
func (s *Store) Stats(ctx context.Context, tenant string) (domain.StoreStats, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	var st domain.StoreStats
	err := s.Pool.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE kind = 'ticket' AND NOT deleted),
			count(*) FILTER (WHERE kind = 'article' AND NOT deleted),
			count(*) FILTER (WHERE deleted),
			(SELECT count(*) FROM entity_chunks WHERE tenant_id = $1),
			(SELECT count(*) FROM entity_versions WHERE tenant_id = $1),
			(SELECT count(*) FROM dead_letters WHERE tenant_id = $1)
		FROM entities WHERE tenant_id = $1`, tenant).Scan(&st.Tickets, &st.Articles, &st.Deleted, &st.Chunks, &st.Versions, &st.DeadLetters)
	return st, err
}
