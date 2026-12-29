-- Recovery looks every few seconds for runs that did not reach the end of the graph.
SET LOCAL lock_timeout = '5s';
CREATE INDEX runs_unfinished_idx ON runs (updated_at) WHERE next_node <> '__end__';
