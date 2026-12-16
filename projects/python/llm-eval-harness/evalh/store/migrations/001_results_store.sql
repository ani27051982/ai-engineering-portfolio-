-- Results store: one row per run, per case of a run, per trial, per judge verdict and per gate verdict.
-- A run row is created either complete (direct write from `evalh run`) or as 'running' by the Kafka
-- results sink when the first trial.completed of the run arrives; run.completed then completes it.

CREATE TABLE runs (
    run_id           text PRIMARY KEY CHECK (run_id ~ '^[A-Za-z0-9_.-]{1,64}$'),
    suite            text,
    target           text,
    transport        text NOT NULL CHECK (transport IN ('local', 'memory', 'kafka')),
    status           text NOT NULL CHECK (status IN ('running', 'completed')),
    agent_llm        text,
    judge            text,
    trials_per_case  integer CHECK (trials_per_case > 0),
    seed             bigint,
    git_sha          text,
    branch           text,
    trials_total     integer CHECK (trials_total >= 0),
    trials_passed    integer CHECK (trials_passed >= 0 AND trials_passed <= trials_total),
    pass_rate        numeric(5, 4) CHECK (pass_rate BETWEEN 0 AND 1),
    mean_judge_score numeric(5, 3) CHECK (mean_judge_score BETWEEN 1 AND 5),
    judge_errors     integer CHECK (judge_errors >= 0),
    trial_errors     integer CHECK (trial_errors >= 0),
    summary          jsonb,
    distributed      jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    completed_at     timestamptz,
    CONSTRAINT runs_completed_has_summary CHECK (
        status = 'running'
        OR (suite IS NOT NULL AND target IS NOT NULL AND completed_at IS NOT NULL AND pass_rate IS NOT NULL
            AND trials_total IS NOT NULL AND trials_passed IS NOT NULL))
);

-- Trend and history: a suite's completed runs in completion order.
CREATE INDEX runs_suite_completed_idx ON runs (suite, completed_at DESC) WHERE status = 'completed';
-- Baseline lookup: the latest completed run of a suite on a branch.
CREATE INDEX runs_suite_branch_completed_idx ON runs (suite, branch, completed_at DESC) WHERE status = 'completed';
-- "Which runs were made for this commit?"
CREATE INDEX runs_git_sha_idx ON runs (git_sha) WHERE git_sha IS NOT NULL;

CREATE TABLE case_results (
    run_id           text NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    case_id          text NOT NULL,
    position         integer NOT NULL CHECK (position >= 0),   -- order of the case in the suite file
    critical         boolean NOT NULL,
    tags             text[] NOT NULL DEFAULT '{}',
    trials           integer NOT NULL CHECK (trials > 0),
    passed           integer NOT NULL CHECK (passed BETWEEN 0 AND trials),
    pass_rate        numeric(5, 4) NOT NULL CHECK (pass_rate BETWEEN 0 AND 1),
    status           text NOT NULL CHECK (status IN ('pass', 'flaky', 'fail')),
    mean_judge_score numeric(5, 3) CHECK (mean_judge_score BETWEEN 1 AND 5),
    judge_errors     integer NOT NULL DEFAULT 0 CHECK (judge_errors >= 0),
    failures         jsonb NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (run_id, case_id)
);

-- Per-case history across runs (the trend view joins on this).
CREATE INDEX case_results_case_idx ON case_results (case_id, run_id);

CREATE TABLE trials (
    trial_id      text PRIMARY KEY,
    run_id        text NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    case_id       text NOT NULL,
    trial         integer NOT NULL CHECK (trial > 0),
    seed          bigint NOT NULL CHECK (seed >= 0),
    passed        boolean NOT NULL,
    failures      jsonb NOT NULL,
    checks        jsonb NOT NULL,
    trace         jsonb NOT NULL,
    latency_ms    double precision CHECK (latency_ms >= 0),
    total_tokens  integer CHECK (total_tokens >= 0),
    worker_id     text,
    attempts      integer CHECK (attempts > 0),
    completed_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT trials_run_case_trial_key UNIQUE (run_id, case_id, trial)
);

-- Containment queries on traces, for example every trial that called create_ticket:
--   SELECT trial_id FROM trials WHERE trace @> '{"tool_calls": [{"name": "create_ticket"}]}';
CREATE INDEX trials_trace_gin_idx ON trials USING gin (trace jsonb_path_ops);

CREATE TABLE judge_scores (
    trial_id  text PRIMARY KEY REFERENCES trials (trial_id) ON DELETE CASCADE,
    judge     text NOT NULL,
    score     smallint CHECK (score BETWEEN 1 AND 5),
    reason    text NOT NULL DEFAULT '',
    error     text,
    attempts  smallint NOT NULL CHECK (attempts >= 1),
    cache     text CHECK (cache IN ('hit', 'miss', 'unavailable')),
    CONSTRAINT judge_scores_score_or_error CHECK ((score IS NULL) = (error IS NOT NULL))
);

CREATE TABLE gate_verdicts (
    run_id        text PRIMARY KEY REFERENCES runs (run_id) ON DELETE CASCADE,
    passed        boolean NOT NULL,
    baseline_ref  text,
    failures      jsonb NOT NULL DEFAULT '[]'::jsonb,
    metrics       jsonb,
    decided_at    timestamptz NOT NULL DEFAULT now()
);
