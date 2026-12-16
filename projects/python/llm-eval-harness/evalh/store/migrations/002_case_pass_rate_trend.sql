-- Per-case pass-rate trend across the completed runs of each suite, oldest first.
--   previous_pass_rate / change:  the same case in the suite's previous run
--   rolling_pass_rate_5:          mean over this run and the four before it
--   runs_ago:                     1 for the latest run of the suite that has this case
CREATE VIEW case_pass_rate_trend AS
SELECT r.suite,
       c.case_id,
       c.position,
       r.run_id,
       r.target,
       r.git_sha,
       r.branch,
       r.completed_at,
       c.critical,
       c.trials,
       c.passed,
       c.pass_rate,
       c.status,
       lag(c.pass_rate) OVER w                                   AS previous_pass_rate,
       c.pass_rate - lag(c.pass_rate) OVER w                     AS change,
       round(avg(c.pass_rate) OVER (w ROWS BETWEEN 4 PRECEDING AND CURRENT ROW), 4) AS rolling_pass_rate_5,
       row_number() OVER (PARTITION BY r.suite, c.case_id ORDER BY r.completed_at DESC, r.run_id DESC) AS runs_ago
FROM case_results c
JOIN runs r ON r.run_id = c.run_id
WHERE r.status = 'completed'
WINDOW w AS (PARTITION BY r.suite, c.case_id ORDER BY r.completed_at, r.run_id);
