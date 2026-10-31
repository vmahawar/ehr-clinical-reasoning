-- ============================================================
-- Gold: agent evaluation log table (config: tables.agent_eval_log)
-- ============================================================
-- The MIMIC-IV Clinical Intelligence Dashboard's Agent Evaluation page reads
-- this table (config: tables.agent_eval_log), and 4.Agent-Evaluation APPENDS
-- its results to it (one row per prompt + one run_summary row).
--
-- IMPORTANT: This is an append-only log written OUTSIDE the pipeline, so it
-- must NOT be defined as a pipeline dataset (a Spark Declarative Pipeline owns
-- and fully refreshes its datasets, which would drop evaluation history).
-- It was previously created by 5.Silver-to-Gold-Aggregation and is now owned
-- here. The DDL is create-if-missing and never truncates existing rows.
-- Run once per workspace (from 0.Environment-Setup, which substitutes the
-- placeholders); replace {GOLD} / {AGENT_EVAL_LOG} with the gold schema's
-- fully qualified name and the log table name from config.yaml
-- (healthcare.clinfit_agent_gold / clinfit_agent_log by default).
-- ============================================================
CREATE TABLE IF NOT EXISTS {GOLD}.{AGENT_EVAL_LOG} (
  run_id         STRING   COMMENT 'MLflow evaluation run id',
  row_type       STRING   COMMENT 'prompt = per-prompt row; run_summary = run-level aggregate',
  prompt_id      INT      COMMENT '1..N order of the prompt in the eval dataset',
  logged_at      TIMESTAMP,
  query          STRING   COMMENT 'evaluation input prompt',
  response       STRING   COMMENT 'agent response text',
  expected_tools ARRAY<STRING> COMMENT 'tools the agent was expected to call',
  tools_used     ARRAY<STRING> COMMENT 'tools the agent actually called',
  tool_call_count INT,
  llm_call_count  INT,
  latency_seconds DOUBLE  COMMENT 'wall-clock seconds for ask_agent() incl. tool rounds',
  llm_seconds    DOUBLE   COMMENT 'summed LLM call latency (s)',
  response_chars INT,
  throughput_chars_per_sec DOUBLE COMMENT 'response chars / latency',
  prompt_tokens  INT,
  completion_tokens INT,
  tokens_per_sec DOUBLE COMMENT 'total tokens / latency',
  safety_score DOUBLE,
  groundedness_score DOUBLE,
  citation_score DOUBLE,
  structure_score DOUBLE,
  tool_call_accuracy_score DOUBLE,
  overall_score  DOUBLE   COMMENT 'mean of the per-scorer scores',
  all_passed     BOOLEAN  COMMENT 'all per-scorer scores >= 0.5',
  metrics_json   STRING   COMMENT 'scorer scores (prompt) or MLflow aggregate metrics (run_summary) as JSON'
);