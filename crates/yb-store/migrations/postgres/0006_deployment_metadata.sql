-- Per-deployment model capabilities (JSON object: context_length,
-- max_completion_tokens, reasoning_efforts, vision override) and optional
-- per-deployment in-flight concurrency ceiling.
ALTER TABLE deployments ADD COLUMN capabilities TEXT NOT NULL DEFAULT '{}';
ALTER TABLE deployments ADD COLUMN max_concurrency INTEGER;
