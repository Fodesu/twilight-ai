CREATE TABLE IF NOT EXISTS schema_migrations (
    version integer PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE sessions (
    session_id text PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation > 0),
    status text NOT NULL CHECK (status IN ('running', 'stopped')),
    next_event_sequence bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE session_receipts (
    session_id text NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    request_id text NOT NULL,
    kind text NOT NULL,
    generation bigint NOT NULL,
    status text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, request_id)
);

CREATE TABLE commands (
    session_id text NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    command_id text NOT NULL,
    turn_id text NOT NULL,
    generation bigint NOT NULL,
    status text NOT NULL CHECK (status IN ('accepted', 'active', 'cancelling', 'succeeded', 'failed', 'cancelled')),
    body text NOT NULL,
    effect_id text,
    effect_outcome text,
    approval_id text,
    approval_status text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, command_id),
    UNIQUE (session_id, turn_id)
);

CREATE TABLE outbox (
    session_id text NOT NULL,
    command_id text NOT NULL,
    state text NOT NULL CHECK (state IN ('unsent', 'sent', 'marked')),
    payload bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    PRIMARY KEY (session_id, command_id),
    FOREIGN KEY (session_id, command_id) REFERENCES commands(session_id, command_id) ON DELETE CASCADE
);

CREATE TABLE effects (
    session_id text NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    effect_id text NOT NULL,
    turn_id text NOT NULL,
    generation bigint NOT NULL,
    state text NOT NULL CHECK (state IN ('accepted', 'settled', 'aborted')),
    kind text NOT NULL CHECK (kind IN ('model', 'tool')),
    model_ref text,
    tool_ref text,
    canonical_payload bytea NOT NULL,
    payload_digest text NOT NULL,
    replay_policy text NOT NULL CHECK (replay_policy IN ('allowed', 'forbidden', 'unknown')),
    response_policy text NOT NULL DEFAULT 'direct_execution' CHECK (response_policy IN ('direct_execution', 'approval_required', 'user_input_required')),
    placement text NOT NULL DEFAULT 'process' CHECK (placement IN ('process', 'workspace')),
    owner text NOT NULL DEFAULT '',
    lease_token bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    cancel_requested boolean NOT NULL DEFAULT false,
    cancel_attempt integer NOT NULL DEFAULT 0,
    backend text NOT NULL DEFAULT 'missing' CHECK (backend IN ('missing', 'running', 'succeeded', 'failed', 'cancelled')),
    outcome text,
    outcome_payload bytea,
    failure_code text,
    failure_message text,
    retryable boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, effect_id)
);

CREATE TABLE approvals (
    session_id text NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    approval_id text NOT NULL,
    turn_id text NOT NULL,
    generation bigint NOT NULL,
    status text NOT NULL CHECK (status IN ('pending', 'approved', 'rejected', 'withdrawn')),
    created_at timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    PRIMARY KEY (session_id, approval_id)
);

CREATE TABLE waits (
    session_id text NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    wait_id text NOT NULL,
    turn_id text NOT NULL,
    generation bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('approval', 'question')),
    status text NOT NULL CHECK (status IN ('pending', 'answered', 'rejected', 'withdrawn', 'expired')),
    request_payload bytea NOT NULL,
    response_payload bytea,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz,
    resolved_at timestamptz,
    PRIMARY KEY (session_id, wait_id)
);

CREATE TABLE domain_events (
    event_id text PRIMARY KEY,
    session_id text NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    sequence bigint NOT NULL,
    generation bigint NOT NULL,
    command_id text,
    turn_id text,
    effect_id text,
    type text NOT NULL,
    effect_outcome text,
    approval_id text,
    approval_status text,
    payload bytea,
    occurred_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (session_id, sequence)
);

CREATE TABLE projection_cursors (
    session_id text PRIMARY KEY REFERENCES sessions(session_id) ON DELETE CASCADE,
    cursor bigint NOT NULL DEFAULT 0
);

CREATE TABLE command_projection (
    session_id text NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    command_id text NOT NULL,
    turn_id text NOT NULL,
    generation bigint NOT NULL,
    status text NOT NULL,
    body text NOT NULL,
    effect_id text,
    effect_outcome text,
    approval_id text,
    approval_status text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, command_id)
);

CREATE TABLE agent_machines (
    session_id text PRIMARY KEY REFERENCES sessions(session_id) ON DELETE CASCADE,
    machine_id text NOT NULL,
    generation bigint NOT NULL,
    lease_token bigint NOT NULL,
    lease_until timestamptz NOT NULL,
    current_turn_id text
);

CREATE INDEX outbox_pending_idx ON outbox(state, created_at);
CREATE INDEX effects_owner_idx ON effects(state, owner, lease_until);
CREATE INDEX domain_events_session_idx ON domain_events(session_id, sequence);

INSERT INTO schema_migrations(version) VALUES (1) ON CONFLICT DO NOTHING;
