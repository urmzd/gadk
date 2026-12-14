CREATE TABLE IF NOT EXISTS orchestration_event_runs (
	tenant     text        NOT NULL,
	run        text        NOT NULL,
	top        bigint      NOT NULL,
	updated_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (tenant, run)
);

CREATE TABLE IF NOT EXISTS orchestration_event_tenants (
	tenant text   PRIMARY KEY,
	top    bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS orchestration_events (
	id       bigserial   PRIMARY KEY,
	tenant   text        NOT NULL,
	tseq     bigint,
	channel  text        NOT NULL,
	type     text        NOT NULL,
	run      text        NOT NULL DEFAULT '',
	seq      bigint      NOT NULL DEFAULT 0,
	event_id text        NOT NULL,
	body     text        NOT NULL,
	at       timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE orchestration_events ADD COLUMN IF NOT EXISTS tseq bigint;
UPDATE orchestration_events e SET tseq = n.base + n.rn
	FROM (SELECT f.id,
			row_number() OVER (PARTITION BY f.tenant ORDER BY f.id) AS rn,
			COALESCE((SELECT max(x.tseq) FROM orchestration_events x WHERE x.tenant = f.tenant), 0) AS base
		FROM orchestration_events f WHERE f.tseq IS NULL) n
	WHERE e.id = n.id;
INSERT INTO orchestration_event_tenants (tenant, top)
	SELECT tenant, max(tseq) FROM orchestration_events GROUP BY tenant
	ON CONFLICT (tenant) DO UPDATE SET top = GREATEST(orchestration_event_tenants.top, EXCLUDED.top);
ALTER TABLE orchestration_events ALTER COLUMN tseq SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS orchestration_events_run_seq ON orchestration_events (tenant, run, seq) WHERE seq > 0;
CREATE UNIQUE INDEX IF NOT EXISTS orchestration_events_event_id ON orchestration_events (tenant, event_id) WHERE seq = 0;
CREATE UNIQUE INDEX IF NOT EXISTS orchestration_events_tenant_tseq ON orchestration_events (tenant, tseq);
CREATE INDEX IF NOT EXISTS orchestration_events_channel ON orchestration_events (tenant, channel, id);
CREATE INDEX IF NOT EXISTS orchestration_events_run ON orchestration_events (tenant, run, id);
CREATE INDEX IF NOT EXISTS orchestration_events_at ON orchestration_events (at);

CREATE TABLE IF NOT EXISTS orchestration_consumers (
	"group"     text        NOT NULL,
	tenant      text        NOT NULL,
	cursor      bigint      NOT NULL DEFAULT 0,
	owner       text        NOT NULL DEFAULT '',
	lease_until timestamptz NOT NULL DEFAULT '-infinity',
	PRIMARY KEY ("group", tenant)
);

CREATE TABLE IF NOT EXISTS orchestration_dead_events (
	"group" text        NOT NULL,
	tenant  text        NOT NULL,
	pos     bigint      NOT NULL,
	body    text        NOT NULL,
	error   text        NOT NULL,
	tries   int         NOT NULL,
	at      timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY ("group", tenant, pos)
);

CREATE OR REPLACE FUNCTION orchestration_event_publish(p_tenant text, p_channel text, p_type text, p_run text, p_seq bigint, p_event_id text, p_body text, p_retention int)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
	v_top  bigint;
	v_tseq bigint;
BEGIN
	PERFORM pg_advisory_xact_lock(hashtextextended('orchestration_events:' || current_schema() || ':' || p_tenant, 0));
	IF p_seq > 0 THEN
		SELECT r.top INTO v_top FROM orchestration_event_runs r WHERE r.tenant = p_tenant AND r.run = p_run;
		IF v_top IS NOT NULL AND p_seq <= v_top THEN
			RETURN false;
		END IF;
	ELSIF EXISTS (SELECT 1 FROM orchestration_events x WHERE x.tenant = p_tenant AND x.event_id = p_event_id AND x.seq = 0) THEN
		RETURN false;
	END IF;
	INSERT INTO orchestration_event_tenants (tenant, top) VALUES (p_tenant, 1)
		ON CONFLICT (tenant) DO UPDATE SET top = orchestration_event_tenants.top + 1
		RETURNING top INTO v_tseq;
	INSERT INTO orchestration_events (tenant, tseq, channel, type, run, seq, event_id, body)
		VALUES (p_tenant, v_tseq, p_channel, p_type, p_run, GREATEST(p_seq, 0), p_event_id, p_body);
	IF p_seq > 0 THEN
		INSERT INTO orchestration_event_runs (tenant, run, top, updated_at) VALUES (p_tenant, p_run, p_seq, now())
			ON CONFLICT (tenant, run) DO UPDATE SET top = EXCLUDED.top, updated_at = EXCLUDED.updated_at;
		DELETE FROM orchestration_events e
			WHERE e.tenant = p_tenant AND e.run = p_run AND e.seq > 0
			AND e.seq < (SELECT x.seq FROM orchestration_events x
				WHERE x.tenant = p_tenant AND x.run = p_run AND x.seq > 0
				ORDER BY x.seq DESC OFFSET p_retention - 1 LIMIT 1);
	ELSE
		DELETE FROM orchestration_events e
			WHERE e.tenant = p_tenant AND e.channel = p_channel AND e.seq = 0
			AND e.id < (SELECT x.id FROM orchestration_events x
				WHERE x.tenant = p_tenant AND x.channel = p_channel AND x.seq = 0
				ORDER BY x.id DESC OFFSET p_retention - 1 LIMIT 1);
	END IF;
	PERFORM pg_notify('orchestration_events', p_tenant);
	RETURN true;
END
$$;
