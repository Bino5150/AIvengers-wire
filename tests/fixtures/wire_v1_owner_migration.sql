-- Synthetic v1 fixture produced by published Wire 51761d456452ee09785deff6e6235e91c5c48988; no live state or credentials.
BEGIN TRANSACTION;
CREATE TABLE cursors (
                    seat TEXT NOT NULL REFERENCES seats(name),
                    channel TEXT NOT NULL,
                    last_message_id INTEGER NOT NULL CHECK (last_message_id >= 0),
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (seat, channel)
                );
INSERT INTO "cursors" VALUES('tech','project.fixture',2,'2026-12-10T15:11:35.325690Z');
CREATE TABLE messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    message_uuid TEXT NOT NULL UNIQUE,
                    channel TEXT NOT NULL,
                    logical_sender TEXT NOT NULL,
                    transport_actor TEXT NOT NULL,
                    transport TEXT NOT NULL CHECK (transport = 'local-unix'),
                    provenance TEXT NOT NULL CHECK (provenance IN ('direct', 'forwarded')),
                    authority TEXT NOT NULL CHECK (authority = 'peer'),
                    owner INTEGER NOT NULL CHECK (owner = 0),
                    body TEXT NOT NULL,
                    reply_to INTEGER REFERENCES messages(id),
                    client_id TEXT,
                    created_at TEXT NOT NULL,
                    peer_pid INTEGER NOT NULL,
                    peer_uid INTEGER NOT NULL,
                    peer_gid INTEGER NOT NULL
                );
INSERT INTO "messages" VALUES(1,'1dd1fadeb97ef807f3653c4bc803ab68','project.fixture','bino','bino','local-unix','direct','peer',0,'Legacy @tech instruction stays peer',NULL,'legacy-instruction','2026-12-10T15:11:35.295456Z',42,1000,1000);
INSERT INTO "messages" VALUES(2,'89642d9d87145d37b1e50fa2d571e6f6','project.fixture','tech','tech','local-unix','direct','peer',0,'legacy reply',1,'legacy-reply','2026-12-10T15:11:35.313881Z',42,1000,1000);
CREATE TABLE metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
INSERT INTO "metadata" VALUES('schema_version','1');
CREATE TABLE seats (
                    name TEXT PRIMARY KEY,
                    token_digest TEXT NOT NULL,
                    can_forward INTEGER NOT NULL DEFAULT 0 CHECK (can_forward IN (0, 1)),
                    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
                    created_at TEXT NOT NULL
                );
INSERT INTO "seats" VALUES('bino','8b6345f54549bb13ab4b4402dd7d9e5e91ffb5fd8b27c9da4a2b585b6779191b',1,1,'2026-12-10T15:11:35.249870Z');
INSERT INTO "seats" VALUES('tech','9ecbe2157f827f0f11b76afa15f362ae6c20cb8edbebd594c9bec03229a62d0b',0,1,'2026-12-10T15:11:35.263120Z');
INSERT INTO "seats" VALUES('gateway','8c7d540e0d3dc7ff4c321ef6808b9db439d851f07418a06c9cfc3565e5499333',1,1,'2026-12-10T15:11:35.278292Z');
CREATE TABLE wire_attention (
    attention_id TEXT PRIMARY KEY,
    target_seat TEXT NOT NULL REFERENCES seats(name),
    message_id INTEGER NOT NULL REFERENCES messages(id),
    reason TEXT NOT NULL CHECK (reason IN ('direct', 'reply', 'mention')),
    state TEXT NOT NULL CHECK (state IN (
        'pending', 'received', 'processing',
        'completed', 'declined', 'failed', 'expired')),
    created_at TEXT NOT NULL,
    ttl_expires_at TEXT NOT NULL,
    received_at TEXT,
    begun_at TEXT,
    consumer TEXT,
    lease_expires_at TEXT,
    finished_at TEXT,
    response_message_id INTEGER REFERENCES messages(id),
    outcome_note TEXT,
    UNIQUE (target_seat, message_id)
);
INSERT INTO "wire_attention" VALUES('2fd9d444452294f370252529','tech',1,'mention','processing','2026-12-10T15:11:35.295822Z','2999-01-01T00:00:00Z',NULL,'2026-12-10T00:00:00Z','fixture-consumer','2999-01-01T00:00:00Z',NULL,NULL,NULL);
INSERT INTO "wire_attention" VALUES('dccfec1b7cbf2ffbba13d540','bino',2,'reply','pending','2026-12-10T15:11:35.314300Z','2999-01-01T00:00:00Z',NULL,NULL,NULL,NULL,NULL,NULL,NULL);
CREATE TABLE wire_sessions (
    session_id TEXT PRIMARY KEY,
    seat TEXT NOT NULL REFERENCES seats(name),
    adapter TEXT NOT NULL,
    platform_pid INTEGER,
    model_claim TEXT,
    model_evidence TEXT NOT NULL DEFAULT 'unverified'
        CHECK (model_evidence IN ('unverified', 'adapter-attested', 'operator-attested')),
    state TEXT NOT NULL CHECK (state IN ('ready', 'busy', 'draining', 'offline', 'expired', 'revoked')),
    capabilities TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    last_heartbeat TEXT NOT NULL,
    lease_seconds INTEGER NOT NULL CHECK (lease_seconds > 0),
    lease_expires_at TEXT,
    generation INTEGER NOT NULL DEFAULT 1 CHECK (generation >= 1),
    meta TEXT
);
INSERT INTO "wire_sessions" VALUES('6b80e2927a53417b9e79b2e35da7a2e2','tech','fixture',NULL,NULL,'unverified','ready','{"notify": true, "wake_ack": true, "claim": true}','2026-12-10T15:11:35.348550Z','2026-12-10T15:11:35.348550Z',300,'2999-01-01T00:00:00Z',1,NULL);
CREATE TABLE wire_tasks (
    task_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    scope TEXT,
    owner_granted INTEGER NOT NULL CHECK (owner_granted = 1),
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('open', 'claimed', 'completed', 'failed', 'cancelled', 'revoked')),
    claimed_by_session TEXT REFERENCES wire_sessions(session_id),
    claimed_at TEXT,
    completed_at TEXT,
    outcome_note TEXT
);
INSERT INTO "wire_tasks" VALUES('legacy-task','Existing operator grant','{"paths": ["fixture/"]}',1,'operator-local','2026-12-10T15:11:35.336289Z','claimed','6b80e2927a53417b9e79b2e35da7a2e2','2026-12-10T15:11:35.371809Z',NULL,NULL);
CREATE TABLE wire_wakes (
    wake_id TEXT PRIMARY KEY,
    target_seat TEXT NOT NULL REFERENCES seats(name),
    target_session_id TEXT REFERENCES wire_sessions(session_id),
    requested_target_session_id TEXT,
    task_ref TEXT NOT NULL REFERENCES wire_tasks(task_id),
    requested_by TEXT NOT NULL REFERENCES seats(name),
    idempotency_key TEXT,
    priority INTEGER NOT NULL DEFAULT 5 CHECK (priority BETWEEN 1 AND 9),
    ttl_expires_at TEXT,
    state TEXT NOT NULL CHECK (state IN (
        'pending', 'delivered', 'claimed',
        'completed', 'failed', 'expired', 'cancelled', 'ambiguous')),
    created_at TEXT NOT NULL,
    delivered_at TEXT,
    acknowledged_at TEXT,
    claimed_at TEXT,
    claimed_by_session TEXT,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error TEXT,
    note TEXT,
    UNIQUE (requested_by, idempotency_key)
);
INSERT INTO "wire_wakes" VALUES('471082d10ae846de8f949f91bc84daf4','tech','6b80e2927a53417b9e79b2e35da7a2e2','6b80e2927a53417b9e79b2e35da7a2e2','legacy-task','bino','legacy-wake',5,NULL,'claimed','2026-12-10T15:11:35.360382Z',NULL,NULL,'2026-12-10T15:11:35.371809Z','6b80e2927a53417b9e79b2e35da7a2e2',0,NULL,NULL);
CREATE UNIQUE INDEX idx_messages_actor_client_id
                    ON messages(transport_actor, client_id)
                    WHERE client_id IS NOT NULL;
CREATE INDEX idx_messages_channel_id
                    ON messages(channel, id);
CREATE INDEX idx_messages_reply_to
                    ON messages(reply_to);
CREATE INDEX idx_wire_sessions_seat ON wire_sessions(seat);
CREATE INDEX idx_wire_wakes_target ON wire_wakes(target_seat, state);
CREATE INDEX idx_wire_wakes_task ON wire_wakes(task_ref);
CREATE INDEX idx_wire_attention_queue
    ON wire_attention(target_seat, state, message_id);
CREATE INDEX idx_wire_attention_begun
    ON wire_attention(target_seat, begun_at);
CREATE INDEX idx_wire_attention_response
    ON wire_attention(target_seat, response_message_id);
CREATE INDEX idx_wire_attention_ttl
    ON wire_attention(state, ttl_expires_at);
CREATE INDEX idx_wire_attention_lease
    ON wire_attention(state, lease_expires_at);
CREATE INDEX fixture_message_body ON messages(body);
CREATE TRIGGER fixture_message_marker AFTER INSERT ON messages BEGIN SELECT 1; END;
DELETE FROM "sqlite_sequence";
INSERT INTO "sqlite_sequence" VALUES('messages',777);
COMMIT;
