CREATE TABLE IF NOT EXISTS groups (
    group_id BLOB PRIMARY KEY NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch >= 0),
    members BLOB NOT NULL
);

-- Relay message store - Store the original request, outcome and accepted envelope.
-- A terminal receipt retains the entire request for exact retry comparison.
-- A non-null sequence makes this row an immutable accepted envelope as well.
CREATE TABLE IF NOT EXISTS submissions (
    group_id BLOB NOT NULL REFERENCES groups,
    sender TEXT NOT NULL,
    submission_id TEXT NOT NULL,
    base_epoch INTEGER NOT NULL CHECK (base_epoch >= 0),
    operation TEXT NOT NULL CHECK (operation IN ('add', 'remove', 'update', 'application')),
    target TEXT,
    payload BLOB NOT NULL,
    welcome BLOB,
    sequence INTEGER CHECK (sequence > 0),
    PRIMARY KEY (group_id, sender, submission_id),
    UNIQUE (group_id, sequence),
    CHECK ((operation = 'add') = (welcome IS NOT NULL)),
    CHECK ((operation IN ('add', 'remove')) = (target IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS winning_commit
    ON submissions (group_id, base_epoch)
    WHERE sequence IS NOT NULL AND operation <> 'application';

-- Each recipient has an independently ordered inbox per group.
-- Unacknowledged rows form the relay's transactional outbox.
CREATE TABLE IF NOT EXISTS recipient_inbox (
    group_id BLOB NOT NULL,
    recipient TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position > 0),
    sequence INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('commit', 'welcome', 'application')),
    PRIMARY KEY (group_id, recipient, position),
    UNIQUE (group_id, sequence, recipient),
    FOREIGN KEY (group_id, sequence) REFERENCES submissions (group_id, sequence)
);

-- Relay delivery progress - Track how far each recipient has acknowledged.
-- An absent prefix means no positions have been acknowledged yet.
CREATE TABLE IF NOT EXISTS acknowledgments (
    group_id BLOB NOT NULL,
    recipient TEXT NOT NULL,
    position INTEGER NOT NULL,
    PRIMARY KEY (group_id, recipient),
    FOREIGN KEY (group_id, recipient, position) REFERENCES recipient_inbox
);

-- One append-only cursor spans both relay transactions and fixture observations.
-- A preparation precedes its receipt. Keep the actor and original metadata on
-- that row so later admission cannot retroactively give it a sequence.
CREATE TABLE IF NOT EXISTS events (
    event_id INTEGER PRIMARY KEY,
    tick INTEGER NOT NULL CHECK (tick >= 0),
    kind TEXT NOT NULL,
    group_id BLOB NOT NULL REFERENCES groups,
    relay_epoch INTEGER NOT NULL CHECK (relay_epoch >= 0),
    sender TEXT,
    submission_id TEXT,
    recipient TEXT,
    position INTEGER,
    expected_position INTEGER,
    actor TEXT,
    fault TEXT,
    prepared_epoch INTEGER,
    prepared_operation TEXT,
    prepared_target TEXT,
    CHECK ((recipient IS NULL) = (position IS NULL)),
    CHECK ((kind = 'blocked') = (expected_position IS NOT NULL)),
    CHECK ((kind = 'fault') = (fault IS NOT NULL)),
    CHECK ((kind = 'prepared') = (prepared_epoch IS NOT NULL)),
    CHECK ((kind = 'prepared') = (prepared_operation IS NOT NULL)),
    CHECK ((kind IN ('prepared', 'link_paused', 'link_resumed', 'fault')) = (actor IS NOT NULL)),
    CHECK (
        (kind = 'prepared' AND sender IS NULL AND submission_id IS NOT NULL AND position IS NULL)
        OR (kind IN ('link_paused', 'link_resumed', 'fault', 'relay_restarted',
                     'waiting', 'completed', 'failed')
            AND sender IS NULL AND submission_id IS NULL AND position IS NULL)
        OR (kind IN ('admitted', 'stale', 'receipt_recovered')
            AND sender IS NOT NULL AND submission_id IS NOT NULL AND position IS NULL)
        OR (kind IN ('attempted', 'applied', 'dropped', 'blocked', 'duplicate', 'ack_lost', 'acknowledged')
            AND sender IS NOT NULL AND submission_id IS NOT NULL AND position IS NOT NULL)
    ),
    FOREIGN KEY (group_id, recipient, position) REFERENCES recipient_inbox,
    FOREIGN KEY (group_id, sender, submission_id) REFERENCES submissions
);

-- A recovered outbox request can be presented for preparation again.
CREATE UNIQUE INDEX IF NOT EXISTS one_preparation
    ON events (group_id, actor, submission_id) WHERE kind = 'prepared';

CREATE INDEX IF NOT EXISTS events_by_group ON events (group_id, event_id);
