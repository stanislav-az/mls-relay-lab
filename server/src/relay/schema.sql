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

-- Durable event log for observability and debugging
CREATE TABLE IF NOT EXISTS events (
    event_id INTEGER PRIMARY KEY,
    tick INTEGER NOT NULL CHECK (tick >= 0),
    kind TEXT NOT NULL,
    group_id BLOB NOT NULL,
    sender TEXT NOT NULL,
    submission_id TEXT NOT NULL,
    recipient TEXT,
    position INTEGER,
    FOREIGN KEY (group_id, recipient, position) REFERENCES recipient_inbox,
    FOREIGN KEY (group_id, sender, submission_id) REFERENCES submissions
);
