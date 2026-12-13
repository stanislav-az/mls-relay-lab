CREATE TABLE IF NOT EXISTS actor_identity (
  id INTEGER PRIMARY KEY CHECK(id = 1),
  name TEXT NOT NULL,
  public_key BLOB NOT NULL
);

-- Actor inbox progress - Track how far the actor has actually processed messages.
CREATE TABLE IF NOT EXISTS inbox_progress (
  group_id BLOB PRIMARY KEY NOT NULL,
  position INTEGER NOT NULL CHECK(position >= 0)
);

-- Actor outbox - Recover and retry a prepared Commit.
CREATE TABLE IF NOT EXISTS pending_submission (
  group_id BLOB PRIMARY KEY NOT NULL,
  submission_id TEXT NOT NULL,
  candidate BLOB NOT NULL
);
