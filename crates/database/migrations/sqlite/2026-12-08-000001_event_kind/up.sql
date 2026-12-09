ALTER TABLE scan_events ADD COLUMN event_kind TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE scan_events ADD COLUMN intent_revision INTEGER NOT NULL DEFAULT 0;
