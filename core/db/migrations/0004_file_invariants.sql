-- Validate legacy rows while copying. Any invalid value aborts the entire migration.
-- Version 3 is reserved by the owner's local weather draft.
CREATE TABLE file_tracking_checked (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_hash TEXT NOT NULL UNIQUE
        CHECK (length(file_hash) BETWEEN 1 AND 64
               AND file_hash NOT GLOB '*[^A-Za-z0-9_-]*'),
    file_path TEXT NOT NULL CHECK (length(file_path) > 0),
    file_size INTEGER NOT NULL CHECK (file_size >= 0),
    converted_path TEXT,
    converted_hash TEXT,
    converted_size INTEGER CHECK (converted_size >= 0),
    category TEXT NOT NULL CHECK (category IN ('meme', 'private')),
    guild_usage TEXT DEFAULT '{}',
    created_at TEXT NOT NULL CHECK (julianday(created_at) IS NOT NULL),
    CHECK (
        (converted_path IS NULL AND converted_hash IS NULL AND converted_size IS NULL)
        OR
        (converted_path IS NOT NULL AND length(converted_path) > 0
         AND converted_hash IS NOT NULL AND length(converted_hash) BETWEEN 1 AND 64
         AND converted_hash NOT GLOB '*[^A-Za-z0-9_-]*'
         AND converted_size IS NOT NULL)
    )
) STRICT;

INSERT INTO file_tracking_checked SELECT * FROM file_tracking;

CREATE TABLE guild_file_usage_checked (
    file_hash TEXT NOT NULL,
    guild_id TEXT NOT NULL CHECK (length(guild_id) > 0),
    send_count INTEGER NOT NULL DEFAULT 0 CHECK (send_count >= 0),
    last_sent TEXT CHECK (last_sent IS NULL OR julianday(last_sent) IS NOT NULL),
    PRIMARY KEY (file_hash, guild_id),
    FOREIGN KEY (file_hash) REFERENCES file_tracking_checked(file_hash) ON DELETE CASCADE
) STRICT;

INSERT INTO guild_file_usage_checked SELECT * FROM guild_file_usage;
DROP TABLE guild_file_usage;
DROP TABLE file_tracking;
ALTER TABLE file_tracking_checked RENAME TO file_tracking;
ALTER TABLE guild_file_usage_checked RENAME TO guild_file_usage;

-- file_hash already has the UNIQUE index. The legacy JSON snapshot is not queried.
CREATE INDEX idx_converted_hash ON file_tracking(converted_hash);
CREATE INDEX idx_category ON file_tracking(category);
CREATE INDEX idx_gfu_guild_unsent ON guild_file_usage(guild_id, send_count);
