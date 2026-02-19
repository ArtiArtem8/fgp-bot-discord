CREATE TABLE IF NOT EXISTS file_tracking (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    file_hash TEXT(64) NOT NULL UNIQUE,
    file_path TEXT NOT NULL,
    file_size INTEGER NOT NULL,
    converted_path TEXT,
    converted_hash TEXT(64),
    converted_size INTEGER,
    category TEXT NOT NULL,
    guild_usage TEXT DEFAULT "{}",
    created_at DATETIME NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_file_hash ON file_tracking (file_hash);
CREATE INDEX IF NOT EXISTS idx_converted_hash ON file_tracking (converted_hash);
CREATE INDEX IF NOT EXISTS idx_category ON file_tracking (category);
CREATE INDEX IF NOT EXISTS idx_guild_usage ON file_tracking (guild_usage);

