CREATE TABLE IF NOT EXISTS guild_file_usage (
    file_hash TEXT NOT NULL,
    guild_id TEXT NOT NULL,
    send_count INTEGER NOT NULL DEFAULT 0,
    last_sent TEXT,
    PRIMARY KEY (file_hash, guild_id),
    FOREIGN KEY (file_hash) REFERENCES file_tracking(file_hash) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_gfu_guild_unsent
    ON guild_file_usage(guild_id, send_count);

INSERT INTO guild_file_usage (file_hash, guild_id, send_count, last_sent)
SELECT
    ft.file_hash,
    je.key AS guild_id,
    COALESCE(json_extract(je.value, '$.send_count'), 0) AS send_count,
    json_extract(je.value, '$.last_sent') AS last_sent
FROM file_tracking AS ft
JOIN json_each(ft.guild_usage) AS je
WHERE ft.guild_usage IS NOT NULL
  AND ft.guild_usage != '{}'
ON CONFLICT(file_hash, guild_id) DO UPDATE SET
    send_count = excluded.send_count,
    last_sent = excluded.last_sent;

