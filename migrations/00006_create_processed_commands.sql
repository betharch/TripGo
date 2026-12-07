-- +goose Up
CREATE TABLE IF NOT EXISTS processed_commands (
    command_id   UUID PRIMARY KEY,
    trip_id      UUID NOT NULL REFERENCES trips(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS processed_commands_processed_at_idx
    ON processed_commands (processed_at);

-- +goose Down
DROP TABLE IF EXISTS processed_commands;
