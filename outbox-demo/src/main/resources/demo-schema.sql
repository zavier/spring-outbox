CREATE TABLE IF NOT EXISTS orders (
    id         bigint PRIMARY KEY,
    status     text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
