-- A small shop database that Debezium can copy into Kafka.
CREATE TABLE customers (
  id serial PRIMARY KEY,
  name text NOT NULL,
  email text NOT NULL UNIQUE,
  city text,
  created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO customers (name, email, city) VALUES
  ('Sok Dara', 'dara@example.com', 'Phnom Penh'),
  ('Chan Sreymom', 'sreymom@example.com', 'Siem Reap'),
  ('Kim Vichea', 'vichea@example.com', 'Battambang');

-- Changes then also carry the row as it was before.
ALTER TABLE customers REPLICA IDENTITY FULL;
