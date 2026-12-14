CREATE TABLE doctors (
    id int PRIMARY KEY,
    name text NOT NULL,
    metadata jsonb NOT NULL
);
CREATE INDEX doctors_metadata_gin ON doctors USING gin (metadata);

CREATE TABLE slots (
    doctor_id int REFERENCES doctors,
    slot_no int,
    starts_at timestamp NOT NULL,
    fee int NOT NULL CHECK (fee > 0),
    status text NOT NULL DEFAULT 'free' CHECK (status IN ('free', 'booked')),
    PRIMARY KEY (doctor_id, slot_no)
);

CREATE TABLE appointments (
    id uuid DEFAULT gen_random_uuid(),
    doctor_id int NOT NULL,
    slot_no int NOT NULL,
    patient text NOT NULL,
    status text NOT NULL DEFAULT 'active',
    idempotency_key text NOT NULL,
    created_at timestamptz DEFAULT now(),
    PRIMARY KEY (doctor_id, id),
    UNIQUE (doctor_id, idempotency_key),
    FOREIGN KEY (doctor_id, slot_no) REFERENCES slots
) PARTITION BY HASH (doctor_id);

CREATE TABLE appointments_p0 PARTITION OF appointments FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE appointments_p1 PARTITION OF appointments FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE appointments_p2 PARTITION OF appointments FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE appointments_p3 PARTITION OF appointments FOR VALUES WITH (MODULUS 4, REMAINDER 3);
CREATE UNIQUE INDEX one_active_appointment ON appointments (doctor_id, slot_no) WHERE status = 'active';

CREATE TABLE outbox (
    id bigserial PRIMARY KEY,
    doctor_id int NOT NULL,
    payload jsonb NOT NULL,
    published_at timestamptz
);
CREATE INDEX outbox_pending ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE processed_messages (message_id uuid PRIMARY KEY);
CREATE TABLE doctor_stats (doctor_id int PRIMARY KEY, sold int NOT NULL, revenue bigint NOT NULL);

INSERT INTO doctors VALUES
    (1, 'Dr. Akhmetova', '{"city": "Almaty", "specialty": "therapist"}'),
    (2, 'Dr. Serikov', '{"city": "Astana", "specialty": "cardiologist"}'),
    (3, 'Dr. Kim', '{"city": "Almaty", "specialty": "dentist"}');
INSERT INTO slots (doctor_id, slot_no, starts_at, fee)
    SELECT d.id, n, timestamp '2027-01-11 09:00' + (n - 1) * interval '30 minutes', 5000
    FROM doctors d, generate_series(1, 20) n;
