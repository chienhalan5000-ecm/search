-- migrate:up

-- Only for the sample trace of the skeleton. A migration in ECM-9 drops it.
CREATE TABLE dev_ping (
    id      uuid PRIMARY KEY,
    version bigint NOT NULL
);

-- migrate:down

DROP TABLE dev_ping;
