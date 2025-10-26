CREATE TABLE globals (
    key text NOT NULL PRIMARY KEY,
    value text NOT NULL
);

CREATE TABLE indexed_transactions (
    id bigserial NOT NULL PRIMARY KEY,
    tx_hash text NOT NULL UNIQUE
);

CREATE TABLE masters (
    id serial NOT NULL PRIMARY KEY,
    address text NOT NULL UNIQUE,
    enabled boolean NOT NULL DEFAULT true,
    version int NOT NULL DEFAULT 1
);

CREATE TABLE coins (
    id bigserial NOT NULL PRIMARY KEY,
    master_id int NOT NULL REFERENCES masters(id),
    address text NOT NULL UNIQUE,
    total_supply numeric NOT NULL,
    admin text NOT NULL,
    ttl bigint NOT NULL,
    last_trade_date bigint NOT NULL,
    ton_liq_collected numeric NOT NULL,
    bcl_supply numeric NOT NULL,
    liq_supply numeric NOT NULL,
    author_address text NOT NULL,
    fee_address text NOT NULL,
    trading_fee_numerator int NOT NULL,
    trading_fee_denominator int NOT NULL,
    trading_enabled boolean NOT NULL,
    referral text NOT NULL,
    referral_partner text NOT NULL,
    trading_close_fee numeric NOT NULL,
    lp_receiver text NOT NULL,
    name text NOT NULL,
    symbol text NOT NULL,
    decimals int NOT NULL,
    image text NOT NULL,
    description text NOT NULL,
    social_links text[],
    router_address text NOT NULL,
    router_pton_wallet_address text NOT NULL,
    created_at bigint NOT NULL,
    query_id numeric NOT NULL,
    tx_hash text NOT NULL,
    tx_utime bigint NOT NULL,
    tx_lt bigint NOT NULL
);

CREATE TABLE trades (
    id bigserial NOT NULL PRIMARY KEY,
    coin_id bigint NOT NULL REFERENCES coins(id),
    is_buy boolean NOT NULL,
    trader text NOT NULL,
    ton_value numeric NOT NULL,
    supply_delta numeric NOT NULL,
    new_supply numeric NOT NULL,
    ton_liq_collected numeric NOT NULL,
    referral text NOT NULL,
    referral_partner text NOT NULL,
    created_at bigint NOT NULL,
    query_id numeric NOT NULL,
    tx_hash text NOT NULL,
    tx_utime bigint NOT NULL,
    tx_lt bigint NOT NULL
);

CREATE TABLE bonded_coins (
    id bigserial NOT NULL PRIMARY KEY,
    coin_id bigint NOT NULL UNIQUE REFERENCES coins(id),
    ton_liq numeric NOT NULL,
    jetton_liq numeric NOT NULL,
    created_at bigint NOT NULL,
    query_id numeric NOT NULL,
    tx_hash text NOT NULL,
    tx_utime bigint NOT NULL,
    tx_lt bigint NOT NULL
);

CREATE TABLE events (
    id bigserial NOT NULL PRIMARY KEY,
    coin_id bigint NOT NULL REFERENCES coins(id),
    coin_address text NOT NULL,
    event_type int NOT NULL,
    db_ref bigint NOT NULL,
    event_data jsonb NOT NULL,
    tx_hash text NOT NULL,
    tx_utime bigint NOT NULL,
    tx_lt bigint NOT NULL,
    query_id numeric NOT NULL
);

CREATE INDEX ON events(coin_id, id);
