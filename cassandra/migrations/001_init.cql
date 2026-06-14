CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3}
AND durable_writes = true;

USE warehouse;

-- Query: SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?;
-- Partition key (product_id, zone_id): point lookup for a product in a specific zone.
CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    supplier_id text,
    last_updated timestamp,
    PRIMARY KEY ((product_id, zone_id))
);

-- Query: SELECT * FROM inventory_by_product WHERE product_id = ?;
-- Partition key product_id, clustering zone_id: all zones for one product in one query.
CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    PRIMARY KEY (product_id, zone_id)
);

-- Query: SELECT * FROM inventory_by_zone WHERE zone_id = ?;
-- Partition key zone_id, clustering product_id: all products stored in a zone.
CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id text PRIMARY KEY,
    event_type text,
    processed_at timestamp
);

CREATE TABLE IF NOT EXISTS entity_versions (
    entity_key text PRIMARY KEY,
    last_event_timestamp timestamp
);

CREATE TABLE IF NOT EXISTS orders (
    order_id text PRIMARY KEY,
    status text,
    created_at timestamp,
    completed_at timestamp
);

CREATE TABLE IF NOT EXISTS order_items (
    order_id text,
    product_id text,
    zone_id text,
    quantity int,
    PRIMARY KEY (order_id, product_id, zone_id)
);

-- Audit trail: events per product ordered by time.
CREATE TABLE IF NOT EXISTS event_history (
    product_id text,
    event_timestamp timestamp,
    event_id text,
    event_type text,
    details text,
    PRIMARY KEY (product_id, event_timestamp, event_id)
) WITH CLUSTERING ORDER BY (event_timestamp DESC);
