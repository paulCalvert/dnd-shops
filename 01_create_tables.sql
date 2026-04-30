-- =============================================================
-- 01_create_tables.sql
-- DnD Shops ΓÇö Create all core Delta tables
-- Translated from SQL Server DnD_Int schema
-- =============================================================

-- -------------------------
-- Lookup Tables
-- -------------------------

CREATE TABLE IF NOT EXISTS default.item_rarity (
    item_rarity_id    INT,
    item_rarity_name  STRING,
    min_value         INT,
    max_value         INT
);

CREATE TABLE IF NOT EXISTS default.item_type (
    item_type_id          INT,
    item_type_name        STRING,
    item_type_description STRING
);

CREATE TABLE IF NOT EXISTS default.item_type_classification (
    item_type_classification_id   INT,
    item_type_classification_name STRING
);

CREATE TABLE IF NOT EXISTS default.item_subtype (
    item_subtype_id             INT,
    item_subtype_name           STRING,
    item_type_id                INT,
    item_type_classification_id INT
);

CREATE TABLE IF NOT EXISTS default.currency (
    currency_id         INT,
    currency_name       STRING,
    currency_abbrv_name STRING
);

CREATE TABLE IF NOT EXISTS default.damage_types (
    damage_type_id   INT,
    damage_type_name STRING
);

CREATE TABLE IF NOT EXISTS default.weapon_properties (
    weapon_properties_id   INT,
    weapon_properties_name STRING
);

CREATE TABLE IF NOT EXISTS default.weapon_ranges (
    item_subtype_id INT,
    min_range       INT,
    max_range       INT
);

CREATE TABLE IF NOT EXISTS default.weapon_versatility (
    item_subtype_id              INT,
    weapon_versatility_2hand_dmg STRING
);

-- -------------------------
-- Core Item Catalog
-- -------------------------

CREATE TABLE IF NOT EXISTS default.items (
    item_id             INT,
    item_name           STRING,
    item_description    STRING,
    item_weight         DOUBLE,
    item_ac             INT,
    item_stealth_disadv BOOLEAN,
    item_damage         STRING,
    damage_type_id      INT,
    weapon_property_id1 INT,
    weapon_property_id2 INT,
    weapon_property_id3 INT,
    weapon_property_id4 INT,
    weapon_property_id5 INT,
    item_subtype_id     STRING,  -- comma-separated for multi-subtype items
    item_rarity_id      INT,
    currency_id         INT,
    item_min_price      INT,
    item_max_price      INT,
    item_min_extra_cost INT,
    item_max_extra_cost INT
);

-- -------------------------
-- Characters & Users
-- -------------------------

CREATE TABLE IF NOT EXISTS default.character_type (
    character_type_id   INT,
    character_type_name STRING
);

CREATE TABLE IF NOT EXISTS default.users (
    user_id   INT,
    user_name STRING
);

CREATE TABLE IF NOT EXISTS default.groups (
    group_id   INT,
    group_name STRING,
    user_id    INT
);

CREATE TABLE IF NOT EXISTS default.characters (
    character_id      INT,
    character_name    STRING,
    character_type_id INT
);

CREATE TABLE IF NOT EXISTS default.character_money (
    character_money_id BIGINT GENERATED ALWAYS AS IDENTITY,
    character_id       INT,
    currency_id        INT,
    amount             INT
);

-- -------------------------
-- Inventory & Transactions
-- -------------------------

CREATE TABLE IF NOT EXISTS default.inventory (
    inventory_id         BIGINT GENERATED ALWAYS AS IDENTITY,
    item_id              INT,
    item_subtype_id      INT,
    character_id         INT,
    group_id             INT,
    current_value        INT,
    inventory_added_date TIMESTAMP
);

CREATE TABLE IF NOT EXISTS default.transactions (
    transaction_id    BIGINT GENERATED ALWAYS AS IDENTITY,
    inventory_id      BIGINT,
    item_id           INT,
    item_subtype_id   INT,
    from_character_id INT,
    to_character_id   INT,
    transaction_value INT,
    transaction_date  TIMESTAMP
);