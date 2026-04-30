-- =============================================================
-- 02_load_items.sql
-- DnD Shops ΓÇö Seed all lookup tables and static data
-- Source: DnD_Shops SQL Server database (DnD_Int schema)
-- =============================================================

-- -------------------------
-- Currency
-- -------------------------

INSERT INTO default.currency (currency_id, currency_name, currency_abbrv_name) VALUES
(1, 'Copper',   'CP'),
(2, 'Silver',   'SP'),
(3, 'Electrum', 'EP'),
(4, 'Gold',     'GP'),
(5, 'Platinum', 'PP');

-- -------------------------
-- Item Rarity
-- -------------------------

INSERT INTO default.item_rarity VALUES
(1, 'Common',    0,     100),
(2, 'Uncommon',  101,   500),
(3, 'Rare',      501,   5000),
(4, 'Very Rare', 5001,  50000),
(5, 'Legendary', 50001, NULL);

-- -------------------------
-- Item Type
-- -------------------------

INSERT INTO default.item_type VALUES
(1, 'Potion',       'Alchemical compounds and mixtures, bottled for use'),
(2, 'Weapon',       'Tools of combat to inflict harm on hostile parties'),
(3, 'Armor',        'Protective gear designed to safeguard the user from dangerous intent'),
(4, 'Wondrous Item','Magical artifacts and items'),
(5, 'Gear',         'Miscellaneous apparel and items used in everyday adventuring life'),
(6, 'Treasure',     'Gold, jewels, and everything that glitters!');

-- -------------------------
-- Item Type Classification
-- -------------------------

INSERT INTO default.item_type_classification VALUES
(1, 'Simple Melee Weapon'),
(2, 'Simple Ranged Weapon'),
(3, 'Martial Melee Weapon'),
(4, 'Martial Ranged Weapon'),
(5, 'Ammunition'),
(6, 'Light Armor'),
(7, 'Medium Armor'),
(8, 'Heavy Armor'),
(9, 'Shield');

-- -------------------------
-- Item Subtype
-- -------------------------

INSERT INTO default.item_subtype VALUES
-- Potions
(1,  'Restoration', 1, NULL),
(2,  'Poison',      1, NULL),
(3,  'Alteration',  1, NULL),
-- Weapons - Simple Melee
(4,  'Dagger',       2, 1),
(5,  'Javelin',      2, 1),
(18, 'Club',         2, 1),
(19, 'Greatclub',    2, 1),
(20, 'Handaxe',      2, 1),
(21, 'Light Hammer', 2, 1),
(22, 'Mace',         2, 1),
(23, 'Quarterstaff', 2, 1),
(24, 'Sickle',       2, 1),
(25, 'Spear',        2, 1),
-- Weapons - Simple Ranged
(6,  'Shortbow',        2, 2),
(26, 'Crossbow, Light', 2, 2),
(27, 'Dart',            2, 2),
(28, 'Sling',           2, 2),
-- Weapons - Martial Melee
(7,  'Longsword',  2, 3),
(29, 'Battleaxe',  2, 3),
(30, 'Flail',      2, 3),
(31, 'Glaive',     2, 3),
(32, 'Greatsword', 2, 3),
(33, 'Halberd',    2, 3),
(34, 'Lance',      2, 3),
(35, 'Maul',       2, 3),
(36, 'Morningstar',2, 3),
(37, 'Pike',       2, 3),
(38, 'Rapier',     2, 3),
(39, 'Scimitar',   2, 3),
(40, 'Shortsword', 2, 3),
(41, 'Trident',    2, 3),
(42, 'War Pick',   2, 3),
(43, 'Warhammer',  2, 3),
(44, 'Whip',       2, 3),
(71, 'Greataxe',   2, 3),
-- Weapons - Martial Ranged
(8,  'Crossbow, Hand',  2, 4),
(45, 'Blowgun',         2, 4),
(46, 'Crossbow, Heavy', 2, 4),
(47, 'Longbow',         2, 4),
(48, 'Net',             2, 4),
-- Ammunition
(49, 'Arrows',         2, 5),
(50, 'Blowgun Needles',2, 5),
(51, 'Crossbow Bolts', 2, 5),
(52, 'Sling Bullets',  2, 5),
-- Armor - Light
(9,  'Leather',         3, 6),
(10, 'Padded',          3, 6),
(11, 'Studded Leather', 3, 6),
-- Armor - Medium
(12, 'Hide',        3, 7),
(53, 'Breastplate', 3, 7),
(54, 'Half Plate',  3, 7),
(55, 'Chain Shirt', 3, 7),
(56, 'Scale Mail',  3, 7),
-- Armor - Heavy
(57, 'Ring Mail',   3, 8),
(58, 'Plate',       3, 8),
(59, 'Chain Mail',  3, 8),
(60, 'Splint',      3, 8),
-- Shield
(61, 'Shield', 3, 9),
-- Wondrous Items
(62, 'Amulet',     4, NULL),
(63, 'Misc',       4, NULL),
(64, 'Bag',        4, NULL),
(65, 'Ring',       4, NULL),
(66, 'Boots',      4, NULL),
(67, 'Circlet',    4, NULL),
(68, 'Robes',      4, NULL),
(69, 'Belt',       4, NULL),
(70, 'Cloak',      4, NULL),
(72, 'Hat',        4, NULL),
(73, 'Tome',       4, NULL),
(74, 'Instrument', 4, NULL),
(75, 'Wand',       4, NULL),
(76, 'Orb',        4, NULL),
(77, 'Rod',        4, NULL),
(78, 'Scroll',     4, NULL),
(79, 'Staff',      4, NULL),
-- Gear
(13, 'Apparel', 5, NULL),
(14, 'Kit',     5, NULL),
(15, 'Tool',    5, NULL),
(16, 'Misc',    5, NULL),
-- Treasure
(17, 'Jewellry', 6, NULL);

-- -------------------------
-- Character Type
-- -------------------------

INSERT INTO default.character_type VALUES
(1, 'Player'),
(2, 'Shop');

-- -------------------------
-- Users (passwords excluded)
-- -------------------------

INSERT INTO default.users VALUES
(1, 'PaulC'),
(2, 'PeterL');

-- -------------------------
-- Groups
-- -------------------------

INSERT INTO default.groups VALUES
(1, 'DnD_Warehouse Internal', 1),
(2, 'Thedas Campaign',        1),
(3, 'Imperial Guard',         2);

-- -------------------------
-- Characters
-- -------------------------

INSERT INTO default.characters VALUES
(1, 'The Curator',      1),
(2, 'DnD_Warehouse',   2),
(3, 'The Copper Scarab',2),
(4, 'Galnar Ironsides', 1),
(5, 'Zem Urzug',        1),
(6, 'Nytalion',         1),
(7, 'Fonlea Bricces',   1),
(8, 'Darro Ironcloak',  1);