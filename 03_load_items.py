# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Load all CSV item tables into one unified items table (DND-9 price fix)
# MAGIC
# MAGIC **What changed from the original 03 (DND-9, Paul's picks 2026-11-24: 1c + A)**
# MAGIC
# MAGIC | | Original | Fixed |
# MAGIC |---|---|---|
# MAGIC | Price source | cost column only, every digit kept (`"5 cp"` → 5, `"16,500,000"` → 16500000) | **1c**: the description's `Cost:` text first, else the cost column |
# MAGIC | Units | everything treated as gp | cp / sp / gp / pp read from the text; bare numbers in armor, adventuring gear and other items are copper (how those CSVs were typed) |
# MAGIC | Storage | `INT` gp (0.05 gp darts can't be stored) | **A**: `DECIMAL(14,2)` gp |
# MAGIC | Rarity | gp bands on the wrong number | same gp bands, on the corrected price |
# MAGIC
# MAGIC Backup of the original: `_backup/03_load_items.ORIGINAL_2026-11-25.py` (local) — the Git-folder copy gets replaced under the same name only on Paul's OK.
# MAGIC
# MAGIC Tested by `T04_item_prices` (unit-aware parse) and `T08_dnd9_price_variants` (variant 1c-A: 547 priced items, 246 price changes vs. today).
# MAGIC
# MAGIC **Writes to `workspace.dnd_shops_wip.items` by default. It refuses to write to `default`** — swapping the real `default.items` is a separate step after the WIP rebuild checks out.
# MAGIC
# MAGIC **Duplicate items (2026-12-23, widget `dedupe_items`, default yes).** The PDF extraction wrote some items more than once:
# MAGIC - **fragment**: a long item split across pages, one row per page. Only one row carries the cost; the rest have cost `0` (other_items) or blank (wondrous). The `0` rows became 0 gp Commons and 04 stocked ~9,700 units of them (all 43 are magic items: Ioun Stones, Robe of the Archmagi, Cubic Gate...)
# MAGIC - **duplicate**: the same item in two or three CSVs, same price (Bag of Holding in wondrous_items and other_items, filed as Misc Gear). 56 rows
# MAGIC
# MAGIC Both keep their row and item_id (ids must not shift), lose their price and rarity (= not for sale, like every other unpriced item), and are listed in `item_aliases` (alias → canonical item) so 11 can move units owned by adventurers and shops onto the canonical item. Tested by `T12_dup_items`.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("target_table", "workspace.dnd_shops_wip.items")
TARGET = dbutils.widgets.get("target_table").strip()
dbutils.widgets.dropdown("allow_default", "no", ["no", "yes"])
if (".default." in f".{TARGET}." or TARGET.lower().startswith("default.")) and dbutils.widgets.get("allow_default") != "yes":
    raise ValueError(f"Refusing to write {TARGET}: set allow_default=yes (Paul OK'd the DND-9 swap 2026-12-03)")

SRC = "workspace.default"

# Duplicate/fragment rows → not for sale + item_aliases (see header). "no" = the 2026-12-03 behaviour
dbutils.widgets.dropdown("dedupe_items", "yes", ["yes", "no"])
DEDUPE = dbutils.widgets.get("dedupe_items") == "yes"

# Lost "ff" ligature in 27 names (PDF import): NUL byte → "ff", and "Sta of …" → "Staff of …". "no" = names as in default.items
dbutils.widgets.dropdown("fix_names", "yes", ["yes", "no"])
FIX_NAMES = dbutils.widgets.get("fix_names") == "yes"
ALIASES = TARGET.rsplit(".", 1)[0] + ".item_aliases"

# DND-9 descriptions. "current" = the CSV text as it is today.
# "srd" (Paul's picks 2026-11-25) = SRD text (CC-BY-4.0, 2024 wording preferred) for exact + family matches,
# T07-cleaned CSV text for everything else (121 matched-but-no-SRD-prose + 119 homebrew).
# Needs workspace.dnd_shops_wip.item_descriptions_srd (load it with wip/tools/stage_srd.py first).
dbutils.widgets.dropdown("description_source", "srd", ["srd", "current"])
DESCRIPTION_SOURCE = dbutils.widgets.get("description_source")
SRD_STAGING = "workspace.dnd_shops_wip.item_descriptions_srd"
SRD_ATTRIBUTION = (
    "Item descriptions include material from the System Reference Document 5.2 (SRD 5.2) and 5.1 (SRD 5.1) "
    "by Wizards of the Coast LLC, https://www.dndbeyond.com/srd, licensed under the Creative Commons "
    "Attribution 4.0 International License, https://creativecommons.org/licenses/by/4.0/legalcode. "
    "SRD text sourced via the 5e-bits/5e-database project."
)

# Copper per unit
UNIT_CP = {"C": 1, "CP": 1, "COPPER": 1, "S": 10, "SP": 10, "SILVER": 10,
           "G": 100, "GP": 100, "GOLD": 100, "P": 1000, "PP": 1000, "PLATINUM": 1000}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Price parsing helpers
# MAGIC Replaces `clean_cost()`, which stripped every non-digit (`"1.5 gp"` → 15, `"5 cp"` → 5 gp).

# COMMAND ----------
NUM = r"([0-9][0-9,]*(?:[.][0-9]+)?)"

def _unit_cp(unit_col, default_cp):
    """Copper per unit for a unit string; unknown or empty → default_cp. One CASE expression."""
    case = F.when(unit_col.isNull() | (F.trim(unit_col) == ""), F.lit(default_cp))
    for unit, cp in UNIT_CP.items():
        case = case.when(F.upper(unit_col) == unit, F.lit(cp))
    return case.otherwise(F.lit(default_cp))

def _num(num_str_col):
    """'16,500,000' / '1.5' → double; '' → null."""
    # Only cast strings that are clean numbers: serverless runs ANSI mode, where a bad cast throws instead of returning null
    cleaned = F.regexp_replace(num_str_col, ",", "")
    return F.when(cleaned.rlike(r"^[0-9]+(\.[0-9]+)?$"), cleaned.cast("double"))

def column_cp(cost_col, bare_is_copper):
    """Cost column → copper. Leading number + optional unit; bare numbers are copper for some CSVs."""
    raw = F.trim(cost_col.cast("string"))
    num = _num(F.regexp_extract(raw, r"^" + NUM, 1))
    unit = F.regexp_extract(raw, r"^[0-9][0-9,]*(?:[.][0-9]+)?\s*([A-Za-z]*)", 1)
    bare_cp = 1 if bare_is_copper else 100
    cp = F.when(unit == "", F.lit(bare_cp)).otherwise(_unit_cp(unit, 100))
    return F.when(raw.rlike(r"^[0-9]"), F.round(num * cp).cast("long"))

def text_cp(desc_col, cost_col):
    """'Cost: 1,000 gp' in the description (or in the cost column, when a CSV shift put text there) → copper."""
    blob = F.concat_ws(" ", desc_col, cost_col.cast("string"))
    pat = r"[Cc]?ost:\s*" + NUM + r"\s*([A-Za-z]+)"
    num = _num(F.regexp_extract(blob, pat, 1))
    unit = F.regexp_extract(blob, pat, 2)
    return F.round(num * _unit_cp(unit, 100)).cast("long")

def price_gp(desc_col, cost_col, bare_is_copper):
    """DND-9 1c-A: description text first, then the cost column; DECIMAL(14,2) gp."""
    cp = F.coalesce(text_cp(desc_col, cost_col), column_cp(cost_col, bare_is_copper))
    return (cp / F.lit(100)).cast("decimal(14,2)")

def rarity_id(gp_col):
    """Same gp bands as the original 03, on the corrected price."""
    return (
        F.when(gp_col.isNull(),   F.lit(None).cast("int"))
         .when(gp_col <= 100,     F.lit(1))   # Common
         .when(gp_col <= 500,     F.lit(2))   # Uncommon
         .when(gp_col <= 5000,    F.lit(3))   # Rare
         .when(gp_col <= 50000,   F.lit(4))   # Very Rare
         .otherwise(              F.lit(5))   # Legendary
    )

# COMMAND ----------
# MAGIC %md
# MAGIC ## One spec per source CSV
# MAGIC Same columns and subtypes as the original 03. `bare_is_copper` = that CSV typed copper prices as bare numbers (T04).

# COMMAND ----------
SOURCES = [
    # table,             name col,            description col,           cost col,          bare_is_copper, subtype
    ("armor",            "armor_name",        "armor_description",       "actual_cost",      True,  None),
    ("weapons",          "weapon_name",       None,                      "weapon_cost",      False, None),
    ("tools",            "tool_name",         "tool_description",        "tool_cost",        False, "15"),  # Tool
    ("wondrous_items",   "wonder_item_name",  "wonder_item_description", "wonder_item_cost", False, "63"),  # Misc Wondrous
    ("adventuring_gear", "adv_gear_name",     "adv_gear_description",    "actual_cost",      True,  "16"),  # Misc Gear
    ("potions_and_oils", "potion_name",       "potion_description",      "potion_cost",      False, "3"),   # Alteration
    ("poisons",          "poison_name",       "poison_description",      "poison_cost",      False, "2"),   # Poison
    ("other_items",      "other_item_name",   "other_item_description",  "actual_cost",      True,  "16"),  # Misc Gear
]

def subtype_expr(table, fixed):
    if table == "armor":
        c = F.col("armor_class")
        return (F.when(c == "Light", F.lit("9")).when(c == "Medium", F.lit("12"))
                 .when(c == "Heavy", F.lit("57")).when(c == "Shield", F.lit("61")).otherwise(F.lit("63")))
    if table == "weapons":
        c = F.col("weapon_class")
        return (F.when(c == "Simple Melee", F.lit("4")).when(c == "Simple Ranged", F.lit("6"))
                 .when(c == "Martial Melee", F.lit("7")).when(c == "Martial Ranged", F.lit("8"))
                 .otherwise(F.lit("63")))
    return F.lit(fixed)

def load_source(order, table, name_col, desc_col, cost_col, bare_is_copper, fixed_subtype):
    df = spark.table(f"{SRC}.{table}")
    desc = F.col(desc_col) if desc_col else F.lit(None).cast("string")
    gp = price_gp(desc, F.col(cost_col), bare_is_copper)
    return df.select(
        F.lit(order).alias("_src_order"),
        F.monotonically_increasing_id().alias("_src_row"),
        F.col(name_col).alias("item_name"),
        desc.alias("item_description"),
        F.lit(None).cast("double").alias("item_weight"),
        (F.when(F.trim(F.col("armor_ac").cast("string")).rlike(r"^[0-9]+$"), F.trim(F.col("armor_ac").cast("string")).cast("int"))
         if table == "armor" else F.lit(None).cast("int")).alias("item_ac"),
        F.lit(False).alias("item_stealth_disadv"),
        (F.col("weapon_damage") if table == "weapons" else F.lit(None)).cast("string").alias("item_damage"),
        F.lit(None).cast("int").alias("damage_type_id"),
        *[F.lit(None).cast("int").alias(f"weapon_property_id{i}") for i in range(1, 6)],
        subtype_expr(table, fixed_subtype).alias("item_subtype_id"),
        rarity_id(gp).alias("item_rarity_id"),
        F.lit(4).alias("currency_id"),              # gp
        gp.alias("item_min_price"),
        gp.alias("item_max_price"),
        F.lit(None).cast("int").alias("item_min_extra_cost"),
        F.lit(None).cast("int").alias("item_max_extra_cost"),
    )

parts = [load_source(i, *s) for i, s in enumerate(SOURCES)]
all_items = parts[0]
for p in parts[1:]:
    all_items = all_items.unionByName(p)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Sequential item_ids
# MAGIC Same order as the original 03 (source by source, CSV order inside each), so ids line up with `default.items` and `default.inventory`.
# MAGIC The original ordered by `monotonically_increasing_id()` across the union; this orders by (source, row) explicitly, which is the same order without relying on it.

# COMMAND ----------
w = Window.orderBy("_src_order", "_src_row")
numbered = all_items.withColumn("item_id", F.row_number().over(w))
final = numbered.select(
    F.col("item_id").cast("int"),
    "item_name", "item_description", "item_weight", "item_ac", "item_stealth_disadv",
    "item_damage", "damage_type_id",
    *[f"weapon_property_id{i}" for i in range(1, 6)],
    F.col("item_subtype_id").cast("string"),
    F.col("item_rarity_id").cast("int"),
    F.col("currency_id").cast("int"),
    F.col("item_min_price").cast("decimal(14,2)"),
    F.col("item_max_price").cast("decimal(14,2)"),
    F.col("item_min_extra_cost").cast("int"),
    F.col("item_max_extra_cost").cast("int"),
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Descriptions (DND-9)
# MAGIC Runs after item_ids are assigned, so the SRD staging table joins on item_id. Prices are already computed above from the raw CSV text, so swapping the text can't move a price.
# MAGIC
# MAGIC 1. **T07 cleanup** on every description (the CSV text lost ligature letters in the PDF extraction): repair a lowercase first word from the sentence-start vocabulary, then fix the broken labels (`ost:` → `Cost:`, `C:` → `AC:`, ...). Only inserts letters, never removes them (T07 TC02)
# MAGIC 2. **SRD text** replaces it where the item matched an SRD entry that has prose (exact name or family, e.g. Vicious Club → Vicious Weapon). Everything else keeps its T07-cleaned text
# MAGIC
# MAGIC Replaces: T07's SQL temp views `desc_cap_vocab` / `desc_first_word_fix` / `items_desc_proposed` (same rules, DataFrame API)

# COMMAND ----------
LABEL_FIXES = [  # (pattern, replacement), applied in this order. Same as T07
    (r"(^|\s)C:", "$1AC:"),
    (r"(^|\s)apacity:", "$1Capacity:"),
    (r"(^|\s)lassification:", "$1Classification:"),
    (r"(^|\s)P?roper(t)?ies:", "$1Properties:"),
    (r"(^|\s)ost:", "$1Cost:"),
]
PREFIXES = list("abcdefghijklmnopqrstuvwxyz") + ["th", "ti"]

def t07_cleanup(df):
    """Ligature-loss repair from T07. Keyed by item_id; returns df with item_description cleaned."""
    # Sentence-start vocabulary: capitalized words as they appear in the text, freq >= 3
    cap_vocab = (df.select(F.explode(F.expr(r"regexp_extract_all(item_description, '\\b([A-Z][a-z]+)\\b', 1)")).alias("word"))
                   .groupBy("word").agg(F.count("*").alias("freq"))
                   .filter("freq >= 3"))
    broken = (df.filter(F.col("item_description").rlike(r"^[a-z]+\b(?!:)"))
                .select("item_id", F.regexp_extract("item_description", r"^([a-z]+)\b(?!:)", 1).alias("first_word")))
    prefixes = spark.createDataFrame([(p,) for p in PREFIXES], "prefix STRING")
    cand = F.concat(F.upper(F.substring("prefix", 1, 1)), F.expr("substring(prefix, 2)"), F.col("first_word"))
    best = (broken.crossJoin(prefixes).withColumn("cand", cand)
              .join(cap_vocab, F.col("cand") == F.col("word"))
              .withColumn("_rn", F.row_number().over(
                  Window.partitionBy("item_id").orderBy(F.col("freq").desc(), F.col("prefix"))))
              .filter("_rn = 1")
              .select("item_id", "first_word",
                      # lone "n" is always "An" here ("An Ioun stone"); vocab alone picks "On"
                      F.when(F.col("first_word") == "n", F.lit("An")).otherwise(F.col("cand")).alias("repaired_word")))
    fixed = (df.join(best, "item_id", "left")
               .withColumn("item_description", F.when(F.col("repaired_word").isNotNull(),
                   F.concat(F.col("repaired_word"), F.expr("substring(item_description, length(first_word) + 1)")))
                   .otherwise(F.col("item_description")))
               .drop("first_word", "repaired_word"))
    for pat, rep in LABEL_FIXES:
        fixed = fixed.withColumn("item_description", F.regexp_replace("item_description", pat, rep))
    return fixed

def apply_descriptions(df, source):
    if source == "current":
        return df, 0
    if source != "srd":
        raise ValueError(f"description_source={source!r}: use 'srd' or 'current'")
    if not spark.catalog.tableExists(SRD_STAGING):
        raise ValueError(f"{SRD_STAGING} is missing: run wip/tools/stage_srd.py --apply first")
    srd = spark.table(SRD_STAGING)
    # Guard: the staging file was matched against default.items; ids/names must still line up
    n_srd = srd.count()
    # NUL-stripped compare: 22 names carry a NUL where the PDF lost an "ff" ligature ("Sta\x00 of Power");
    # stage_srd.py strips NULs, the item names here still have them
    nonul = lambda c: F.regexp_replace(c, r"\x00", "")
    bad = df.join(srd.select("item_id", F.col("item_name").alias("srd_item_name")), "item_id", "full_outer") \
            .filter(~nonul(F.col("item_name")).eqNullSafe(nonul(F.col("srd_item_name")))).count()
    if n_srd != df.count() or bad:
        raise ValueError(f"{SRD_STAGING}: {n_srd} rows, {bad} id/name mismatches vs this build. Re-run match_srd.py + stage_srd.py")
    use = (srd.filter(F.col("match_type").isin("exact", "family") & (F.length(F.trim("srd_description")) > 0))
              .select("item_id", F.col("srd_description")))
    out = (t07_cleanup(df).join(use, "item_id", "left")
             .withColumn("item_description", F.coalesce("srd_description", "item_description"))
             .drop("srd_description"))
    return out.select(*df.columns), use.count()

final, n_from_srd = apply_descriptions(final, DESCRIPTION_SOURCE)
print(f"descriptions: source={DESCRIPTION_SOURCE}, {n_from_srd} from SRD (match_srd.py 2026-11-25: 415 exact + 91 family = 506)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Duplicate items (fragments + cross-CSV copies)
# MAGIC Same name = same item (case and NUL bytes ignored). Per name, the **canonical** row is the priced one from the CSV the item belongs in:
# MAGIC
# MAGIC | Rank | Source |
# MAGIC |---|---|
# MAGIC | 1 | armor / weapons with a real class (Light, Martial Melee...) |
# MAGIC | 2 | wondrous_items |
# MAGIC | 3 | tools |
# MAGIC | 4 | potions_and_oils |
# MAGIC | 5 | poisons |
# MAGIC | 6 | adventuring_gear |
# MAGIC | 7 | other_items (subtype Misc Gear for everything) |
# MAGIC | 8 | armor / weapons with no class (a wondrous item or a vial that landed in the wrong CSV) |
# MAGIC
# MAGIC Ties → lowest item_id. Every other row of that name becomes an alias:
# MAGIC - **fragment**: priced exactly 0 and the name has another row. A unique 0 gp item (Dead Rat, River Stone: 23 junk trinkets) is real and stays
# MAGIC - **duplicate**: priced > 0, but another priced row of the same name ranks higher
# MAGIC
# MAGIC Unpriced (NULL) rows of a duplicated name were never for sale and are left alone. A fragment whose name has no priced row (Dagger of Wounding, Greatsword of Sharpness: weapon-variant pages) gets canonical_item_id NULL.

# COMMAND ----------
def find_aliases(numbered):
    """Alias rows (item_id, canonical_item_id, reason) from the numbered union, before descriptions."""
    name_key = F.lower(F.trim(F.regexp_replace("item_name", r"\x00", "")))
    src, sub = F.col("_src_order"), F.col("item_subtype_id")
    src_rank = (F.when(src.isin(0, 1) & (sub != "63"), 1)  # armor / weapons with a class
                 .when(src == 3, 2)                       # wondrous_items
                 .when(src == 2, 3)                       # tools
                 .when(src == 5, 4)                       # potions_and_oils
                 .when(src == 6, 5)                       # poisons
                 .when(src == 4, 6)                       # adventuring_gear
                 .when(src == 7, 7)                       # other_items
                 .otherwise(8))                           # armor / weapons, no class
    df = numbered.select("item_id", name_key.alias("name_key"), F.col("item_min_price").alias("gp"),
                         src_rank.alias("src_rank"))
    by_name = Window.partitionBy("name_key")
    df = df.withColumn("n_rows", F.count("*").over(by_name))
    priced = df.filter(F.col("gp") > 0)
    canon = (priced.withColumn("_rn", F.row_number().over(by_name.orderBy("src_rank", "item_id")))
                   .groupBy("name_key")
                   .agg(F.min(F.when(F.col("_rn") == 1, F.col("item_id"))).alias("canonical_item_id"),
                        F.count("*").alias("n_priced")))
    cand = df.join(canon, "name_key", "left")
    is_frag = (F.col("gp") == 0) & (F.col("n_rows") > 1)
    is_dup = (F.col("gp") > 0) & (F.col("n_priced") > 1) & (F.col("item_id") != F.col("canonical_item_id"))
    return (cand.filter(is_frag | is_dup)
                .select(F.col("item_id").cast("int"),
                        F.col("canonical_item_id").cast("int"),
                        F.when(is_frag, F.lit("fragment")).otherwise(F.lit("duplicate")).alias("reason")))

if DEDUPE:
    aliases = find_aliases(numbered)
    flagged = aliases.select("item_id", F.lit(True).alias("_alias"))
    final = (final.join(flagged, "item_id", "left")
                  .withColumn("item_min_price", F.when(F.col("_alias"), F.lit(None)).otherwise(F.col("item_min_price")).cast("decimal(14,2)"))
                  .withColumn("item_max_price", F.when(F.col("_alias"), F.lit(None)).otherwise(F.col("item_max_price")).cast("decimal(14,2)"))
                  .withColumn("item_rarity_id", F.when(F.col("_alias"), F.lit(None)).otherwise(F.col("item_rarity_id")).cast("int"))
                  .select(*final.columns))
    alias_counts = {r.reason: r["count"] for r in aliases.groupBy("reason").count().collect()}
    print(f"aliases: {alias_counts} (2026-12-23 analysis: fragment 43, duplicate 56)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Repair names that lost an "ff" (fix_names=yes)
# MAGIC The source PDF stored "ff" as one ligature glyph. The CSV import turned it into a NUL byte (22 names: `Sta\x00 of Fire`, `Quartersta\x00`, `Bronze Gri\x00on`)
# MAGIC or dropped it (5 names: `Sta of Power`). Every NUL in a name was an "ff" (checked 12/23 against the SRD names), so the fix is a straight replace.
# MAGIC Runs after descriptions + dedupe, which already ignore NULs when they match names. item_ids don't move: the check below repairs `default.items` names the same way before comparing.

# COMMAND ----------
def repair_name(c):
    # 2026-12-23: + trailing " Sta" -> " Staff" ("Arcane Focus, Sta", "Druidic Focus, Wooden Sta": ligature lost at the end of the name)
    return F.regexp_replace(F.regexp_replace(F.regexp_replace(c, r"\x00", "ff"), r"^Sta of ", "Staff of "), r" Sta$", " Staff")

if FIX_NAMES:
    n_fixed = final.filter(F.col("item_name") != repair_name(F.col("item_name"))).count()
    final = final.withColumn("item_name", repair_name(F.col("item_name")))
    print(f"names repaired: {n_fixed} (expected 30)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checks before writing
# MAGIC 1. Same item count and the same name on every item_id as `default.items` (ids must not shift)
# MAGIC 2. Priced items and price changes match T08's 1c numbers (547 priced, 246 changed). A small drift is possible: this version also reads `cp`/`sp`/`pp` abbreviations in the `Cost:` text, which T08 didn't

# COMMAND ----------
# No final.cache(): serverless compute doesn't support PERSIST (NOT_SUPPORTED_WITH_SERVERLESS)
orig = spark.table(f"{SRC}.items").select("item_id", F.col("item_name").alias("orig_name"),
                                          F.col("item_min_price").alias("orig_gp"))
if FIX_NAMES:  # compare like with like: same repair on default.items names (a real id shift still fails)
    orig = orig.withColumn("orig_name", repair_name(F.col("orig_name")))
cmp = final.join(orig, "item_id", "full_outer")

n_new, n_orig = final.count(), orig.count()
name_mismatch = cmp.filter(~F.col("item_name").eqNullSafe(F.col("orig_name"))).count()
priced = final.filter(F.col("item_min_price") > 0).count()
changed = cmp.filter((F.col("orig_gp") > 0) & (F.col("item_min_price") > 0)
                     & (F.col("orig_gp").cast("decimal(14,2)") != F.col("item_min_price"))).count()

print(f"items: {n_new} (default.items {n_orig}) · id/name mismatches: {name_mismatch}")
print(f"priced > 0: {priced} (T08 1c: 547; 491 with dedupe_items=yes, + 23 junk items at 0 gp = 514 for sale) · price changed vs default.items: {changed} (T08 1c: 246)")
display(final.groupBy("item_rarity_id").count().orderBy("item_rarity_id"))

if n_new != n_orig or name_mismatch:
    raise ValueError("item_ids would shift vs default.items: not writing. See the comparison above")

# COMMAND ----------
final.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(TARGET)
if DESCRIPTION_SOURCE == "srd":
    # CC-BY-4.0 attribution travels with the table; the web pages show the same line in their footer
    spark.sql(f"COMMENT ON TABLE {TARGET} IS '{SRD_ATTRIBUTION}'")
if DEDUPE:
    # Read only the CSV tables, not TARGET, so writing it after the overwrite is safe
    aliases.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(ALIASES)
    spark.sql(f"COMMENT ON TABLE {ALIASES} IS 'Rows of {TARGET} that repeat another item (PDF page fragments, cross-CSV copies). "
              f"Not for sale; 11 moves adventurer/shop units onto canonical_item_id. Written by 03 (dedupe_items=yes)'")
elif spark.catalog.tableExists(ALIASES):
    spark.sql(f"DROP TABLE {ALIASES}")  # a stale alias list would hide items that are for sale again
dbutils.notebook.exit(f"{TARGET}: {spark.table(TARGET).count()} items, {priced} priced, {changed} changed vs default.items, "
                      f"{n_from_srd} descriptions from SRD, aliases {alias_counts if DEDUPE else 'off'}")
