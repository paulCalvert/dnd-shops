import json, re, sys, csv, collections
src, items_tsv, out = sys.argv[1], sys.argv[2], sys.argv[3]

def norm(s):
    s = s.lower().replace("’", "'")
    s = re.sub(r"\(.*?\)", " ", s)
    s = re.sub(r"[^a-z0-9+ ]", " ", s)
    s = re.sub(r"\bof the\b", "of", s)
    return " ".join(s.split())

srd = {}
for f, kind in [("2024_Magic-Items.json", "magic24"), ("2014_Magic-Items.json", "magic14"),
                ("2024_Equipment.json", "equip24"), ("2014_Equipment.json", "equip14")]:
    data = json.load(open(f"{src}/{f}", encoding="utf-8"))
    for e in data:
        names = [e["name"]] + [v.get("name", "") for v in e.get("variants", []) if isinstance(v, dict)]
        for n in names:
            k = norm(n)
            if k and k not in srd:
                srd[k] = (kind, e["name"])
        # also the raw name with parens kept, e.g. "Armor of Resistance (Fire)"
        k2 = " ".join(re.sub(r"[^a-z0-9+ ]", " ", e["name"].lower()).split())
        srd.setdefault(k2, (kind, e["name"]))

LIG = [("sta of", "staff of"), ("sta ", "staff "), ("quartersta", "quarterstaff"), ("gri on", "griffon"),
       ("e cient", "efficient"), ("e reeti", "efreeti"), (" y", " fly"), ("o ", "of "), ("ri e", "rifle")]
FAMILIES = {  # keyword in our name -> SRD family name
    "vicious": "vicious weapon", "dancing": "dancing sword", "vorpal": "vorpal sword", "of sharpness": "sword of sharpness",
    "of wounding": "sword of wounding", "life stealing": "sword of life stealing", "defender": "defender",
    "holy avenger": "holy avenger", "flame tongue": "flame tongue", "frost brand": "frost brand",
    "dragon slayer": "dragon slayer", "giant slayer": "giant slayer", "of resistance": "armor of resistance",
    "of invulnerability": "armor of invulnerability", "adamantine": "adamantine armor", "mithral": "mithral armor",
    "feather token": "feather token", "figurine": "figurine of wondrous power", "goat of": "figurine of wondrous power",
    "ebony fly": "figurine of wondrous power", "bronze gri": "figurine of wondrous power", "of commanding": None,
}
ARMOR = {"half plate": "half plate armor", "hide": "hide armor", "leather": "leather armor", "padded": "padded armor",
         "plate": "plate armor", "splint": "splint armor", "studded leather": "studded leather armor",
         "chain mail": "chain mail", "ring mail": "ring mail", "scale mail": "scale mail", "chain shirt": "chain shirt"}
AMMO = {"blowgun needles": "needles", "crossbow bolts": "bolts", "sling bullets": "bullets", "arrows": "arrows"}

RENAME = {"luckstone": "stone of good luck", "apparatus of kwalish": "apparatus of the crab", "iron bands of bilarro": "iron bands of binding",
          "elm of comprehending languages": "helm of comprehending languages", "golden lion": "figurine of wondrous power",
          "serpentine owl": "figurine of wondrous power", "onyx dog": "figurine of wondrous power",
          "silver raven": "figurine of wondrous power", "obsidian steed": "figurine of wondrous power",
          "marble elephant": "figurine of wondrous power", "ivory goat": "figurine of wondrous power"}

def fuzzy(name, subtype):
    k = norm(name)
    if k in RENAME and srd.get(RENAME[k]): return (srd[RENAME[k]][0] + "~family", srd[RENAME[k]][1])
    if "," in name:  # "Arcane Focus, Wand" / "Holy Symbol, Amulet" -> the specific SRD item
        tail = norm(name.split(",", 1)[1]).replace("sta", "staff") if norm(name.split(",", 1)[1]) == "sta" else norm(name.split(",", 1)[1])
        for cand in (tail, tail.replace("wooden sta", "wooden staff")):
            if srd.get(cand): return srd[cand]
    for a, b in LIG:
        k2 = k.replace(a, b) if a.strip() else k
        if srd.get(k2): return srd[k2]
    if k in ARMOR and srd.get(ARMOR[k]): return srd[ARMOR[k]]
    for a, b in AMMO.items():
        if k.startswith(a):
            for cand in (b, a, a.rstrip("s")):
                if srd.get(cand): return srd[cand]
    for kw, fam in FAMILIES.items():
        if fam and kw in k.replace("-", " "):
            for cand in (fam, fam.replace("sword", "weapon")):
                if srd.get(cand): return (srd[cand][0] + "~family", srd[cand][1])
    for kw in ("bowl of commanding water elementals", "brazier of commanding fire elementals",
               "censer of controlling air elementals", "stone of controlling earth elementals"):
        if k.startswith(" ".join(kw.split()[:3])) and srd.get(kw): return (srd[kw][0] + "~family", srd[kw][1])
    return None

rows = list(csv.DictReader(open(items_tsv, encoding="utf-8"), delimiter="\t"))
hit = collections.Counter(); res = []
for r in rows:
    n = r["item_name"]
    full = " ".join(re.sub(r"[^a-z0-9+ ]", " ", n.lower()).split())
    m = srd.get(full) or srd.get(norm(n))
    if not m:
        m = fuzzy(n, r["item_subtype_id"])
    if False:  # try dropping a leading material/+N prefix for variants: "Adamantine Breastplate" -> "Adamantine Armor"
        if norm(n).startswith("adamantine") and r["item_subtype_id"] in ("9","12","57"): m = srd.get("adamantine armor")
        elif norm(n).startswith("mithral"): m = srd.get("mithral armor")
    res.append((r["item_id"], n, m[0] if m else "", m[1] if m else ""))
    hit[m[0] if m else "NONE"] += 1
with open(out, "w", encoding="utf-8", newline="") as fh:
    w = csv.writer(fh, delimiter="\t"); w.writerow(["item_id","item_name","srd_source","srd_name"]); w.writerows(res)
print(dict(hit), "of", len(rows))

# ---- stage descriptions ----
FILES = {"magic24": "2024_Magic-Items.json", "magic14": "2014_Magic-Items.json", "equip24": "2024_Equipment.json", "equip14": "2014_Equipment.json"}
byname = {}
for kind, f in FILES.items():
    for e in json.load(open(f"{src}/{f}", encoding="utf-8")):
        byname[(kind, e["name"])] = e
def text(e):
    d = e.get("desc") or e.get("description") or ""
    if isinstance(d, list): d = "\n".join(x for x in d if isinstance(x, str))
    return d.strip()
stats = collections.Counter()
with open(out.replace("srd_match.tsv", "srd_descriptions.tsv"), "w", encoding="utf-8", newline="") as fh:
    w = csv.writer(fh, delimiter="\t")
    w.writerow(["item_id", "item_name", "srd_source", "srd_name", "match_type", "srd_description"])
    for iid, n, kind, sname in res:
        if not kind:
            stats["no_match"] += 1; w.writerow([iid, n, "", "", "none", ""]); continue
        base = kind.split("~")[0]
        t = text(byname.get((base, sname), {}))
        stats[("family" if "~" in kind else "exact") + ("_with_text" if t else "_no_text")] += 1
        w.writerow([iid, n, base, sname, "family" if "~" in kind else "exact", t.replace("\t", " ")])
print(dict(stats))
