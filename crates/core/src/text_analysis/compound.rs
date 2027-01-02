// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, bounded compound-word splitting for German, Dutch, and
//! Swedish (`hawdb#2532` Phase 3).
//!
//! Operates purely on already folded and Snowball-stemmed tokens with compact
//! sorted static root tables (total static bytes well under 32 KiB), zero
//! external crates, no locale or corpus-order state, and full `wasm32`
//! compatibility. Only complete partitions into at least two known roots are
//! emitted, keeping false-positive splits low on short or non-compound words.

use super::{SearchLanguage, MAX_TOKEN_BYTES};
use std::borrow::Cow;

/// Minimum UTF-8 byte length before attempting compound decomposition.
pub const MIN_COMPOUND_WORD_BYTES: usize = 8;
/// Minimum Unicode scalar count for each emitted compound root.
pub const MIN_COMPOUND_PART_CHARS: usize = 3;
/// Maximum number of sub-word roots emitted from a single compound word.
pub const MAX_COMPOUND_PARTS: usize = 4;
/// Maximum recursive split depth for multi-part compounds.
pub const MAX_COMPOUND_DEPTH: usize = 3;
/// Maximum partition search steps per token to bound worst-case latency.
pub const MAX_COMPOUND_STEPS: usize = 256;

const GERMAN_LINKERS: &[&str] = &["", "s", "es", "n", "en", "e", "er"];
const DUTCH_LINKERS: &[&str] = &["", "s", "en", "e", "er"];
const SWEDISH_LINKERS: &[&str] = &["", "s", "o", "u", "e", "n"];

// Compact sorted static root tables stored in *Snowball-stemmed* form so that
// uppercase, NFC/NFD, `ß -> ss`, `ae/oe/ue`, and inflected endings match
// automatically via `TokenScanner`. A unit test asserts strict sorting and
// idempotence under `stem_lowercased_word` for every single entry.
const GERMAN_ROOTS: &[&str] = &[
    "abfall",
    "akt",
    "alt",
    "amt",
    "anlag",
    "arbeit",
    "arzt",
    "aufgab",
    "ausgab",
    "auskunft",
    "auto",
    "bahn",
    "bank",
    "bau",
    "bedarf",
    "behord",
    "beitrag",
    "bericht",
    "beruf",
    "bescheid",
    "betrieb",
    "bild",
    "bildung",
    "blatt",
    "brief",
    "buch",
    "bund",
    "buro",
    "dampf",
    "dat",
    "dien",
    "druck",
    "einkomm",
    "einnahm",
    "eis",
    "elt",
    "energi",
    "entwickl",
    "erd",
    "erklar",
    "ersatz",
    "fahrt",
    "famil",
    "februar",
    "fehl",
    "feld",
    "fenst",
    "feu",
    "film",
    "finanz",
    "firm",
    "flach",
    "flug",
    "fluss",
    "form",
    "forsch",
    "frag",
    "frau",
    "frei",
    "fruhl",
    "fuhr",
    "gart",
    "gas",
    "gebaud",
    "gefahr",
    "gehalt",
    "geld",
    "gemeind",
    "gericht",
    "geschaft",
    "gesetz",
    "gesprach",
    "gesund",
    "gewerk",
    "gluck",
    "gross",
    "grund",
    "grupp",
    "gut",
    "haf",
    "hand",
    "handel",
    "haupt",
    "haus",
    "heiz",
    "herb",
    "hilf",
    "hoch",
    "hof",
    "holz",
    "hotel",
    "hund",
    "industri",
    "inform",
    "insel",
    "jahr",
    "jugend",
    "kabel",
    "kamm",
    "kampf",
    "kart",
    "kass",
    "kauf",
    "kind",
    "kirch",
    "klass",
    "kleid",
    "kopf",
    "kost",
    "kraft",
    "krank",
    "kreis",
    "krieg",
    "kuch",
    "kultur",
    "kund",
    "kunst",
    "kur",
    "land",
    "lang",
    "lauf",
    "leb",
    "lehr",
    "leistung",
    "leit",
    "licht",
    "lieb",
    "lied",
    "lini",
    "list",
    "lohn",
    "luft",
    "mach",
    "mann",
    "markt",
    "maschin",
    "mass",
    "mein",
    "mensch",
    "mess",
    "miet",
    "milch",
    "mittel",
    "monat",
    "motor",
    "musik",
    "mutt",
    "nachricht",
    "nacht",
    "nam",
    "natur",
    "netz",
    "not",
    "numm",
    "nutz",
    "ordn",
    "ort",
    "papi",
    "park",
    "partei",
    "pass",
    "pension",
    "person",
    "pfleg",
    "pflicht",
    "plan",
    "platz",
    "polit",
    "polizei",
    "post",
    "preis",
    "programm",
    "projekt",
    "punkt",
    "quell",
    "rad",
    "raum",
    "rechnung",
    "recht",
    "regel",
    "region",
    "reich",
    "reis",
    "rent",
    "richt",
    "ring",
    "rohr",
    "roll",
    "ruck",
    "sach",
    "saft",
    "salz",
    "satz",
    "schad",
    "schiff",
    "schlaf",
    "schluss",
    "schne",
    "schreib",
    "schrift",
    "schul",
    "schutz",
    "schwein",
    "see",
    "seit",
    "sich",
    "sicht",
    "sitz",
    "softwar",
    "somm",
    "sonn",
    "sorg",
    "spiel",
    "sport",
    "sprach",
    "staat",
    "stadt",
    "stand",
    "station",
    "stell",
    "steu",
    "stimm",
    "stoff",
    "strass",
    "streit",
    "strom",
    "stuck",
    "student",
    "studi",
    "stund",
    "such",
    "syst",
    "tag",
    "tanz",
    "tasch",
    "tat",
    "teil",
    "telefon",
    "termin",
    "test",
    "text",
    "tier",
    "tisch",
    "tocht",
    "tor",
    "tour",
    "trag",
    "traum",
    "trepp",
    "tur",
    "uhr",
    "umwelt",
    "unfall",
    "unt",
    "urlaub",
    "vat",
    "verband",
    "verein",
    "verkehr",
    "verlust",
    "versich",
    "vertrag",
    "verwalt",
    "volk",
    "vor",
    "wahl",
    "wald",
    "wand",
    "war",
    "warm",
    "wass",
    "weg",
    "wein",
    "weis",
    "welt",
    "werk",
    "wert",
    "west",
    "wett",
    "wind",
    "wint",
    "wirtschaft",
    "wiss",
    "woch",
    "wohn",
    "wort",
    "zahl",
    "zeit",
    "zentr",
    "ziel",
    "zimm",
    "zin",
    "zoll",
    "zug",
    "zustand",
];

const DUTCH_ROOTS: &[&str] = &[
    "aangift",
    "aard",
    "afval",
    "arbeid",
    "art",
    "auto",
    "bad",
    "ban",
    "bank",
    "bedrijv",
    "beeld",
    "belang",
    "belast",
    "berg",
    "bericht",
    "beroep",
    "bescherm",
    "bestur",
    "betal",
    "bewijs",
    "blad",
    "bloem",
    "boek",
    "bom",
    "bond",
    "bouw",
    "brand",
    "brief",
    "brod",
    "brug",
    "buit",
    "buro",
    "dag",
    "damp",
    "data",
    "del",
    "deur",
    "dienst",
    "dier",
    "doel",
    "dorp",
    "druk",
    "energi",
    "erv",
    "feest",
    "fiet",
    "film",
    "financ",
    "fout",
    "funct",
    "gas",
    "gebouw",
    "gegev",
    "geld",
    "gemeent",
    "gerecht",
    "geschiet",
    "gevar",
    "gezond",
    "glas",
    "goed",
    "groep",
    "grond",
    "hand",
    "handel",
    "hart",
    "hav",
    "her",
    "herfst",
    "hond",
    "hoofd",
    "hotel",
    "hout",
    "huis",
    "hur",
    "industri",
    "inform",
    "inkom",
    "jar",
    "jeugd",
    "kaart",
    "kamer",
    "kant",
    "kantor",
    "kas",
    "kerk",
    "kind",
    "klant",
    "klas",
    "kled",
    "koer",
    "kop",
    "kost",
    "kracht",
    "krant",
    "kunst",
    "kust",
    "land",
    "ler",
    "lev",
    "licht",
    "lijn",
    "lijst",
    "lon",
    "lucht",
    "maatschappij",
    "macht",
    "markt",
    "melk",
    "men",
    "middel",
    "milieu",
    "moed",
    "motor",
    "mur",
    "muziek",
    "nacht",
    "nam",
    "natur",
    "net",
    "nieuw",
    "nummer",
    "olie",
    "onder",
    "ongeluk",
    "ontwikkel",
    "oog",
    "oord",
    "oorlog",
    "oud",
    "over",
    "papier",
    "park",
    "partij",
    "pas",
    "pensioen",
    "person",
    "plan",
    "plat",
    "plicht",
    "politie",
    "politiek",
    "post",
    "prijs",
    "product",
    "program",
    "project",
    "punt",
    "rad",
    "ram",
    "recht",
    "regel",
    "reis",
    "rek",
    "rent",
    "rij",
    "ring",
    "rivier",
    "ruimt",
    "salaris",
    "schad",
    "schip",
    "schol",
    "schrift",
    "schrijv",
    "slap",
    "sleutel",
    "slot",
    "sneeuw",
    "softwar",
    "spel",
    "sport",
    "sprak",
    "stad",
    "stat",
    "station",
    "stem",
    "stof",
    "strat",
    "strom",
    "student",
    "studi",
    "stur",
    "system",
    "tafel",
    "tal",
    "tand",
    "tarief",
    "telefon",
    "tijd",
    "toegang",
    "trein",
    "tuin",
    "uitgav",
    "uur",
    "vakant",
    "veld",
    "verker",
    "verlies",
    "vervoer",
    "verzeker",
    "vliegtuig",
    "voet",
    "volk",
    "vrag",
    "vrouw",
    "vur",
    "waard",
    "warm",
    "water",
    "weg",
    "wek",
    "werk",
    "west",
    "wiel",
    "wijn",
    "wind",
    "wink",
    "winst",
    "winter",
    "won",
    "woord",
    "zak",
    "zal",
    "zand",
    "zee",
    "ziek",
    "zomer",
    "zon",
    "zorg",
    "zout",
];

const SWEDISH_ROOTS: &[&str] = &[
    "aff", "ald", "ansv", "arb", "avtal", "bad", "ban", "bank", "barn", "behov", "belopp", "berg",
    "beslut", "bidrag", "bil", "bild", "blad", "blomm", "bok", "bolag", "bord", "bostad", "brev",
    "bro", "bygg", "dag", "dat", "del", "djur", "dorr", "drift", "energi", "falt", "farg", "fel",
    "fest", "film", "fin", "fisk", "flag", "flod", "flyg", "form", "forsakr", "forsk", "frag",
    "fritid", "frukt", "gard", "gas", "gat", "glad", "glas", "grupp", "guld", "hall", "hamn",
    "hand", "handel", "hav", "hem", "host", "hotell", "hund", "hus", "hyr", "industri", "inform",
    "inkomst", "innehall", "jord", "kall", "kapit", "kart", "kass", "klad", "klass", "kod", "kont",
    "kor", "kost", "kraft", "krig", "kund", "kunst", "kur", "kust", "lag", "land", "liv", "ljud",
    "ljus", "lon", "luft", "makt", "man", "mark", "marknad", "mat", "medlem", "miljo", "mjolk",
    "mot", "mur", "musik", "namn", "nat", "natt", "natur", "nyh", "olj", "olyck", "ord", "papp",
    "park", "parti", "pass", "peng", "pension", "person", "plan", "plat", "pol", "politik", "post",
    "pris", "produk", "program", "projek", "punk", "rad", "rakning", "ratt", "regel", "res",
    "ring", "rum", "sak", "salt", "sand", "sjo", "sjuk", "skad", "skatt", "skepp", "skog", "skol",
    "skriv", "skydd", "slut", "sno", "sol", "somm", "spel", "sport", "sprak", "stad", "stat",
    "station", "sten", "stold", "strom", "student", "studi", "styr", "system", "tag", "tak", "tid",
    "tjanst", "trad", "tur", "uppgift", "utgift", "utveckl", "vagn", "var", "vard", "varm", "vatt",
    "veck", "verk", "vind", "vinst", "vint", "yrk",
];

/// Returns whether `language` has an opt-in compound splitter profile.
pub const fn supports_compound_splitting(language: SearchLanguage) -> bool {
    matches!(
        language,
        SearchLanguage::German | SearchLanguage::Dutch | SearchLanguage::Swedish
    )
}

/// Total static byte size of all compound root tables and linker slices.
/// Used by unit tests and PR documentation to enforce the `< 32 KiB` budget.
pub const fn compound_static_table_bytes() -> usize {
    table_bytes(GERMAN_ROOTS)
        + table_bytes(DUTCH_ROOTS)
        + table_bytes(SWEDISH_ROOTS)
        + table_bytes(GERMAN_LINKERS)
        + table_bytes(DUTCH_LINKERS)
        + table_bytes(SWEDISH_LINKERS)
}

const fn table_bytes(entries: &[&str]) -> usize {
    let mut total = std::mem::size_of_val(entries);
    let mut i = 0;
    while i < entries.len() {
        total += entries[i].len();
        i += 1;
    }
    total
}

fn language_tables(
    language: SearchLanguage,
) -> Option<(&'static [&'static str], &'static [&'static str])> {
    match language {
        SearchLanguage::German => Some((GERMAN_ROOTS, GERMAN_LINKERS)),
        SearchLanguage::Dutch => Some((DUTCH_ROOTS, DUTCH_LINKERS)),
        SearchLanguage::Swedish => Some((SWEDISH_ROOTS, SWEDISH_LINKERS)),
        _ => None,
    }
}

/// Decomposes a lowercased (pre-stem) word into a complete partition of known
/// roots (`>= 2` and `<= MAX_COMPOUND_PARTS`), returning each component's
/// canonical Snowball stem.
///
/// Running on the pre-stem word is essential because Snowball treats long
/// compounds differently from standalone words (for example, German stems
/// `"Stromrechnung"` to `"stromrechn"` while standalone `"Rechnung"` stems to
/// `"rechnung"`). Prefers partitions with the fewest parts, breaking ties by
/// the longest prefix root so output is completely deterministic.
pub fn split_compound_word(
    language: SearchLanguage,
    lowercased_word: &str,
    out: &mut Vec<String>,
) -> bool {
    out.clear();
    let Some((roots, linkers)) = language_tables(language) else {
        return false;
    };
    if lowercased_word.len() < MIN_COMPOUND_WORD_BYTES || lowercased_word.len() > MAX_TOKEN_BYTES {
        return false;
    }
    let mut search = CompoundSearch::new(language, roots, linkers);
    search.search_partitions(lowercased_word, 0, 0);
    if search.best_len >= 2 {
        for slot in &mut search.best[..search.best_len] {
            if let Some(part) = slot.take()
                && !out.iter().any(|existing| existing == part.as_ref())
            {
                out.push(part.into_owned());
            }
        }
        return out.len() >= 2;
    }
    false
}

struct CompoundSearch {
    language: SearchLanguage,
    roots: &'static [&'static str],
    linkers: &'static [&'static str],
    steps: usize,
    failed: [u8; MAX_TOKEN_BYTES + 1],
    scratch: String,
    second: String,
    current: [Option<Cow<'static, str>>; MAX_COMPOUND_PARTS],
    current_len: usize,
    best: [Option<Cow<'static, str>>; MAX_COMPOUND_PARTS],
    best_len: usize,
}

impl CompoundSearch {
    fn new(
        language: SearchLanguage,
        roots: &'static [&'static str],
        linkers: &'static [&'static str],
    ) -> Self {
        Self {
            language,
            roots,
            linkers,
            steps: 0,
            failed: [0u8; MAX_TOKEN_BYTES + 1],
            scratch: String::new(),
            second: String::new(),
            current: [const { None }; MAX_COMPOUND_PARTS],
            current_len: 0,
            best: [const { None }; MAX_COMPOUND_PARTS],
            best_len: 0,
        }
    }

    fn canonical_root(&mut self, candidate: &str) -> Option<Cow<'static, str>> {
        if candidate.chars().count() < MIN_COMPOUND_PART_CHARS {
            return None;
        }
        if let Ok(index) = self.roots.binary_search(&candidate) {
            return Some(Cow::Borrowed(self.roots[index]));
        }
        self.scratch.clear();
        super::stem_lowercased_word_into(self.language, candidate, &mut self.scratch);
        if self.scratch.chars().count() < MIN_COMPOUND_PART_CHARS {
            return None;
        }
        if let Ok(index) = self.roots.binary_search(&self.scratch.as_str()) {
            return Some(Cow::Borrowed(self.roots[index]));
        }
        // Some Snowball rules (e.g. Dutch "rekening" -> "reken" -> "rek") reach
        // their idempotent root on a second pass. Match that idempotent entry
        // while emitting the single-pass stem produced for standalone queries.
        if self.scratch.as_str() != candidate {
            self.second.clear();
            super::stem_lowercased_word_into(
                self.language,
                self.scratch.as_str(),
                &mut self.second,
            );
            if self.second.chars().count() >= MIN_COMPOUND_PART_CHARS
                && self.roots.binary_search(&self.second.as_str()).is_ok()
            {
                return Some(Cow::Owned(self.scratch.clone()));
            }
        }
        None
    }

    fn best_len_or_max(&self) -> usize {
        if self.best_len == 0 {
            usize::MAX
        } else {
            self.best_len
        }
    }

    fn search_partitions(&mut self, remaining: &str, offset: usize, depth: usize) {
        if self.current_len >= MAX_COMPOUND_PARTS
            || depth > MAX_COMPOUND_DEPTH
            || self.steps >= MAX_COMPOUND_STEPS
        {
            return;
        }
        let state_bit = 1u8 << self.current_len;
        if self.failed[offset] & state_bit != 0 {
            return;
        }
        self.steps += 1;
        let best_len_before = self.best_len_or_max();
        // If we already have at least one prefix root and the entire remaining
        // slice stems to a known root, record this complete partition.
        if self.current_len != 0
            && let Some(stem) = self.canonical_root(remaining)
        {
            let total = self.current_len + 1;
            if total < best_len_before {
                for index in 0..self.current_len {
                    self.best[index] = self.current[index].clone();
                }
                self.best[self.current_len] = Some(stem);
                for slot in &mut self.best[total..] {
                    *slot = None;
                }
                self.best_len = total;
            }
            // Cannot beat a 2-part partition.
            if total == 2 {
                return;
            }
        }
        if self.current_len + 1 >= MAX_COMPOUND_PARTS || depth == MAX_COMPOUND_DEPTH {
            if self.best_len_or_max() >= best_len_before {
                self.failed[offset] |= state_bit;
            }
            return;
        }
        // Iterate longest prefix first with zero per-frame heap allocation.
        for (split, _) in remaining.char_indices().rev() {
            if self.steps >= MAX_COMPOUND_STEPS {
                return;
            }
            let prefix = &remaining[..split];
            if prefix.chars().count() < MIN_COMPOUND_PART_CHARS {
                break;
            }
            // Prune branches that cannot improve on the best partition found so far.
            if self.best_len != 0 && self.current_len + 2 > self.best_len {
                break;
            }
            let Some(prefix_stem) = self.canonical_root(prefix) else {
                continue;
            };
            let after_prefix = &remaining[split..];
            for linker in self.linkers {
                if self.steps >= MAX_COMPOUND_STEPS {
                    return;
                }
                let Some(tail) = after_prefix.strip_prefix(linker) else {
                    continue;
                };
                if tail.chars().count() < MIN_COMPOUND_PART_CHARS {
                    continue;
                }
                let next_offset = offset + split + linker.len();
                self.current[self.current_len] = Some(prefix_stem.clone());
                self.current_len += 1;
                self.search_partitions(tail, next_offset, depth + 1);
                self.current_len -= 1;
                self.current[self.current_len] = None;
            }
        }
        if self.best_len_or_max() >= best_len_before {
            self.failed[offset] |= state_bit;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::text_analysis::stem_lowercased_word;

    fn canonicalize_note(lang: SearchLanguage, roots: &[&str]) -> Vec<String> {
        let mut issues = Vec::new();
        for pair in roots.windows(2) {
            if pair[0] >= pair[1] {
                issues.push(format!(
                    "not strictly sorted: {:?} >= {:?}",
                    pair[0], pair[1]
                ));
            }
        }
        for &root in roots {
            if root.chars().count() < MIN_COMPOUND_PART_CHARS {
                issues.push(format!("too short: {root:?}"));
            }
            let stemmed = stem_lowercased_word(lang, root);
            if stemmed.is_empty() {
                issues.push(format!("empty stem: {root:?}"));
            } else if stemmed != root {
                issues.push(format!("non-idempotent: {root:?} -> {stemmed:?}"));
            }
        }
        issues
    }

    #[test]
    fn static_tables_fit_budget_and_are_canonical_and_sorted() {
        let bytes = compound_static_table_bytes();
        assert!(
            bytes < 32 * 1024,
            "compound static tables exceed 32 KiB: {bytes}"
        );
        let mut all_issues = Vec::new();
        for (lang, roots) in [
            (SearchLanguage::German, GERMAN_ROOTS),
            (SearchLanguage::Dutch, DUTCH_ROOTS),
            (SearchLanguage::Swedish, SWEDISH_ROOTS),
        ] {
            let issues = canonicalize_note(lang, roots);
            if !issues.is_empty() {
                all_issues.push(format!("{lang:?}:\n{}", issues.join("\n")));
            }
        }
        assert!(
            all_issues.is_empty(),
            "root table issues ({bytes} bytes total):\n{}",
            all_issues.join("\n")
        );
    }

    #[test]
    fn splits_german_dutch_and_swedish_compounds_with_linkers() {
        for (lang, word, expected) in [
            (
                SearchLanguage::German,
                "Stromrechnung",
                vec!["strom", "rechnung"],
            ),
            (
                SearchLanguage::German,
                "Arbeitsplatz",
                vec!["arbeit", "platz"],
            ),
            (
                SearchLanguage::German,
                "Arbeitsplätze",
                vec!["arbeit", "platz"],
            ),
            (SearchLanguage::German, "Krankenhaus", vec!["krank", "haus"]),
            (SearchLanguage::German, "Jahreszeit", vec!["jahr", "zeit"]),
            (SearchLanguage::German, "Datenbank", vec!["dat", "bank"]),
            (
                SearchLanguage::German,
                "Hauptbahnhof",
                vec!["haupt", "bahn", "hof"],
            ),
            (SearchLanguage::German, "Kindergarten", vec!["kind", "gart"]),
            (
                SearchLanguage::Dutch,
                "stroomrekening",
                vec!["strom", "reken"],
            ),
            (SearchLanguage::Dutch, "ziekenhuis", vec!["ziek", "huis"]),
            (
                SearchLanguage::Dutch,
                "arbeidsplaats",
                vec!["arbeid", "plat"],
            ),
            (
                SearchLanguage::Swedish,
                "arbetsplats",
                vec!["arbet", "plat"],
            ),
            (SearchLanguage::Swedish, "sommartid", vec!["somm", "tid"]),
        ] {
            let mut parts = Vec::new();
            let did_split = split_compound_word(lang, &word.to_lowercase(), &mut parts);
            assert!(did_split, "expected {word} to split");
            assert_eq!(parts, expected, "word={word}");
        }
    }

    #[test]
    fn keeps_short_and_non_compound_words_unsplit() {
        for (lang, word) in [
            (SearchLanguage::German, "Rechnung"),
            (SearchLanguage::German, "Haus"),
            (SearchLanguage::German, "Berlin"),
            (SearchLanguage::German, "Computer"),
            (SearchLanguage::Dutch, "rekening"),
            (SearchLanguage::Swedish, "räkning"),
            (SearchLanguage::Swedish, "sjukhus"),
            (SearchLanguage::English, "stromrechnung"),
        ] {
            let mut parts = Vec::new();
            assert!(
                !split_compound_word(lang, &word.to_lowercase(), &mut parts),
                "unexpected split for {lang:?} {word}: {parts:?}"
            );
        }
    }

    #[test]
    fn bounded_search_handles_adversarial_long_inputs() {
        let mut parts = Vec::new();
        let repeated_german = "haus".repeat(MAX_TOKEN_BYTES / 4);
        assert!(repeated_german.len() <= MAX_TOKEN_BYTES);
        let _ = split_compound_word(SearchLanguage::German, &repeated_german, &mut parts);
        let unmatched = "x".repeat(MAX_TOKEN_BYTES);
        assert!(!split_compound_word(
            SearchLanguage::German,
            &unmatched,
            &mut parts
        ));
        // Over-limit inputs fail closed without splitting.
        let too_long = "haus".repeat((MAX_TOKEN_BYTES / 4) + 1);
        assert!(!split_compound_word(
            SearchLanguage::German,
            &too_long,
            &mut parts
        ));
    }

    #[test]
    fn compound_search_covers_dedup_four_parts_second_pass_and_language_guards() {
        let mut parts = Vec::new();
        // Duplicate root partition (`parts.len() == 2`, deduplicated `< 2`) returns false.
        assert!(!split_compound_word(
            SearchLanguage::German,
            "haushaus",
            &mut parts
        ));
        assert_eq!(parts, vec!["haus"]);

        // Two-pass Dutch idempotent stem (`rekening -> reken -> rek`) emits single-pass stem.
        assert!(split_compound_word(
            SearchLanguage::Dutch,
            "stroomrekening",
            &mut parts
        ));
        assert_eq!(parts, vec!["strom", "reken"]);

        // Direct canonical_root borrowing checks (zero allocation on direct & 1-pass stem hits).
        let mut search = CompoundSearch::new(SearchLanguage::German, GERMAN_ROOTS, GERMAN_LINKERS);
        assert!(matches!(
            search.canonical_root("haus"),
            Some(Cow::Borrowed("haus"))
        ));
        assert!(matches!(
            search.canonical_root("rechnungen"),
            Some(Cow::Borrowed("rechnung"))
        ));
        let mut dutch = CompoundSearch::new(SearchLanguage::Dutch, DUTCH_ROOTS, DUTCH_LINKERS);
        assert!(matches!(
            dutch.canonical_root("rekening"),
            Some(Cow::Owned(ref s)) if s == "reken"
        ));

        // Exact 4-part German compound (`MAX_COMPOUND_PARTS == 4`).
        assert!(split_compound_word(
            SearchLanguage::German,
            "hauptbahnhofzeit",
            &mut parts
        ));
        assert_eq!(parts, vec!["haupt", "bahn", "hof", "zeit"]);

        // Short, overlong, and non-compound languages exit early without splitting.
        for (lang, word) in [
            (SearchLanguage::German, "haus"),
            (SearchLanguage::English, "homework"),
            (SearchLanguage::French, "bibliotheque"),
            (SearchLanguage::Chinese, "搜索引擎搜索引擎"),
        ] {
            assert!(!split_compound_word(lang, word, &mut parts));
            assert!(parts.is_empty());
        }

        // Verify `best` matches legacy on a 3-part compound with linker.
        assert!(split_compound_word(
            SearchLanguage::German,
            "hauptbahnhof",
            &mut parts
        ));
        assert_eq!(parts, vec!["haupt", "bahn", "hof"]);
    }
}
