// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Snowball Spanish stemming algorithm.

use super::SnowballBuf;

#[inline]
fn is_vowel(ch: char) -> bool {
    matches!(
        ch,
        'a' | 'e' | 'i' | 'o' | 'u' | 'á' | 'é' | 'í' | 'ó' | 'ú' | 'ü'
    )
}

fn step0(buf: &mut SnowballBuf, rv: usize) {
    const PRONOUNS: &[&str] = &[
        "selas", "selos", "sela", "selo", "las", "les", "los", "nos", "me", "se", "la", "le", "lo",
    ];
    let Some((_, plen)) = buf.longest_suffix(PRONOUNS) else {
        return;
    };
    let stem_end = buf.len() - plen;
    if stem_end < rv {
        return;
    }
    let stem = &buf.as_slice()[..stem_end];
    const ACCENTED_VERB: &[&str] = &["iéndo", "ándo", "ár", "ér", "ír"];
    const PLAIN_VERB: &[&str] = &["iendo", "ando", "ar", "er", "ir"];
    if SnowballBuf::slice_ends_with_any(stem, ACCENTED_VERB) {
        buf.truncate(stem_end);
        // Remove acute accent from the verb ending.
        let len = buf.len();
        for ch in &mut buf.as_mut_slice()[len.saturating_sub(5)..] {
            *ch = strip_accent(*ch);
        }
    } else if SnowballBuf::slice_ends_with_any(stem, PLAIN_VERB)
        || SnowballBuf::slice_ends_with_str(stem, "yendo")
            && stem.len() >= 6
            && stem[stem.len() - 6] == 'u'
    {
        buf.truncate(stem_end);
    }
}

fn step1(buf: &mut SnowballBuf, r1: usize, r2: usize) -> bool {
    const STANDARD: &[&str] = &[
        "amientos", "imientos", "amiento", "imiento", "aciones", "uciones", "adoras", "adores",
        "ancias", "encias", "logías", "idades", "amente", "ación", "ución", "ancia", "encia",
        "logía", "adora", "ismos", "ables", "ibles", "istas", "anzas", "mente", "idad", "able",
        "ible", "ista", "anza", "ismo", "osos", "osas", "ivos", "ivas", "ador", "icos", "icas",
        "oso", "osa", "ivo", "iva", "ico", "ica",
    ];
    let Some((suffix, slen)) = buf.longest_suffix(STANDARD) else {
        return false;
    };
    let start = buf.len() - slen;
    match suffix {
        "anza" | "anzas" | "ico" | "ica" | "icos" | "icas" | "ismo" | "ismos" | "able"
        | "ables" | "ible" | "ibles" | "ista" | "istas" | "oso" | "osa" | "osos" | "osas"
        | "amiento" | "amientos" | "imiento" | "imientos" | "ancia" | "ancias" => {
            if start >= r2 {
                buf.truncate(start);
                return true;
            }
        }
        "adora" | "ador" | "ación" | "adoras" | "adores" | "aciones" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "ic") {
                    buf.truncate(buf.len() - 2);
                }
                return true;
            }
        }
        "logía" | "logías" => {
            if start >= r2 {
                buf.replace_suffix(slen, "log");
                return true;
            }
        }
        "ución" | "uciones" => {
            if start >= r2 {
                buf.replace_suffix(slen, "u");
                return true;
            }
        }
        "encia" | "encias" => {
            if start >= r2 {
                buf.replace_suffix(slen, "ente");
                return true;
            }
        }
        "amente" => {
            if start >= r1 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "iv") {
                    buf.truncate(buf.len() - 2);
                    if buf.ends_with_in(r2, "at") {
                        buf.truncate(buf.len() - 2);
                    }
                } else if buf.ends_with_in(r2, "os")
                    || buf.ends_with_in(r2, "ic")
                    || buf.ends_with_in(r2, "ad")
                {
                    buf.truncate(buf.len() - 2);
                }
                return true;
            }
        }
        "mente" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "ante")
                    || buf.ends_with_in(r2, "able")
                    || buf.ends_with_in(r2, "ible")
                {
                    buf.truncate(buf.len() - 4);
                }
                return true;
            }
        }
        "idad" | "idades" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "abil") {
                    buf.truncate(buf.len() - 4);
                } else if buf.ends_with_in(r2, "ic") || buf.ends_with_in(r2, "iv") {
                    buf.truncate(buf.len() - 2);
                }
                return true;
            }
        }
        "iva" | "ivo" | "ivas" | "ivos" if start >= r2 => {
            buf.truncate(start);
            if buf.ends_with_in(r2, "at") {
                buf.truncate(buf.len() - 2);
            }
            return true;
        }
        _ => {}
    }
    false
}

fn step2a(buf: &mut SnowballBuf, rv: usize) -> bool {
    const STEP2A: &[&str] = &[
        "yeron", "yendo", "yamos", "yais", "yan", "yen", "yas", "yes", "ya", "ye", "yo", "yó",
    ];
    if let Some((_, slen)) = buf.longest_suffix(STEP2A) {
        let start = buf.len() - slen;
        if start >= rv && start > 0 && buf.as_slice()[start - 1] == 'u' {
            buf.truncate(start);
            return true;
        }
    }
    false
}

fn step2b(buf: &mut SnowballBuf, rv: usize) {
    const GROUP2: &[&str] = &[
        "aríamos", "eríamos", "iríamos", "iéramos", "iésemos", "aríais", "eríais", "iríais",
        "aremos", "eremos", "iremos", "ábamos", "áramos", "ásemos", "asteis", "isteis", "ierais",
        "ieseis", "arían", "erían", "irían", "arías", "erías", "irías", "iendo", "ieron", "iesen",
        "ieses", "ieran", "ieras", "abais", "arais", "aseis", "íamos", "aréis", "eréis", "iréis",
        "ando", "aban", "abas", "aron", "aría", "ería", "iría", "arán", "erán", "irán", "arás",
        "erás", "irás", "ados", "idos", "adas", "idas", "amos", "emos", "imos", "íais", "iera",
        "iese", "aste", "iste", "aran", "asen", "aras", "ases", "ado", "ido", "aba", "ara", "ase",
        "ían", "ías", "ada", "ida", "ará", "erá", "irá", "aré", "eré", "iré", "áis", "éis", "ió",
        "ar", "er", "ir", "as", "ed", "en", "es", "ía", "id", "is", "ís", "ad", "an",
    ];
    if let Some((suffix, slen)) = buf.longest_suffix(GROUP2) {
        let start = buf.len() - slen;
        if start >= rv {
            if matches!(suffix, "en" | "es" | "éis" | "emos") {
                buf.truncate(start);
                if buf.ends_with_in(rv, "gu") {
                    buf.pop();
                }
            } else {
                buf.truncate(start);
            }
        }
    }
}

fn step3(buf: &mut SnowballBuf, rv: usize) {
    const RESIDUAL: &[&str] = &["os", "a", "o", "á", "í", "ó"];
    if let Some((_, slen)) = buf.longest_suffix(RESIDUAL) {
        let start = buf.len() - slen;
        if start >= rv {
            buf.truncate(start);
        }
        return;
    }
    if buf.ends_with_in(rv, "e") || buf.ends_with_in(rv, "é") {
        buf.pop();
        if buf.ends_with_in(rv, "u") && buf.len() >= 2 && buf.as_slice()[buf.len() - 2] == 'g' {
            buf.pop();
        }
    }
}

#[inline]
fn strip_accent(ch: char) -> char {
    match ch {
        'á' => 'a',
        'é' => 'e',
        'í' => 'i',
        'ó' => 'o',
        'ú' | 'ü' => 'u',
        other => other,
    }
}

pub(super) fn stem(buf: &mut SnowballBuf) {
    if buf.len() <= 2 {
        return;
    }
    let r1 = buf.find_r1(is_vowel);
    let r2 = buf.find_r2(r1, is_vowel);
    let rv = buf.find_rv_romance(is_vowel);

    step0(buf, rv);
    let modified = step1(buf, r1, r2);
    if !modified && !step2a(buf, rv) {
        step2b(buf, rv);
    }
    step3(buf, rv);

    for ch in buf.as_mut_slice() {
        *ch = strip_accent(*ch);
    }
}
