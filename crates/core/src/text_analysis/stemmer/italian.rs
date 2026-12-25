// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Snowball Italian stemming algorithm.

use super::SnowballBuf;

#[inline]
fn is_vowel(ch: char) -> bool {
    matches!(
        ch,
        'a' | 'e' | 'i' | 'o' | 'u' | 'à' | 'è' | 'ì' | 'ò' | 'ù'
    )
}

fn prelude(buf: &mut SnowballBuf) {
    let chars = buf.as_mut_slice();
    let len = chars.len();
    for ch in chars.iter_mut() {
        *ch = match *ch {
            'á' => 'à',
            'é' => 'è',
            'í' => 'ì',
            'ó' => 'ò',
            'ú' => 'ù',
            other => other,
        };
    }
    for i in 0..len {
        let prev_v = i > 0 && is_vowel(chars[i - 1]);
        let next_v = i + 1 < len && is_vowel(chars[i + 1]);
        if chars[i] == 'u' && ((i > 0 && chars[i - 1] == 'q') || (prev_v && next_v)) {
            chars[i] = 'U';
        } else if chars[i] == 'i' && prev_v && next_v {
            chars[i] = 'I';
        }
    }
}

fn step0(buf: &mut SnowballBuf, rv: usize) {
    const PRONOUNS: &[&str] = &[
        "gliela", "gliele", "glieli", "glielo", "gliene", "sene", "mela", "mele", "meli", "melo",
        "mene", "tela", "tele", "teli", "telo", "tene", "cela", "cele", "celi", "celo", "cene",
        "vela", "vele", "veli", "velo", "vene", "gli", "ci", "la", "le", "li", "lo", "mi", "ne",
        "si", "ti", "vi",
    ];
    let Some((_, plen)) = buf.longest_suffix(PRONOUNS) else {
        return;
    };
    let stem_end = buf.len() - plen;
    if stem_end < rv {
        return;
    }
    let stem = &buf.as_slice()[..stem_end];
    if SnowballBuf::slice_ends_with_any(stem, &["ando", "endo"]) {
        buf.truncate(stem_end);
    } else if SnowballBuf::slice_ends_with_any(stem, &["ar", "er", "ir"]) {
        buf.replace_suffix(plen, "e");
    }
}

fn step1(buf: &mut SnowballBuf, r1: usize, r2: usize, rv: usize) -> bool {
    const STEP1: &[&str] = &[
        "atrici", "atrice", "azione", "azioni", "uzione", "uzioni", "usione", "usioni", "amente",
        "amento", "amenti", "imento", "imenti", "atore", "atori", "logia", "logie", "abile",
        "abili", "ibile", "ibili", "mente", "anza", "anze", "enze", "enza", "ismo", "ismi", "ista",
        "iste", "isti", "istà", "istè", "istì", "iche", "ico", "ica", "ici", "oso", "osa", "osi",
        "ose", "ità", "iva", "ive", "ivi", "ivo",
    ];
    let Some((suffix, slen)) = buf.longest_suffix(STEP1) else {
        return false;
    };
    let start = buf.len() - slen;
    match suffix {
        "anza" | "anze" | "ico" | "ica" | "ici" | "iche" | "ismo" | "ismi" | "abile" | "abili"
        | "ibile" | "ibili" | "ista" | "iste" | "isti" | "istà" | "istè" | "istì" | "oso"
        | "osa" | "osi" | "ose" => {
            if start >= r2 {
                buf.truncate(start);
                return true;
            }
        }
        "azione" | "azioni" | "atore" | "atori" | "atrice" | "atrici" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "ic") {
                    buf.truncate(buf.len() - 2);
                }
                return true;
            }
        }
        "logia" | "logie" => {
            if start >= r2 {
                buf.replace_suffix(slen, "log");
                return true;
            }
        }
        "uzione" | "uzioni" | "usione" | "usioni" => {
            if start >= r2 {
                buf.replace_suffix(slen, "u");
                return true;
            }
        }
        "enza" | "enze" => {
            if start >= r2 {
                buf.replace_suffix(slen, "ente");
                return true;
            }
        }
        "amento" | "amenti" | "imento" | "imenti" => {
            if start >= rv {
                buf.truncate(start);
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
                    || buf.ends_with_in(r2, "abil")
                {
                    let len = if buf.ends_with_in(r2, "abil") { 4 } else { 2 };
                    buf.truncate(buf.len() - len);
                }
                return true;
            }
        }
        "mente" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "abil")
                    || buf.ends_with_in(r2, "ic")
                    || buf.ends_with_in(r2, "iv")
                {
                    let len = if buf.ends_with_in(r2, "abil") { 4 } else { 2 };
                    buf.truncate(buf.len() - len);
                }
                return true;
            }
        }
        "ità" => {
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
        "iva" | "ivo" | "ive" | "ivi" if start >= r2 => {
            buf.truncate(start);
            if buf.ends_with_in(r2, "at") {
                buf.truncate(buf.len() - 2);
                if buf.ends_with_in(r2, "ic") {
                    buf.truncate(buf.len() - 2);
                }
            }
            return true;
        }
        _ => {}
    }
    false
}

fn step2(buf: &mut SnowballBuf, rv: usize) {
    const VERB: &[&str] = &[
        "erebbero", "irebbero", "assero", "assimo", "eranno", "eremo", "ereste", "eresti",
        "essero", "iranno", "iremo", "ireste", "iresti", "iscano", "iscono", "issero", "ammo",
        "ando", "arono", "asse", "assi", "avamo", "avate", "avano", "endo", "eremmo", "erebbe",
        "erei", "erete", "erà", "erò", "esse", "essi", "evamo", "evate", "evano", "immo", "irai",
        "irei", "iremmo", "irebbe", "irete", "irà", "irò", "isca", "isce", "isci", "isco", "isse",
        "issi", "ivamo", "ivate", "ivano", "ono", "ano", "are", "ata", "ate", "ati", "ato", "ava",
        "avi", "avo", "ere", "ete", "eva", "evi", "evo", "ire", "ita", "ite", "iti", "ito", "iva",
        "ivi", "ivo", "ar", "er", "ir", "iamo", "iste", "isti", "i",
    ];
    if let Some((_, slen)) = buf.longest_suffix(VERB) {
        let start = buf.len() - slen;
        if start >= rv {
            buf.truncate(start);
        }
    }
}

fn step3(buf: &mut SnowballBuf, rv: usize) {
    // 3a: trailing vowel (+ preceding `i` if also in RV).
    if let Some(last) = buf.last()
        && matches!(last, 'a' | 'e' | 'i' | 'o' | 'à' | 'è' | 'ì' | 'ò')
        && buf.len() > rv
    {
        buf.pop();
        if buf.ends_with_in(rv, "i") {
            buf.pop();
        }
    }
    // 3b: `ch -> c`, `gh -> g` if in RV.
    if buf.ends_with_in(rv, "ch") {
        buf.replace_suffix(2, "c");
    } else if buf.ends_with_in(rv, "gh") {
        buf.replace_suffix(2, "g");
    }
}

pub(super) fn stem(buf: &mut SnowballBuf) {
    if buf.len() <= 2 {
        return;
    }
    prelude(buf);
    let r1 = buf.find_r1(is_vowel);
    let r2 = buf.find_r2(r1, is_vowel);
    let rv = buf.find_rv_romance(is_vowel);

    step0(buf, rv);
    let modified = step1(buf, r1, r2, rv);
    if !modified {
        step2(buf, rv);
    }
    step3(buf, rv);

    for ch in buf.as_mut_slice() {
        *ch = match *ch {
            'I' => 'i',
            'U' => 'u',
            other => other,
        };
    }
}
