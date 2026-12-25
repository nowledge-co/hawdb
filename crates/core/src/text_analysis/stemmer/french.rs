// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Snowball French stemming algorithm.

use super::SnowballBuf;

#[inline]
fn is_vowel(ch: char) -> bool {
    matches!(
        ch,
        'a' | 'e'
            | 'i'
            | 'o'
            | 'u'
            | 'y'
            | 'â'
            | 'à'
            | 'ë'
            | 'é'
            | 'ê'
            | 'è'
            | 'ï'
            | 'î'
            | 'ô'
            | 'û'
            | 'ù'
    )
}

fn prelude(buf: &mut SnowballBuf) {
    let chars = buf.as_mut_slice();
    let len = chars.len();
    for i in 0..len {
        let prev_v = i > 0 && is_vowel(chars[i - 1]);
        let next_v = i + 1 < len && is_vowel(chars[i + 1]);
        match chars[i] {
            'u' if i > 0 && chars[i - 1] == 'q' => chars[i] = 'U',
            'u' if prev_v && next_v => chars[i] = 'U',
            'i' if prev_v && next_v => chars[i] = 'I',
            'y' if prev_v || next_v => chars[i] = 'Y',
            _ => {}
        }
    }
}

fn find_rv(buf: &SnowballBuf) -> usize {
    let chars = buf.as_slice();
    let len = chars.len();
    if len < 3 {
        return len;
    }
    if (is_vowel(chars[0]) && is_vowel(chars[1]))
        || buf.starts_with_str("par")
        || buf.starts_with_str("col")
        || buf.starts_with_str("tap")
    {
        return 3;
    }
    let mut i = 1;
    while i < len {
        if is_vowel(chars[i]) {
            return i + 1;
        }
        i += 1;
    }
    len
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step1Outcome {
    Unchanged,
    ModifiedStop,
    ModifiedContinueToStep2,
}

fn step1(buf: &mut SnowballBuf, r1: usize, r2: usize, rv: usize) -> Step1Outcome {
    const STEP1: &[&str] = &[
        "issements",
        "issement",
        "atrices",
        "atrice",
        "ateurs",
        "ations",
        "logies",
        "usions",
        "utions",
        "ements",
        "amment",
        "emment",
        "ances",
        "iqUes",
        "ismes",
        "ables",
        "istes",
        "ateur",
        "ation",
        "logie",
        "usion",
        "ution",
        "ences",
        "ement",
        "euses",
        "ments",
        "ance",
        "iqUe",
        "isme",
        "able",
        "iste",
        "ence",
        "ités",
        "ives",
        "eaux",
        "euse",
        "ment",
        "eux",
        "ité",
        "ive",
        "ifs",
        "aux",
        "if",
    ];
    let Some((suffix, slen)) = buf.longest_suffix(STEP1) else {
        return Step1Outcome::Unchanged;
    };
    let start = buf.len() - slen;
    match suffix {
        "ance" | "iqUe" | "isme" | "able" | "iste" | "eux" | "ances" | "iqUes" | "ismes"
        | "ables" | "istes" => {
            if start >= r2 {
                buf.truncate(start);
                return Step1Outcome::ModifiedStop;
            }
        }
        "atrice" | "ateur" | "ation" | "atrices" | "ateurs" | "ations" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "ic") {
                    buf.truncate(buf.len() - 2);
                } else if buf.ends_with_str("ic") {
                    buf.replace_suffix(2, "iqU");
                }
                return Step1Outcome::ModifiedStop;
            }
        }
        "logie" | "logies" => {
            if start >= r2 {
                buf.replace_suffix(slen, "log");
                return Step1Outcome::ModifiedStop;
            }
        }
        "usion" | "ution" | "usions" | "utions" => {
            if start >= r2 {
                buf.replace_suffix(slen, "u");
                return Step1Outcome::ModifiedStop;
            }
        }
        "ence" | "ences" => {
            if start >= r2 {
                buf.replace_suffix(slen, "ent");
                return Step1Outcome::ModifiedStop;
            }
        }
        "ement" | "ements" => {
            if start >= rv {
                buf.truncate(start);
                if buf.ends_with_in(r2, "iv") {
                    buf.truncate(buf.len() - 2);
                    if buf.ends_with_in(r2, "at") {
                        buf.truncate(buf.len() - 2);
                    }
                } else if buf.ends_with_in(r2, "eus") {
                    buf.truncate(buf.len() - 3);
                } else if buf.ends_with_in(r1, "eus") {
                    buf.replace_suffix(3, "eux");
                } else if buf.ends_with_in(r2, "abl") || buf.ends_with_in(r2, "iqU") {
                    buf.truncate(buf.len() - 3);
                } else if buf.ends_with_in(rv, "ièr") || buf.ends_with_in(rv, "ier") {
                    buf.replace_suffix(3, "i");
                }
                return Step1Outcome::ModifiedStop;
            }
        }
        "ité" | "ités" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "abil") {
                    buf.truncate(buf.len() - 4);
                } else if buf.ends_with_str("abil") {
                    buf.replace_suffix(4, "abl");
                } else if buf.ends_with_in(r2, "ic") {
                    buf.truncate(buf.len() - 2);
                } else if buf.ends_with_str("ic") {
                    buf.replace_suffix(2, "iqU");
                } else if buf.ends_with_in(r2, "iv") {
                    buf.truncate(buf.len() - 2);
                }
                return Step1Outcome::ModifiedStop;
            }
        }
        "if" | "ive" | "ifs" | "ives" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "at") {
                    buf.truncate(buf.len() - 2);
                    if buf.ends_with_in(r2, "ic") {
                        buf.truncate(buf.len() - 2);
                    } else if buf.ends_with_str("ic") {
                        buf.replace_suffix(2, "iqU");
                    }
                }
                return Step1Outcome::ModifiedStop;
            }
        }
        "eaux" => {
            buf.replace_suffix(slen, "eau");
            return Step1Outcome::ModifiedStop;
        }
        "aux" => {
            if start >= r1 {
                buf.replace_suffix(slen, "al");
                return Step1Outcome::ModifiedStop;
            }
        }
        "euse" | "euses" => {
            if start >= r2 {
                buf.truncate(start);
                return Step1Outcome::ModifiedStop;
            } else if start >= r1 {
                buf.replace_suffix(slen, "eux");
                return Step1Outcome::ModifiedStop;
            }
        }
        "issement" | "issements" => {
            if start >= r1 && start > 0 && !is_vowel(buf.as_slice()[start - 1]) {
                buf.truncate(start);
                return Step1Outcome::ModifiedStop;
            }
        }
        "amment" => {
            if start >= rv {
                buf.replace_suffix(slen, "ant");
                return Step1Outcome::ModifiedContinueToStep2;
            }
        }
        "emment" => {
            if start >= rv {
                buf.replace_suffix(slen, "ent");
                return Step1Outcome::ModifiedContinueToStep2;
            }
        }
        "ment" | "ments" if start > rv && is_vowel(buf.as_slice()[start - 1]) => {
            buf.truncate(start);
            return Step1Outcome::ModifiedContinueToStep2;
        }
        _ => {}
    }
    Step1Outcome::Unchanged
}

fn step2a(buf: &mut SnowballBuf, rv: usize) -> bool {
    const STEP2A: &[&str] = &[
        "îmes", "îtes", "iraIent", "issant", "issante", "issantes", "issants", "issions", "issiez",
        "issais", "issait", "issaient", "irions", "iriez", "irais", "irait", "iraient", "irons",
        "iront", "irent", "isses", "issez", "isse", "iras", "irai", "ira", "ies", "ît", "is", "it",
        "ie", "ir", "i",
    ];
    if let Some((_, slen)) = buf.longest_suffix(STEP2A) {
        let start = buf.len() - slen;
        if start > rv && !is_vowel(buf.as_slice()[start - 1]) {
            buf.truncate(start);
            return true;
        }
    }
    false
}

fn step2b(buf: &mut SnowballBuf, r2: usize, rv: usize) -> bool {
    const STEP2B: &[&str] = &[
        "eraIent", "assions", "assent", "assiez", "aIent", "antes", "asses", "aient", "erait",
        "erais", "èrent", "erions", "eriez", "erons", "eront", "ions", "âmes", "âtes", "asse",
        "ante", "ants", "erai", "eras", "erez", "ait", "ais", "ant", "era", "é", "ée", "ées", "és",
        "iez", "er", "ez", "as", "ai", "ât", "a",
    ];
    let Some((suffix, slen)) = buf.longest_suffix(STEP2B) else {
        return false;
    };
    let start = buf.len() - slen;
    if start < rv {
        return false;
    }
    match suffix {
        "ions" => {
            if start >= r2 {
                buf.truncate(start);
                return true;
            }
        }
        "eraIent" | "erait" | "erais" | "èrent" | "erions" | "eriez" | "erons" | "eront"
        | "erai" | "eras" | "erez" | "era" | "er" | "ez" | "é" | "ée" | "ées" | "és" | "iez" => {
            buf.truncate(start);
            return true;
        }
        "assions" | "assent" | "assiez" | "aIent" | "antes" | "asses" | "aient" | "âmes"
        | "âtes" | "asse" | "ante" | "ants" | "ait" | "ais" | "ant" | "as" | "ai" | "ât" | "a" => {
            buf.truncate(start);
            if buf.ends_with_in(rv, "e") {
                buf.pop();
            }
            return true;
        }
        _ => {}
    }
    false
}

fn step3(buf: &mut SnowballBuf) {
    if buf.ends_with_str("Y") {
        buf.replace_suffix(1, "i");
    } else if buf.ends_with_str("ç") {
        buf.replace_suffix(1, "c");
    }
}

fn step4(buf: &mut SnowballBuf, r2: usize, rv: usize) {
    if buf.len() >= 2
        && buf.ends_with_str("s")
        && !matches!(
            buf.as_slice()[buf.len() - 2],
            'a' | 'i' | 'o' | 'u' | 'è' | 's'
        )
    {
        buf.pop();
    }
    const STEP4: &[&str] = &[
        "ières", "ière", "iers", "ier", "ion", "Ière", "Ier", "e", "ë",
    ];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP4) {
        let start = buf.len() - slen;
        if start >= rv {
            match suffix {
                "ion" => {
                    if start >= r2 && start > 0 && matches!(buf.as_slice()[start - 1], 's' | 't') {
                        buf.truncate(start);
                    }
                }
                "ier" | "ière" | "Ier" | "Ière" | "iers" | "ières" => {
                    buf.replace_suffix(slen, "i");
                }
                "e" => {
                    buf.truncate(start);
                }
                "ë" if buf.as_slice()[..start].ends_with(&['g', 'u']) => {
                    buf.truncate(start);
                }
                _ => {}
            }
        }
    }
}

fn step5(buf: &mut SnowballBuf) {
    if buf.ends_with_str("enn")
        || buf.ends_with_str("onn")
        || buf.ends_with_str("ett")
        || buf.ends_with_str("ell")
        || buf.ends_with_str("eill")
    {
        buf.pop();
    }
}

fn step6(buf: &mut SnowballBuf) {
    let chars = buf.as_slice();
    let len = chars.len();
    let mut i = len;
    while i > 0 && !is_vowel(chars[i - 1]) {
        i -= 1;
    }
    if i > 0 && matches!(chars[i - 1], 'é' | 'è') {
        buf.as_mut_slice()[i - 1] = 'e';
    }
}

pub(super) fn stem(buf: &mut SnowballBuf) {
    if buf.len() <= 2 {
        return;
    }
    prelude(buf);
    let r1 = buf.find_r1(is_vowel);
    let r2 = buf.find_r2(r1, is_vowel);
    let rv = find_rv(buf);

    let s1 = step1(buf, r1, r2, rv);
    let mut modified_s2 = false;
    if s1 != Step1Outcome::ModifiedStop {
        modified_s2 = step2a(buf, rv);
        if !modified_s2 {
            modified_s2 = step2b(buf, r2, rv);
        }
    }

    if s1 != Step1Outcome::Unchanged || modified_s2 {
        step3(buf);
    } else {
        step4(buf, r2, rv);
    }
    step5(buf);
    step6(buf);

    for ch in buf.as_mut_slice() {
        *ch = match *ch {
            'I' => 'i',
            'U' => 'u',
            'Y' => 'y',
            other => other,
        };
    }
}
