// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Snowball Portuguese stemming algorithm.

use super::SnowballBuf;

#[inline]
fn is_vowel(ch: char) -> bool {
    matches!(
        ch,
        'a' | 'e' | 'i' | 'o' | 'u' | 'á' | 'é' | 'í' | 'ó' | 'ú' | 'â' | 'ê' | 'ô'
    )
}

fn step1(buf: &mut SnowballBuf, r1: usize, r2: usize) -> bool {
    const STEP1: &[&str] = &[
        "amentos", "imentos", "amento", "imento", "adora", "adores", "adoras", "ações", "ação",
        "uções", "ução", "âncias", "ências", "ência", "ância", "logias", "logia", "idades",
        "idade", "amente", "ismos", "áveis", "íveis", "istas", "ismo", "ável", "ível", "ista",
        "ador", "osas", "osos", "ivas", "ivos", "icas", "icos", "eza", "ezas", "ico", "ica", "oso",
        "osa", "ivo", "iva", "mente",
    ];
    let Some((suffix, slen)) = buf.longest_suffix(STEP1) else {
        return false;
    };
    let start = buf.len() - slen;
    match suffix {
        "eza" | "ezas" | "ico" | "ica" | "icos" | "icas" | "ismo" | "ismos" | "ável" | "ível"
        | "áveis" | "íveis" | "ista" | "istas" | "oso" | "osa" | "osos" | "osas" | "amento"
        | "amentos" | "imento" | "imentos" | "ância" | "âncias" => {
            if start >= r2 {
                buf.truncate(start);
                return true;
            }
        }
        "adora" | "ador" | "ação" | "adoras" | "adores" | "ações" => {
            if start >= r2 {
                buf.truncate(start);
                if buf.ends_with_in(r2, "ic") {
                    buf.truncate(buf.len() - 2);
                }
                return true;
            }
        }
        "logia" | "logias" => {
            if start >= r2 {
                buf.replace_suffix(slen, "log");
                return true;
            }
        }
        "ução" | "uções" => {
            if start >= r2 {
                buf.replace_suffix(slen, "u");
                return true;
            }
        }
        "ência" | "ências" => {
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
                    || buf.ends_with_in(r2, "avel")
                    || buf.ends_with_in(r2, "ível")
                {
                    buf.truncate(buf.len() - 4);
                }
                return true;
            }
        }
        "idade" | "idades" => {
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

fn step2(buf: &mut SnowballBuf, rv: usize) -> bool {
    const VERB: &[&str] = &[
        "aríamos", "eríamos", "iríamos", "ássemos", "êssemos", "íssemos", "áramos", "éramos",
        "íramos", "aríeis", "eríeis", "iríeis", "ásseis", "ésseis", "ísseis", "aremos", "eremos",
        "iremos", "ávamos", "íamos", "ariam", "eriam", "iriam", "arias", "erias", "irias", "areis",
        "ereis", "ireis", "áreis", "êreis", "íreis", "áveis", "assem", "essem", "issem", "asses",
        "esses", "isses", "astes", "estes", "istes", "ardes", "erdes", "irdes", "armos", "ermos",
        "irmos", "arão", "erão", "irão", "arem", "erem", "irem", "ares", "eres", "ires", "aram",
        "eram", "iram", "aras", "eras", "iras", "arás", "erás", "irás", "aria", "eria", "iria",
        "asse", "esse", "isse", "aste", "este", "iste", "ando", "endo", "indo", "amos", "emos",
        "imos", "ámos", "adas", "idas", "ados", "idos", "arei", "erei", "irei", "avam", "avas",
        "íeis", "ará", "erá", "irá", "ava", "iam", "ias", "ara", "era", "ira", "ada", "ida", "ado",
        "ido", "ais", "eis", "ar", "er", "ir", "as", "es", "is", "am", "em", "ei", "eu", "iu",
        "ou", "ia",
    ];
    if let Some((_, slen)) = buf.longest_suffix(VERB) {
        let start = buf.len() - slen;
        if start >= rv {
            buf.truncate(start);
            return true;
        }
    }
    false
}

fn step3(buf: &mut SnowballBuf, rv: usize) {
    if buf.ends_with_in(rv, "i") && buf.len() >= 2 && buf.as_slice()[buf.len() - 2] == 'c' {
        buf.pop();
    }
}

fn step4(buf: &mut SnowballBuf, rv: usize) {
    const RESIDUAL: &[&str] = &["os", "a", "i", "o", "á", "í", "ó"];
    if let Some((_, slen)) = buf.longest_suffix(RESIDUAL) {
        let start = buf.len() - slen;
        if start >= rv {
            buf.truncate(start);
        }
    }
}

fn step5(buf: &mut SnowballBuf, rv: usize) {
    if buf.ends_with_in(rv, "e") || buf.ends_with_in(rv, "é") || buf.ends_with_in(rv, "ê") {
        buf.pop();
        if (buf.ends_with_in(rv, "u") && buf.len() >= 2 && buf.as_slice()[buf.len() - 2] == 'g')
            || (buf.ends_with_in(rv, "i") && buf.len() >= 2 && buf.as_slice()[buf.len() - 2] == 'c')
        {
            buf.pop();
        }
    } else if buf.ends_with_in(rv, "ç") {
        buf.replace_suffix(1, "c");
    }
}

pub(super) fn stem(buf: &mut SnowballBuf) {
    if buf.len() <= 2 {
        return;
    }
    // Note: handle `ações`/`ação` before sentinel conversion so `ã` matches
    // cleanly, then apply nasal sentinel for R1/R2/RV.
    let mut work = buf.as_slice().to_vec();
    for ch in &mut work {
        if *ch == 'ã' {
            *ch = 'Ã';
        } else if *ch == 'õ' {
            *ch = 'Õ';
        }
    }
    buf.replace_all_chars(work);
    let r1 = buf.find_r1(is_vowel);
    let r2 = buf.find_r2(r1, is_vowel);
    let rv = buf.find_rv_romance(is_vowel);
    // Restore `ã`/`õ` for suffix matching, preserving R1/R2/RV positions.
    for ch in buf.as_mut_slice() {
        *ch = match *ch {
            'Ã' => 'ã',
            'Õ' => 'õ',
            other => other,
        };
    }

    // Step 1 deletes standard suffixes (including `ações`/`ação` in R2); if
    // unchanged, run Step 2.
    let modified_s1 = step1(buf, r1, r2);
    let modified_s2 = if !modified_s1 { step2(buf, rv) } else { false };
    if modified_s1 || modified_s2 {
        step3(buf, rv);
    } else {
        step4(buf, rv);
    }
    step5(buf, rv);
}
