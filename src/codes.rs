use rand::Rng;

use crate::state::AppState;

const CODE_ALPHABET: &[u8] = b"23456789ABCDEFGHJKLMNPQRSTUVWXYZ";
pub const CODE_LEN: usize = 8;

pub fn generate_unique_code(state: &AppState) -> Option<String> {
    let mut rng = rand::thread_rng();

    for _ in 0..32 {
        let mut buf = String::with_capacity(CODE_LEN);
        for _ in 0..CODE_LEN {
            let idx = rng.gen_range(0..CODE_ALPHABET.len());
            buf.push(CODE_ALPHABET[idx] as char);
        }

        if !state.rooms.contains_key(&buf) {
            return Some(buf);
        }
    }

    None
}

pub fn normalize_code(raw: &str) -> String {
    raw.trim().to_ascii_uppercase()
}

pub fn is_valid_code_format(code: &str) -> bool {
    code.len() == CODE_LEN && code.bytes().all(|b| CODE_ALPHABET.contains(&b))
}