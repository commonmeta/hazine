//! Access tokens for Quack.

use std::fs::File;
use std::io::{self, Read};

const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

/// The largest multiple of the alphabet's size that fits in a byte: bytes at
/// or above it are dropped, so every character is equally likely.
const LIMIT: u8 = (256 / ALPHABET.len() * ALPHABET.len()) as u8;

/// A random alphanumeric token of `len` characters, from the system's CSPRNG.
pub fn generate(len: usize) -> io::Result<String> {
    let mut random = File::open("/dev/urandom")?;
    let mut token = String::with_capacity(len);
    let mut buf = [0u8; 64];
    while token.len() < len {
        random.read_exact(&mut buf)?;
        token.extend(
            buf.iter()
                .filter(|&&b| b < LIMIT)
                .map(|&b| ALPHABET[usize::from(b) % ALPHABET.len()] as char)
                .take(len - token.len()),
        );
    }
    Ok(token)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_alphanumeric_of_the_asked_length() {
        for len in [0, 1, 40, 200] {
            let token = generate(len).unwrap();
            assert_eq!(token.len(), len);
            assert!(token.bytes().all(|b| b.is_ascii_alphanumeric()), "{token}");
        }
    }

    #[test]
    fn tokens_differ() {
        assert_ne!(generate(40).unwrap(), generate(40).unwrap());
    }
}
