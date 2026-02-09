use sha2::{Digest, Sha256};

pub fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    let digest = hasher.finalize();
    hex::encode(digest)
}

#[cfg(test)]
mod tests {
    use super::sha256_hex;

    #[test]
    fn sha256_is_stable() {
        let rfc822 = b"From: a@example.com\r\nTo: b@example.com\r\n\r\nHello";
        let hash = sha256_hex(rfc822);
        assert_eq!(
            hash,
            "59eff6b1acac954bcd38fcd398b9e74e1b6bf1e4fae2b9f84400353cd341c9b5"
        );
    }
}
