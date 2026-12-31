pub fn generate_session_id() -> String {
    hex::encode(rand::random::<[u8; 16]>())
}

pub fn generate_sid(howmuch: usize) -> Vec<u8> {
    use rand::RngCore;

    let mut buf = vec![0u8; howmuch];
    rand::rng().fill_bytes(&mut buf);
    buf
}
