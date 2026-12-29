use bytes::Bytes;
use cray_core::bounded::BoundedMap;

pub struct Reorder {
    next: u64,
    fin: Option<u64>,
    pending: BoundedMap<u64, Bytes>,
    pub buf: Vec<Bytes>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReorderError {
    InvalidSeq,
    Full,
}

impl Reorder {
    pub fn new() -> Self {
        Self::new_with_capacity(100)
    }

    pub fn new_with_capacity(cap: usize) -> Self {
        Self {
            next: 0,
            fin: None,
            pending: BoundedMap::new(cap),
            buf: Vec::with_capacity(cap),
        }
    }

    pub fn push(&mut self, seq: u64, buf: Bytes) -> Result<(), ReorderError> {
        self.buf.clear();
        if seq < self.next {
            return Ok(());
        }

        if self.pending.contains_key(&seq) {
            return Ok(());
        }

        if buf.is_empty() {
            match self.fin {
                Some(f) if f != seq => return Err(ReorderError::InvalidSeq),
                _ => self.fin = Some(seq),
            }
        }

        if let Some(f) = self.fin
            && seq > f
        {
            return Err(ReorderError::InvalidSeq);
        }

        match seq {
            seq if seq == self.next => {
                self.next += 1;
                self.buf.push(buf);
                while let Some(b) = self.pending.remove(&self.next) {
                    self.next += 1;
                    self.buf.push(b);
                }
                Ok(())
            }
            seq if seq > self.next => match self.pending.insert(seq, buf) {
                Ok(_) => Ok(()),
                Err(_) => Err(ReorderError::Full),
            },
            _ => Err(ReorderError::InvalidSeq),
        }
    }
}

impl Default for Reorder {
    fn default() -> Self {
        Self::new()
    }
}
