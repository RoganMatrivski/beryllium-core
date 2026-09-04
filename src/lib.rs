use boltffi::*;

pub mod epub;
pub mod transport;

pub struct EpubEnumerator {
    op: opendal::Operator,
}

#[export]
impl EpubEnumerator {
    pub fn new() -> Self {
        Self {
            op: opendal::Operator::new(opendal::services::Memory::default()).unwrap(),
        }
    }
}
