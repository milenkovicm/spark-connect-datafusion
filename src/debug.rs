use std::fmt::{Debug, Formatter};

use crate::spark::connect::LocalRelation;
use crate::spark::connect::execute_plan_response::ArrowBatch;

impl Debug for ArrowBatch {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let ArrowBatch {
            row_count,
            data,
            start_offset,
            chunk_index,
            num_chunks_in_batch,
        } = self;
        f.debug_struct("ArrowBatch")
            .field("row_count", row_count)
            .field("data", &DebugBinary(data.len()))
            .field("start_offset", start_offset)
            .field("chunk_index", chunk_index)
            .field("num_chunks_in_batch", num_chunks_in_batch)
            .finish()
    }
}

impl Debug for LocalRelation {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let LocalRelation { data, schema } = self;
        f.debug_struct("LocalRelation")
            .field("data", &data.as_ref().map(|x| DebugBinary(x.len())))
            .field("schema", schema)
            .finish()
    }
}

/// Prints only the length of binary payloads.
struct DebugBinary(usize);

impl Debug for DebugBinary {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "<{} bytes>", self.0)
    }
}
