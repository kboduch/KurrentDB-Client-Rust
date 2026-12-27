pub const MAX_RECEIVE_MESSAGE_SIZE: usize = 17 * 1024 * 1024;

pub mod gossip {
    pub use super::super::generated::gossip::*;
}

pub mod persistent {
    pub use super::super::generated::persistent::*;
}

pub mod projections {
    pub use super::super::generated::projections::*;
}

pub mod streams {
    pub use super::super::generated::streams::*;
}

pub mod streams_v2 {
    pub use super::super::generated::streams_v2::*;
}

pub mod streams_v2_errors {
    pub use super::super::generated::streams_v2_errors::*;
}

pub mod kurrent_rpc {
    pub use super::super::generated::kurrent_rpc::*;
}
