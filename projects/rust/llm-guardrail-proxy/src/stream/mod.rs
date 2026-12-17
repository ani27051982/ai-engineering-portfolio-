// Author: Animesh Kumar Dubey

//! Streamed replies: the server-sent events parser ([`sse`]), the sliding-window output
//! scanner ([`scanner`]) and the per-protocol event rewriting ([`relay`]).

pub mod relay;
pub mod scanner;
pub mod sse;
