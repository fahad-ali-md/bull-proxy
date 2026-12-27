pub mod auto;
pub mod guard;
pub mod memory;
pub mod mcp;
pub mod catalog;
mod logos;
pub mod api;
pub mod db;
pub mod providers;
pub mod route;
pub mod savers;
pub mod translate;

pub fn random_hex(bytes: usize) -> String {
    let mut b = vec![0u8; bytes];
    getrandom::getrandom(&mut b).expect("system randomness");
    b.iter().map(|x| format!("{x:02x}")).collect()
}
pub mod responses;
