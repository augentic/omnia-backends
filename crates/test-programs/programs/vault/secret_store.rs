//! The `omnia_test::contract::vault` rows over the `default` locker, all at
//! once, so a backend's `omnia:vault` meets the contract.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::vault;
use omnia_test::contract;

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let locker = vault::default().await.expect("open the default locker");
    contract::vault::all(&locker).await;
}
