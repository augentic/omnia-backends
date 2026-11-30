# omnia-azure-vault

[![crates.io](https://img.shields.io/crates/v/omnia-azure-vault.svg)](https://crates.io/crates/omnia-azure-vault)
[![docs.rs](https://docs.rs/omnia-azure-vault/badge.svg)](https://docs.rs/omnia-azure-vault)

Azure Key Vault secrets backend for the Omnia WASI runtime, implementing the `wasi-vault` interface.

Manages secrets in Azure Key Vault using the official `azure_security_keyvault_secrets` SDK. A guest opens only the lockers `VAULT_LOCKERS` declares, and any other name fails with `not-found`.

Each secret is stored under a SHA-256 hash of its locker and name, which its tags record. So no two lockers share a secret, and a long name fits in a long locker. Values are base64url-encoded.

An absent secret reads as `None`, and deleting one succeeds. Key Vault keeps a deleted secret for the vault's retention period, so setting its name again recovers it and sets the new value over it. The deleted value stays behind as a past version, which no call reads.

MSRV: Rust 1.100

## Configuration

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `AZURE_KEYVAULT_URL` | yes | | Key Vault URL, such as `https://<vault>.vault.azure.net` |
| `AZURE_TENANT_ID` | no | | Tenant ID for service principal auth |
| `AZURE_CLIENT_ID` | no | | Client ID for service principal auth |
| `AZURE_CLIENT_SECRET` | no | | Client secret for service principal auth |
| `VAULT_LOCKERS` | no | `default` | Comma-separated lockers a guest may open |

When no service principal credentials are set, `DeveloperToolsCredential` is used as a fallback.

The identity needs get, list, set, delete and recover on secrets, or a role that grants them, such as Key Vault Secrets Officer.

A locker name holds only ASCII letters, digits, `_`, and `-`, and connecting fails on any other.

## Errors

A failure reaches the guest as one of the `omnia:vault` error kinds.

| Kind | Failure |
|------|---------|
| `not-found` | A locker `VAULT_LOCKERS` does not declare |
| `invalid` | A secret name over 512 characters, or a request Key Vault refuses with `400` or `413`, such as a value over its 25,600 characters |
| `denied` | A request Key Vault refuses with `401` or `403`, or a credential Microsoft Entra ID refuses |
| `unavailable` | A `408`, `429`, or `5xx`, a connection that fails or times out once the Azure SDK stops retrying, or a deleted secret Key Vault does not recover within 20 seconds |
| `other` | Anything else |

## Usage

Bind the backend in your host's `runtime!` map — the guest `.wasm` is untouched
(see the [Production Backends guide](https://github.com/augentic/omnia/blob/main/docs/guides/production-backends.md)):

```rust,ignore
use omnia_azure_vault::Client as AzureVault;
use omnia_wasi_vault::WasiVault;

omnia::runtime!({
    hosts: {
        WasiVault: AzureVault,
    }
});
```

For direct or embedded use, connect it yourself:

```rust,ignore
use omnia::Connect;
use omnia_azure_vault::Client;

let options = omnia_azure_vault::ConnectOptions::load_env()?;
let client = Client::connect_with(options).await?;
```

## Live tests

[`tests/live.rs`](tests/live.rs) exercises the `wasi-vault` boundary against a
real Key Vault with soft delete on, as every new vault has. It is `#[ignore]`d
so it never runs in CI; run it explicitly:

```bash
AZURE_KEYVAULT_URL=https://<vault>.vault.azure.net \
AZURE_TENANT_ID=... AZURE_CLIENT_ID=... AZURE_CLIENT_SECRET=... \
  cargo nextest run -p omnia-azure-vault --all-features --run-ignored all
```

- `vault_secret_store` runs the `omnia_test::contract::vault` rows from a real
  guest. It empties the `default` and `second` lockers first, so run it
  against a vault of your own.
- `delete_then_set` sets a deleted secret's name again at once.
- `long_names` stores two 63-character names in a 100-character locker.
- `letter_case` keeps the lockers `Gx` and `ax` apart.
- `refusals` shows a value that is too large is `invalid`, a refused client
  secret is `denied`, and an address nothing answers is `unavailable`, after
  about a minute of the Azure SDK's retries. It needs a service principal.
- `set_get_delete` round-trips one secret.

Each run leaves its deleted secrets in the vault's deleted list until the
retention period ends.

## License

MIT OR Apache-2.0
