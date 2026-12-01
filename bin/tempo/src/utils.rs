//! Helper functions for the Tempo node entrypoint.

use eyre::WrapErr as _;
use std::time::Duration;
use tracing::warn;

/// Force-install the default crypto provider.
///
/// This is necessary in case there are more than one available backends enabled in rustls (ring,
/// aws-lc-rs).
///
/// This should be called high in the main fn.
///
/// See also:
///   <https://github.com/snapview/tokio-tungstenite/issues/353#issuecomment-2455100010>
///   <https://github.com/awslabs/aws-sdk-rust/discussions/1257>
pub(crate) fn install_crypto_provider() {
    // https://github.com/snapview/tokio-tungstenite/issues/353
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install default rustls crypto provider");
}

pub(crate) fn block_on_consensus_public_key(
    args: &tempo_consensus::Args,
) -> eyre::Result<Option<commonware_cryptography::ed25519::PublicKey>> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .wrap_err("failed building runtime for consensus key parsing")?
        .block_on(args.public_key())
}

/// Print installed extensions as a footer after root help output.
/// Skips printing when help is for a subcommand (e.g. `tempo node --help`).
pub(crate) fn print_extensions_footer() {
    let is_subcommand_help = std::env::args()
        .skip(1)
        .any(|a| !a.starts_with('-') && a != "help");
    if is_subcommand_help {
        return;
    }

    let extensions = match tempo_ext::installed_extensions() {
        Ok(e) => e,
        Err(_) => return,
    };
    if extensions.is_empty() {
        return;
    }
    let use_color = std::io::IsTerminal::is_terminal(&std::io::stdout());
    let (b, bu, r) = if use_color {
        ("\x1b[1m", "\x1b[1m\x1b[4m", "\x1b[0m")
    } else {
        ("", "", "")
    };
    println!("\n{bu}Extensions:{r}");
    for (name, desc) in &extensions {
        if desc.is_empty() {
            println!("  {b}{name}{r}");
        } else {
            println!("  {b}{name:<22}{r} {desc}");
        }
    }
}

/// Fetches bootnodes from the given endpoint for the specified chain ID.
///
/// The endpoint must return JSON in the format:
/// `{ "<chain_id>": ["enode://...", ...] }`
pub(crate) async fn fetch_bootnodes(
    endpoint: &str,
    chain_id: u64,
) -> eyre::Result<Vec<reth_network_peers::NodeRecord>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .wrap_err("failed to build HTTP client")?;

    let resp: std::collections::HashMap<String, Vec<String>> = client
        .get(endpoint)
        .send()
        .await
        .wrap_err("request failed")?
        .error_for_status()
        .wrap_err("endpoint returned error status")?
        .json()
        .await
        .wrap_err("failed to parse response as JSON")?;

    Ok(resp
        .get(&chain_id.to_string())
        .map(|entries| {
            entries
                .iter()
                .filter_map(
                    |entry| match entry.parse::<reth_network_peers::NodeRecord>() {
                        Ok(record) => Some(record),
                        Err(err) => {
                            warn!(
                                %err,
                                entry = entry.as_str(),
                                chain_id,
                                endpoint,
                                "skipping invalid bootnode entry from endpoint"
                            );
                            None
                        }
                    },
                )
                .collect()
        })
        .unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    const VALID_ENODE: &str = "enode://ac906289e4b7f12df423d654c5a962b6ebe5b3a74cc9e06292a85221f9a64a6f1cfdd6b714ed6dacef51578f92b34c60ee91e9ede9c7f8fadc4d347326d95e2b@146.190.13.128:30303";

    async fn serve_bootnodes(body: String) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let _ = socket.read(&mut buf).await.unwrap();
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn fetch_bootnodes_skips_malformed_entries() {
        let endpoint = serve_bootnodes(format!(
            r#"{{"4217": ["{VALID_ENODE}", "enode://not-a-node", ""]}}"#
        ))
        .await;

        let nodes = fetch_bootnodes(&endpoint, 4217).await.unwrap();

        assert_eq!(nodes.len(), 1);
        assert_eq!(
            nodes[0].address,
            IpAddr::V4(Ipv4Addr::new(146, 190, 13, 128))
        );
        assert_eq!(nodes[0].tcp_port, 30303);
    }
}
