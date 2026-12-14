//! Optional mutual TLS for the loopback protocol. An invalid configuration
//! always fails closed. Remote shards use their own etcd credentials.
use anyhow::{Result, ensure};
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::WebPkiClientVerifier,
};
use std::{
    io::{Read, Write},
    net::TcpStream,
    path::PathBuf,
    sync::Arc,
};

pub trait Wire: Read + Write {}
impl<T: Read + Write> Wire for T {}

struct Identity {
    roots: RootCertStore,
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}
fn load() -> Result<Option<Identity>> {
    let Some(dir) = std::env::var_os("YEARWOOD_TLS_DIR") else {
        return Ok(None);
    };
    ensure!(!dir.is_empty(), "empty TLS directory");
    let dir = PathBuf::from(dir);
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(dir.join("ca.crt"))? {
        roots.add(cert?)?;
    }
    ensure!(!roots.is_empty(), "empty trust store");
    let certs =
        CertificateDer::pem_file_iter(dir.join("identity.crt"))?.collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(dir.join("identity.key"))?;
    Ok(Some(Identity { roots, certs, key }))
}

pub fn server() -> Result<Option<Arc<ServerConfig>>> {
    let Some(id) = load()? else { return Ok(None) };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(id.roots), provider.clone())
            .build()?;
    Ok(Some(Arc::new(
        ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(verifier)
            .with_single_cert(id.certs, id.key)?,
    )))
}
type Session = (Box<dyn Wire>, Option<Arc<super::access::Grant>>);
pub fn accept(
    mut stream: TcpStream,
    config: Option<Arc<ServerConfig>>,
    policy: Option<super::access::Policy>,
) -> Result<Session> {
    use sha2::{Digest, Sha256};
    let Some(config) = config else {
        return Ok((Box::new(stream), None));
    };
    let mut conn = ServerConnection::new(config)?;
    conn.complete_io(&mut stream)?;
    let grant = if let Some(policy) = policy {
        let cert = conn
            .peer_certificates()
            .and_then(|chain| chain.first())
            .ok_or_else(|| anyhow::anyhow!("no client certificate"))?;
        let key: String = Sha256::digest(cert.as_ref())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        Some(
            policy
                .get(&key)
                .ok_or_else(|| anyhow::anyhow!("unlisted client"))?
                .clone(),
        )
    } else {
        None
    };
    Ok((Box::new(StreamOwned::new(conn, stream)), grant))
}
pub fn connect(stream: TcpStream) -> Result<Box<dyn Wire>> {
    let Some(id) = load()? else {
        return Ok(Box::new(stream));
    };
    let config = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_root_certificates(id.roots)
    .with_client_auth_cert(id.certs, id.key)?;
    let conn = ClientConnection::new(Arc::new(config), stream.peer_addr()?.ip().into())?;
    Ok(Box::new(StreamOwned::new(conn, stream)))
}
