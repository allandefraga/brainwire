//! Certificates for tests, made with the `openssl` command.
use brainwire_replication::network::TlsFiles;
use std::{path::Path, process::Command as Process};

pub fn files(path: &Path, stem: &str) -> TlsFiles {
    TlsFiles {
        cert: path.join(format!("{stem}.crt")),
        key: path.join(format!("{stem}.key")),
        ca: path.join("ca.crt"),
    }
}

fn openssl(path: &Path, args: &[&str]) {
    let result = Process::new("openssl")
        .current_dir(path)
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "openssl failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
}

/// An authority `ca` and the certificates `leaf` (this machine), `wrong` (another one) and
/// `expired` (this machine, years ago).
pub fn certificates(path: &Path) {
    std::fs::write(path.join("ca.cnf"), "[req]\ndistinguished_name=dn\nprompt=no\n[dn]\nCN=synthetic-private-ca\n[v3_ca]\nbasicConstraints=critical,CA:true,pathlen:0\nkeyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n").unwrap();
    openssl(
        path,
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-keyout",
            "ca.key",
            "-out",
            "ca.crt",
            "-config",
            "ca.cnf",
            "-extensions",
            "v3_ca",
        ],
    );
    for (stem, san) in [
        ("leaf", "IP:127.0.0.1,DNS:localhost"),
        ("wrong", "DNS:wrong.example"),
    ] {
        std::fs::write(path.join(format!("{stem}.cnf")), format!("[leaf]\nbasicConstraints=critical,CA:false\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always,issuer\nsubjectAltName={san}\n")).unwrap();
        openssl(
            path,
            &[
                "req",
                "-new",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-subj",
                "/CN=synthetic-peer",
                "-keyout",
                &format!("{stem}.key"),
                "-out",
                &format!("{stem}.csr"),
            ],
        );
        openssl(
            path,
            &[
                "x509",
                "-req",
                "-days",
                "1",
                "-in",
                &format!("{stem}.csr"),
                "-CA",
                "ca.crt",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-out",
                &format!("{stem}.crt"),
                "-extfile",
                &format!("{stem}.cnf"),
                "-extensions",
                "leaf",
            ],
        );
    }
    std::fs::write(path.join("index"), "").unwrap();
    std::fs::write(path.join("ca.serial"), "01").unwrap();
    let ca = "[ca]\ndefault_ca=x\n[x]\ndatabase=index\nserial=ca.serial\nnew_certs_dir=.\ndefault_md=sha256\npolicy=p\n[p]\ncommonName=supplied\n";
    std::fs::write(path.join("sign.cnf"), ca).unwrap();
    let sign = "ca -batch -notext -config sign.cnf -cert ca.crt -keyfile ca.key -in leaf.csr -out expired.crt -startdate 200101000000Z -enddate 200102000000Z -extfile leaf.cnf -extensions leaf";
    openssl(path, &sign.split(' ').collect::<Vec<_>>());
    std::fs::copy(path.join("leaf.key"), path.join("expired.key")).unwrap();
}
