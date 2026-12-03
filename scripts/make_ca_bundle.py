"""Build a CA bundle = certifi's list + the root certificates Windows trusts.

Why: antivirus "HTTPS scanning" (e.g. Avast Web/Mail Shield) re-signs secure
connections with its own root certificate. Windows trusts that root, but the
`requests` library (used by statsbombpy) only trusts certifi's list, so it fails
with CERTIFICATE_VERIFY_FAILED. This bundle keeps certificate checking ON and
simply adds the roots Windows already trusts.

Run once (Windows):  .\\.venv\\Scripts\\python.exe scripts\\make_ca_bundle.py
scripts/setup_env.ps1 then points REQUESTS_CA_BUNDLE at the file it writes.
On macOS/Linux this is not needed.
"""
import pathlib
import ssl
import sys

import certifi

# >> Output goes to .certs/ inside the repo (git-ignored, machine-specific).
out = pathlib.Path(__file__).resolve().parents[1] / ".certs" / "ca-bundle.pem"


def main() -> int:
    if not hasattr(ssl, "enum_certificates"):
        print("Not Windows: nothing to do (certifi alone is fine).")
        return 0
    pems = [pathlib.Path(certifi.where()).read_text(encoding="ascii")]
    added = 0
    for store in ("ROOT", "CA"):
        # >> enum_certificates lists (cert bytes, encoding, trust) from the
        # >> Windows certificate store. Only X.509 certificates trusted for
        # >> server authentication (or for every purpose) are added.
        for cert, encoding, trust in ssl.enum_certificates(store):
            if encoding != "x509_asn":
                continue
            if trust is not True and "1.3.6.1.5.5.7.3.1" not in trust:
                continue
            pems.append(ssl.DER_cert_to_PEM_cert(cert))
            added += 1
    out.parent.mkdir(exist_ok=True)
    out.write_text("\n".join(pems), encoding="ascii")
    print(f"Wrote {out} (certifi + {added} Windows certificates)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
