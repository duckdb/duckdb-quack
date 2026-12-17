# Test certificate chain

A three-level chain for `test/sql/serve_ssl_chain.test`. It exists only for tests: never trust `root.pem` anywhere else.

| File            | Contents                                                                              |
|-----------------|---------------------------------------------------------------------------------------|
| `root.pem`      | Self-signed root CA, "Quack Test Root CA". What a client trusts.                      |
| `leaf.pem`      | Certificate for `localhost`, `127.0.0.1` and `::1`, issued by the intermediate CA.     |
| `fullchain.pem` | `leaf.pem` followed by the intermediate CA certificate. What a server presents.        |
| `leaf_key.pem`  | Private key of `leaf.pem`.                                                             |

The intermediate CA certificate, "Quack Test Intermediate CA", is issued by the root and is only in `fullchain.pem`. The
private keys of the two CAs were thrown away. All certificates are valid until 2126.

They were made with OpenSSL 3:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -keyout root_key.pem -out root.pem -days 36500 \
    -subj "/CN=Quack Test Root CA" \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"

openssl req -newkey rsa:2048 -nodes -keyout intermediate_key.pem -out intermediate.csr \
    -subj "/CN=Quack Test Intermediate CA"
cat > intermediate.ext <<END
basicConstraints=critical,CA:TRUE,pathlen:0
keyUsage=critical,keyCertSign,cRLSign
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid
END
openssl x509 -req -in intermediate.csr -CA root.pem -CAkey root_key.pem -CAcreateserial \
    -out intermediate.pem -days 36500 -extfile intermediate.ext

openssl req -newkey rsa:2048 -nodes -keyout leaf_key.pem -out leaf.csr -subj "/CN=localhost"
cat > leaf.ext <<END
subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1
basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid
END
openssl x509 -req -in leaf.csr -CA intermediate.pem -CAkey intermediate_key.pem -CAcreateserial \
    -out leaf.pem -days 36500 -extfile leaf.ext

cat leaf.pem intermediate.pem > fullchain.pem
```
