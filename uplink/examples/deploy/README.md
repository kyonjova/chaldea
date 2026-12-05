# Deploying Uplink with TLS

Uplink carries `Authorization: Bearer <key>` on every authenticated route, so
any non-loopback deployment should use encrypted transport. Pick whichever
topology matches your lab:

---

## 1. Native TLS in Uplink (Recommended for Remote LAN Host → Controller)

No reverse proxy or extra daemon on the Sparks. `chaldea` generates a
self-signed certificate (mode `0600` key) with your LAN IP and hostname SANs:

```sh
# On spark-0
chaldea tls init --san 192.0.2.11 --san spark-0
```

Add the printed block to `~/.config/chaldea/uplink.toml`:

```toml
listen = "0.0.0.0:7575"

[tls]
cert = "/home/operator/.config/chaldea/tls/cert.pem"
key  = "/home/operator/.config/chaldea/tls/key.pem"
```

Copy `~/.config/chaldea/tls/ca.pem` (public CA trust anchor only — **never**
`key.pem`) to your remote client or Aurora host:

- **`chaldea top` on a remote host:**
  ```sh
  chaldea top --url https://192.0.2.11:7575 --key "$CHALDEA_API_KEY" --ca-cert ./ca.pem
  # or export CHALDEA_CA_CERT=./ca.pem
  ```
- **Aurora (Node / SvelteKit) on a remote host:**
  ```env
  UPLINK_URL=https://192.0.2.11:7575
  UPLINK_API_KEY=chu_...
  NODE_EXTRA_CA_CERTS=/etc/chaldea/ca.pem
  ```
- **Local `chaldea top` / `chaldea uplink status` on `spark-0`:**
  Automatically picks up `https://127.0.0.1:7575` and trusts sibling `ca.pem`
  next to `[tls].cert` from `uplink.toml`.

> You can also point `[tls].cert` and `[tls].key` at certificates issued by
> your own internal CA (e.g. `step-ca`) or Let's Encrypt.

---

## 2. Caddy Reverse Proxy (Optional)

Bind Uplink strictly to loopback (`listen = "127.0.0.1:7575"`, no `[tls]` block)
and place [Caddyfile](Caddyfile) in front of it. `flush_interval -1` is
important so SSE (`/api/metrics/stream`, `/api/groups/*/logs`, `/api/comfy/logs`)
streams immediately without buffering.

---

## 3. Tailscale `serve` (If Tailscale Runs Directly on `spark-0`)

Keep Uplink on `127.0.0.1:7575` and expose it to your tailnet with automatic
HTTPS:

```sh
tailscale serve --bg https / http://127.0.0.1:7575
```
