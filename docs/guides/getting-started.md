# Getting Started (Uplink + `chaldea top` + Aurora)

Bring up Chaldea on your Orbit controller (`spark-0`) and connect the Aurora
web cockpit in about ten minutes.

## Prerequisites

- A working **HyperFlare Orbit** setup on your controller node (`spark-0`) with
  `flare` on `PATH` and `~/.config/flare/orbit.toml` +
  `~/.config/flare/orbit/controller.key` already paired.
  Verify with `flare orbit status`.
- Rust toolchain on `spark-0` (to build the `chaldea` binary), or a prebuilt
  release tarball from GitHub Releases.
- Passwordless SSH from `spark-0` to peer Sparks (`spark-1`..`spark-3`) if you
  want peer CPU/NVML/RDMA telemetry and fleet updates.
- Docker + Docker Compose on the host where you will run **Aurora** (either an
  always-on NAS/homelab box, or `spark-0`).

---

## Step 1: Install `chaldea` on `spark-0`

From the repository root on `spark-0`:

```sh
cargo build --release --manifest-path uplink/Cargo.toml
install -Dm755 uplink/target/release/chaldea ~/.local/bin/chaldea
```

Confirm `~/.local/bin` is on your `PATH`:

```sh
chaldea --version
```

---

## Step 2: Run the Setup Wizard

Run the interactive wizard on `spark-0`:

```sh
chaldea init
```

The wizard guides you through:

1. **Core settings** (`listen`, `public_host`, topology kind `ring` / `chain` /
   `switched`, and peer SSH aliases).
2. **Native TLS** (`~/.config/chaldea/tls/ca.pem`, `cert.pem`, `key.pem`) —
   recommended whenever Aurora connects over your LAN.
3. **API keys** (`~/.config/chaldea/keys.toml` and `top.key` for `chaldea top`).
4. **Systemd user service** (`chaldea-uplink.service` with lingering enabled so
   Uplink starts at boot without an interactive login).
5. **Optional feature groups** (OpenAI `:7979` router, `ntfy` alerts, Quiet
   Hours, NUT UPS, Fleet HyperFlare Update, ComfyUI, and passwordless
   cache-purge / OS-update helpers). You can enable only what you need now and
   re-run `chaldea init` later—it edits `uplink.toml` in place while preserving
   comments and secrets.

---

## Step 3: Start Uplink & Run Preflight Checks

If you installed the systemd user unit during `chaldea init`, verify it is
active (or start it):

```sh
systemctl --user enable --now chaldea-uplink
```

Without systemd, run Uplink detached:

```sh
chaldea uplink --detach
```

Run the preflight doctor check:

```sh
chaldea doctor
```

Look for green checks on `flare`, `orbit`, `keys`, `tls`, `ssh_peers`, `rdma`,
and storage paths. If `chaldea doctor` reports fixable script/permission drift
or stray benchmark files in `$HOME`, apply fixes with:

```sh
chaldea doctor --fix
```

Open the terminal cockpit right away to see live nodes and metrics:

```sh
chaldea top
```

---

## Step 4: Create a Dedicated Key for Aurora

Mint an admin-scoped API key specifically for Aurora (keep it separate from
`top.key` and `:7979` inference keys):

```sh
chaldea key new aurora --scope admin
```

Save the printed `sk-...` secret—it is shown once.

---

## Step 5: Deploy Aurora (Docker Compose)

On the host that will run Aurora:

```sh
cd aurora
cp .env.example .env
mkdir -p certs
```

If you enabled native TLS on `spark-0`, copy **only the CA certificate**
(`ca.pem`, never `key.pem`) to the Aurora host:

```sh
scp operator@192.0.2.10:~/.config/chaldea/tls/ca.pem ./certs/ca.pem
```

Edit `aurora/.env`:

```dotenv
UPLINK_URL=https://192.0.2.10:7575
UPLINK_API_KEY=<key-from-step-4>
AURORA_BIND=0.0.0.0
AURORA_PORT=3000
ORIGIN=http://192.0.2.20:3000
NODE_EXTRA_CA_CERTS=/certs/ca.pem
```

*(If Aurora runs behind an HTTPS reverse proxy such as Caddy or Nginx Proxy
Manager, set `ORIGIN=https://aurora.example.com`, set `AURORA_BIND=127.0.0.1`
so clients cannot bypass the proxy, and set `PROTOCOL_HEADER=x-forwarded-proto`,
`HOST_HEADER=x-forwarded-host`, `ADDRESS_HEADER=x-forwarded-for`, and
`XFF_DEPTH` to your exact proxy hop count.)*

Start Aurora:

```sh
docker compose up -d
```

---

## Verify It Works

1. Open `ORIGIN` (for example `http://192.0.2.20:3000`) in your browser.
2. Complete the first-run **Register Admin** screen (stores salted `scrypt`
   credentials in `/data/auth.json` inside the container volume).
3. Confirm the top status pill shows a green dot, all Sparks appear on
   **Overview**, and clicking the version badge in the sidebar opens the
   changelog.

---

## Common Pitfalls

- **Login fails with CSRF / `Cross-site POST form submissions are forbidden`:**
  `ORIGIN` in `aurora/.env` must match the exact scheme, host, and port in your
  browser address bar (`http://192.0.2.20:3000` vs `https://aurora.example.com`).
- **Aurora shows `Offline` with TLS errors:** Confirm you copied `ca.pem` (not
  `cert.pem`), that `NODE_EXTRA_CA_CERTS=/certs/ca.pem` is set in `.env`, and
  that the IP or hostname in `UPLINK_URL` is listed as a SAN on Uplink's cert
  (re-issue with `chaldea tls init --san 192.0.2.10 --san spark-0 --force`).
- **Peer Spark CPU/GPU/RDMA rows are blank:** Enable `[ssh] enabled = true` in
  `uplink.toml` and verify `ssh -o BatchMode=yes spark-1 true` succeeds without
  prompts from `spark-0`.
- **Want to test Aurora without a Spark cluster?** Run
  `pnpm --dir aurora dev:mock` locally (`AURORA_MOCK=1`).

For day-2 upgrades, key rotation, and uninstall steps, see
[docs/operations.md](../operations.md).
