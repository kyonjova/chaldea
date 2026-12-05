# Running Uplink as a systemd user service

Runs `chaldea uplink` in the foreground under the operator's user session (so it
reads `~/.config/chaldea/uplink.toml`, `~/.config/chaldea/keys.toml`, and
`~/.config/flare/`) and logs to `journald`.

## Install

```sh
install -m 0755 uplink/target/release/chaldea ~/.local/bin/chaldea
mkdir -p ~/.config/systemd/user
cp uplink/examples/systemd/chaldea-uplink.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now chaldea-uplink.service
```

Keep it running after you log out:

```sh
sudo loginctl enable-linger "$USER"
```

## Check logs & status

```sh
systemctl --user status chaldea-uplink.service
journalctl --user -u chaldea-uplink.service -f
chaldea uplink status
```
