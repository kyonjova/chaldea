# Dropping the file cache before a start

Uplink can run one command before every start (`pre_start` in `uplink.toml`),
after the previous group has stopped and before `flare orbit run`. These files
make that command drop the Linux file cache on every node of the group, so a
launch finds as much memory available as possible when it sizes its KV cache.

Uplink itself never runs as root. The privilege is one root-owned script with
no arguments and a sudoers rule that allows only that script.

## Install

On every node (both Sparks):

```sh
sudo install -o root -g root -m 0755 chaldea-drop-caches /usr/local/sbin/chaldea-drop-caches
sudo install -o root -g root -m 0440 chaldea-drop-caches.sudoers /etc/sudoers.d/chaldea-drop-caches
sudo visudo -cf /etc/sudoers.d/chaldea-drop-caches     # must print "parsed OK"
sudo -n /usr/local/sbin/chaldea-drop-caches            # prints the before and after figures
```

Edit the user name in the sudoers file first if it is not `operator`.

On the node that runs Uplink:

```sh
install -m 0755 chaldea-purge-all ~/.local/bin/chaldea-purge-all
ssh -o BatchMode=yes spark-1 true                   # must succeed without a prompt
CHALDEA_NODES="spark-0 spark-1" chaldea-purge-all
```

> **Note:** `chaldea-purge-all` connects via `ssh -- "$node"` using each Orbit node name from `CHALDEA_NODES`. Ensure `~/.ssh/config` `Host` aliases or `/etc/hosts` resolve every Orbit node name (and user, if different from the controller) when using `chaldea-purge-all`.

Then in `~/.config/chaldea/uplink.toml`:

```toml
pre_start = ["/home/operator/.local/bin/chaldea-purge-all"]
```

and restart Uplink. The command's output appears in the log of every start
and switch (`GET /api/operation`). If it fails, the start goes ahead and the
log says so.

## By hand

`purge` is the same flush for a terminal: it uses ordinary `sudo`, and prints
`MemAvailable`, `MemFree` and `Cached` before and after with the change.
`purge -n` only shows the current figures.

```sh
install -m 0755 purge ~/.local/bin/purge
```

## What to expect

Flare sizes the KV cache from `MemAvailable`, and the kernel already counts
most of the file cache as available. Dropping caches therefore raises
`MemAvailable` by much less than it raises `MemFree`; the script prints both
so the effect on a launch can be read directly.

After `drop_caches`, the helper writes `1` to `/proc/sys/vm/compact_memory`
when the kernel exposes it (`CONFIG_COMPACTION`). Compaction does not free
additional RAM, but migrates movable pages to coalesce fragmented free pages
into contiguous high-order blocks (2 MiB / THP / DMA runs). On unified-memory
Spark nodes after repeated model switches, downloads, or disk-cache churn, this
reduces fragmentation stalls and TLB pressure during large CUDA VMM and
ConnectX-7 RoCE RDMA memory registrations. Because `chaldea-purge-all` runs on
the target nodes after the previous group stops and before `flare orbit run`,
compaction does not pause unrelated serving nodes; when running an on-demand
fleet purge while a model is actively serving, compaction can introduce a brief
latency hiccup on that node.
