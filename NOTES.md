# Notes

Team: Nurdaulet Sovetkhan, Yernazar Rakhmetov

**How to run my image:**

Replace `<sha>` with the full SHA of the last commit:

```bash
IMAGE=ghcr.io/nurdauletsovetkhan/cdc-lab2:<sha> docker compose up -d
sleep 3      # wait until the servers are ready
curl -X POST localhost:8001/say -d '{"text": "hi"}'
sleep 1      # wait until the message reaches node-c
curl localhost:8003/log
docker compose down
```

**One design decision and why:**

All traffic between two nodes goes through one FIFO queue with one background thread per peer.
A message stays in the queue until the peer confirms it, and it has a sequence number, so the receiver
ignores repeated ones. This gives "exactly once". The snapshot also needs FIFO order: money sent before
the marker must arrive before the marker. The price: the queue grows while a peer is unreachable.

**One bug I had, how I found it, and a link to the commit that fixed it:**

The GitHub Actions job "test" failed before any test ran. The log of `./test.sh` said
"failed to read dockerfile: open Dockerfile: no such file or directory". The Dockerfile was missing
from the repository, so the image could not be built. I added it:
Commit: https://github.com/NurdauletSovetkhan/cdc-lab2/commit/9fc97c96106c87fd882d8ab8b3e68e4b2d403c3a