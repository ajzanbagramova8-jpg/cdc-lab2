# Notes

Team: Bagramova Aizhan

**How to run my image:**

```bash
IMAGE=ghcr.io/ajzanbagramova8-jpg/cdc-lab2:<full commit SHA> docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

**One design decision and why:** All traffic between two nodes goes through one queue per peer.
Messages have sequence numbers, are resent until acknowledged, and duplicates are ignored. This gives
reliable FIFO channels, which Chandy-Lamport needs: a marker must not overtake money sent before it.

**One bug I had, how I found it:** The tests passed, but the publish job failed. Its log showed
"denied" from ghcr.io after the image layers were pushed. I re-ran the failed job and it passed.
There is no fix commit, because the code did not change.
