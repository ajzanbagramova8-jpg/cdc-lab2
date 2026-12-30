# Notes

Team: Bagramova Aizhan, <partner name, or delete this if solo>

**How to run my image:**

```bash
IMAGE=ghcr.io/<your-github-name>/cdc-lab2:<commit SHA> docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

**One design decision and why:** All traffic between two nodes (chat, store writes, money, snapshot markers) goes through one
queue per peer. Each message has a sequence number and stays in the queue until the peer acknowledges it, and the receiver
ignores numbers it has already processed. This gives reliable, exactly-once, FIFO channels in one place. Chandy-Lamport
needs FIFO: a marker must not overtake money sent before it.

**One bug I had, how I found it, and a link to the commit that fixed it:**
<write about a real bug you hit>
