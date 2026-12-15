# signaller (public selection)

Signaller is the hub of signals of an agdev installation. This repository publishes one part of it: the
**`schedule` service**, which

- keeps the schedule of long-task plans (which signal is due, who receives it, which delivery is outstanding)
  and delivers signals through WFE with receipts;
- keeps **notices** a project posts for the person (`POST /api/notices`, `GET /api/notices`), which pages show:
  aghangout's top page reads them from here as お知らせ.

Use it as a project of an agdev installation: `project.yaml` declares the service `schedule` (port 8799, health
`/health`), and the installation finds it through `api/services?project=signaller`. It needs the `agdev core` command and
`AGDEV_CORE_URL` (the core's address) in its environment, and keeps its data in `$AGDEV_SERVICE_DATA`
(`schedule.db`). Python 3 standard library only. Full reference: [`src/schedule/README.md`](src/schedule/README.md).

Quick check of the notices: with the service running,
`curl -X POST localhost:8799/api/notices -H 'content-type: application/json' -d '{"id":"hello","title":"Hello","from":"me","by":"me"}'`
then `curl localhost:8799/api/notices`.

What is not here: signaller's other parts (the todo queue and the OSC, LTC and Art-Net timecode tools) are not
published. Where the service's README or code names such a part, or an internal development episode
(labels like `big_long_task p5` or `expo p1`), that material is not in this repository either.

Licence: CC0-1.0 (see `LICENSE`).
