"""Verify retained late-port observations against receipt-audit ABBA runs."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import Timeline, publication_stages, receipt_queue


def late_only(counts):
    # On-time ports are not retained. Other counters apply only to late ports.
    return {node: {k: n for k, n in stats.items() if k != "published"}
            for node, stats in counts.items() if stats.keys() - {"published"}}


def verify_run(run, rows):
    ids, times, traces, queues, producers = {}, {}, {}, {}, {}
    for row in rows:
        producer, consumer, port = (row[key] for key in ("producer", "consumer", "port"))
        finish, latest, published = (row[k + "_us"] for k in ("finished", "latest", "published"))
        trace = tuple(row[k + "_us"] for k in ("checking", "checked", "retired", "encoding"))
        queue = tuple(row[k] for k in ("queued_us", "notifying_us", "acquired_us", "activity", "first"))
        if (not all(isinstance(x, str) and x for x in (producer, consumer, port)) or
                not all(type(x) is int for x in (finish, latest, published, *trace, *queue)) or
                not (0 <= finish <= published < 2**63 and 0 <= latest < published) or
                row["side"] != run["deployment"] or row["load"] != run["load"] or
                producer == consumer or (consumer, port) in traces):
            raise ValueError("invalid late port")
        if producers.setdefault(producer, (finish, published)) != (finish, published):
            raise ValueError("inconsistent producer timestamps")
        times.setdefault(consumer, Timeline(None, None, {}, None)).publications[port] = published
        ids.setdefault(consumer, (None, {}))[1][port] = producer, latest
        traces[consumer, port] = trace
        queues[consumer, port] = queue
    for producer, (finish, _) in producers.items():
        times[producer] = times.get(producer, Timeline(None, None, {}, None))._replace(finish=finish)

    remote = run["total"]["remote"]
    if len(rows) != remote["late"]:
        raise ValueError("incomplete late-port evidence")
    phases = publication_stages(ids, times, traces)
    queue_counts = receipt_queue(ids, times, traces, queues)
    for name, actual in (("publication_stages", phases), ("receipt_queue", queue_counts)):
        expected = run[name]
        if (any(v["published"] < v.get("late", 0) for v in expected.values()) or
                sum(v["published"] for v in expected.values()) != remote["required"] - remote["absent"]):
            raise ValueError("inconsistent publication totals")
        if late_only(actual) != late_only(expected):
            raise ValueError("changed " + name)
    return sum(map(Counter, queue_counts.values()), Counter())


def verify(batches, observations):
    rows = defaultdict(list)
    for row in observations:
        if type(row["run_index"]) is not int:
            raise ValueError("invalid run index")
        rows[row["batch"], row["run_index"]].append(row)
    results = {}
    for name, batch in batches.items():
        n = len(batch["cpus"])
        runs = batch["runs"]
        order = [(load, side) for load in (0, n//2, n) for side in "abba"]
        if not batch.get("audit_receipts") or [(r["load"], r["deployment"]) for r in runs] != order:
            raise ValueError("expected audited ABBA runs")
        total = Counter()
        for i, run in enumerate(runs):
            total.update(verify_run(run, rows.pop((name, i), [])))
        total.pop("published", None)
        results[name] = dict(total)
    if rows:
        raise ValueError("unknown batch or run index")
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("observations", type=Path)
    parser.add_argument("batches", metavar="NAME=RESULTS.json", nargs="+")
    args = parser.parse_args()
    batches = {}
    for arg in args.batches:
        name, sep, path = arg.partition("=")
        if not name or not sep or name in batches:
            parser.error("expected unique NAME=RESULTS.json")
        batches[name] = json.loads(Path(path).read_bytes())
    with args.observations.open() as stream:
        print(json.dumps(verify(batches, map(json.loads, stream)), sort_keys=True))
