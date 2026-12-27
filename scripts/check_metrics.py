"""Read-only integration checks. Run inside the private directory fixture."""
from base64 import b64encode
import json
import math
import os
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def eventually(probe, seconds=75):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return probe()
        except (AssertionError, URLError, TimeoutError, ConnectionError) as failure:
            if time.monotonic() >= deadline:
                raise RuntimeError("Observation did not converge") from failure
            time.sleep(2)


def scrape():
    with urlopen("http://worker:9400/metrics", timeout=6) as response:
        document = response.read().decode()
        assert response.headers.get_content_type() == "text/plain"
    assert not any(s in document for s in ("evt-07", "backlog-", "ONT-07", "NOC-SOUTH"))
    samples = {}
    for line in document.splitlines():
        if line.startswith("lab_"):
            metric, value, *_ = line.split()
            samples[metric] = float(value)
    expected = {
        "lab_outbox_batch_count": 4,
        "lab_outbox_batch_sum": 34,
        "lab_outbox_batch_max": 16,
        "lab_outbox_delivery_seconds_count": 34,
        "lab_outbox_pending": 1,
        "lab_outbox_snapshot_up": 1,
        "lab_readings_replayed_total": 1,
        "lab_readings_observation_conflicts_total": 0,
        "lab_readings_quarantined_total": 1,
        "lab_directory_failures_total": 1,
        "lab_directory_timeouts_total": 0,
        "lab_outbox_confirmation_failures_total": 0,
        "lab_outbox_unconfirmed_total": 0,
        "lab_outbox_stale_total": 0,
    }
    for metric, number in expected.items():
        assert samples.get(metric) == number, (metric, samples.get(metric), number)
    assert samples["lab_outbox_oldest_seconds"] >= 5
    assert samples["lab_outbox_delay_seconds"] == 1
    assert any(k.startswith("lab_outbox_delivery_seconds_bucket{") for k in samples)


def verify_boundary():
    for endpoint, method, status in [("/metrics", "POST", 405), ("/metrics/raw", "GET", 404)]:
        try:
            with urlopen(Request("http://worker:9400" + endpoint, method=method), timeout=5):
                raise AssertionError("Unexpected metrics access")
        except HTTPError as error:
            assert error.code == status


def check_dashboard(password):
    # Scope the temporary credential to this isolated Grafana instance.
    auth = b64encode(("lab:" + password).encode()).decode()

    def grafana(path):
        request = Request("http://grafana:3000/api/" + path, headers={"Authorization": "Basic " + auth})
        with urlopen(request, timeout=6) as response:
            return json.load(response)

    def query(expression):
        result = grafana("datasources/proxy/uid/lab-prometheus/api/v1/query?" + urlencode({"query": expression}))
        assert result["status"] == "success"
        return [float(row["value"][1]) for row in result["data"]["result"]]

    def inspect():
        dashboard = grafana("dashboards/uid/ecs-outbox")["dashboard"]
        assert len(dashboard["panels"]) == 8
        assert query("up{job=\"enrichment\"}") == [1]
        assert query("sum(lab_outbox_delivery_seconds_count)") == [35]
        assert query("max(lab_outbox_pending)") == [0]
        assert query("min(lab_outbox_snapshot_up)") == [1]
        expressions = [target["expr"] for panel in dashboard["panels"] for target in panel["targets"]]
        assert "sum(lab_readings_observation_conflicts_total)" in expressions
        for expression in expressions:
            values = query(expression)
            assert values and all(map(math.isfinite, values)), expression
        return len(expressions)

    count = eventually(inspect, seconds=100)
    print(f"PASS | Prometheus and Grafana | 8 provisioned panels | {count} queries returned finite values")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions must be enabled for the verification script")
    if os.environ.get("CHECK_DASHBOARD") == "1":
        check_dashboard(os.environ["LAB_GRAFANA_PASSWORD"])
    else:
        eventually(scrape)
        verify_boundary()
        print("PASS | Metrics | 4 nonempty claims | 1 active lease | bounded labels and GET only")
