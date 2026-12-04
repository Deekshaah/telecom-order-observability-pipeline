import json
import random
import os
from datetime import datetime, timedelta, timezone

STAGES = ["SALES_FINALIZED", "PROVISIONING", "BILLING_SENT"]
SERVICES = {
    "SALES_FINALIZED": "AmdocsOrderSync",
    "PROVISIONING": "ProvisioningEngine",
    "BILLING_SENT": "BillingBridge",
}

HEALTHY_NOTES = [
    "Fiber ONT handshake verified; IP lease assigned cleanly.",
    "Order package validated against regional billing catalog.",
    "Provisioning profile pushed to edge router without packet loss.",
]

FAILURE_NOTES = [
    "Timeout waiting for Amdocs subscriber lock after 3000ms.",
    "BGP session flap on regional gateway caused provisioning rollback.",
    "Customer account billing cycle mismatch; invoice generation halted.",
]

CORRUPT_NOTES = [
    "",
    "null",
    "###CORRUPT_BUFFER_0x88F9_UNDEFINED###",
]

def generate_order_stream(output_path: str, total_events: int = 100):
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    current_time = datetime.now(timezone.utc)
    last_valid_line = None
    stats = {
        "healthy": 0,
        "latency_spike": 0,
        "null_skew": 0,
        "duplicate": 0,
        "corrupt_json": 0,
        "schema_drift": 0,
        "malformed_text": 0,
    }

    with open(output_path, "w", encoding="utf-8") as outfile:
        for i in range(1, total_events + 1):
            current_time += timedelta(seconds=random.randint(2, 15))
            stage = random.choice(STAGES)
            order_id = f"ORD-{1000 + random.randint(1, 25)}"
            customer_id = f"CUST-{random.randint(500, 560)}"
            latency_ms = random.randint(80, 450)
            status = "SUCCESS"
            error_obj = None
            diagnostic_note = random.choice(HEALTHY_NOTES)
            metrics_obj = {"latency_ms": latency_ms}

            roll = random.random()

            # 1. Duplicate Network Retry (5%)
            if roll < 0.05 and last_valid_line is not None:
                outfile.write(last_valid_line + "\n")
                stats["duplicate"] += 1
                continue

            # 2. Corrupt/Truncated JSON (5%)
            elif roll < 0.10:
                broken_line = f'{{"event_id": "EVT-{i:04d}", "order_id": "{order_id}", "status": "FAILED"'
                outfile.write(broken_line + "\n")
                stats["corrupt_json"] += 1
                continue

            # 3. Null / Skewed Customer Key (5%)
            elif roll < 0.15:
                customer_id = random.choice([None, "SYS_ERR"])
                status = "FAILED"
                error_obj = {"code": "ERR_NULL_ACCOUNT", "retryable": False}
                diagnostic_note = "Missing or placeholder customer account key blocked billing sync."
                stats["null_skew"] += 1

            # 4. Upstream Schema Drift (8%) - String latency instead of int + unexpected field
            elif roll < 0.23:
                metrics_obj = {"latency_ms": f"{latency_ms}ms", "schema_v2_flag": True}
                diagnostic_note = "Upstream microservice emitted v2 string-typed latency payload."
                stats["schema_drift"] += 1

            # 5. Malformed Diagnostic Text (7%) - Pollutes downstream RAG/Vector embeddings
            elif roll < 0.30:
                diagnostic_note = random.choice(CORRUPT_NOTES)
                stats["malformed_text"] += 1

            # 6. SLA Latency Spike + Realistic Failure Note (10%)
            elif roll < 0.40:
                latency_ms = random.randint(3500, 8500)
                metrics_obj = {"latency_ms": latency_ms}
                status = random.choice(["SUCCESS", "FAILED"])
                if status == "FAILED":
                    error_obj = {"code": "ERR_DOWNSTREAM_TIMEOUT", "retryable": True}
                    diagnostic_note = random.choice(FAILURE_NOTES)
                stats["latency_spike"] += 1

            # 7. Healthy Event (60%)
            else:
                stats["healthy"] += 1

            payload = {
                "event_id": f"EVT-{i:04d}",
                "timestamp": current_time.isoformat().replace("+00:00", "Z"),
                "service": SERVICES[stage],
                "order": {
                    "id": order_id,
                    "customer_id": customer_id,
                    "stage": stage,
                },
                "status": status,
                "error": error_obj,
                "diagnostic_notes": diagnostic_note,
                "metrics": metrics_obj,
            }

            json_line = json.dumps(payload)
            outfile.write(json_line + "\n")
            last_valid_line = json_line

    print(f"Generated {total_events} stream events -> {output_path}")
    print("Anomaly Injection Breakdown:", stats)

if __name__ == "__main__":
    generate_order_stream("data/raw_logs/order_stream_batch_01.jsonl", total_events=100)

