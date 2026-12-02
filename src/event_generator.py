
import json
import random
import os
from datetime import datetime, timedelta, timezone

STAGES = ["SALES_FINALIZED", "PROVISIONING", "BILLING_SENT"]
SERVICES = {
    "SALES_FINALIZED": "AmdocsOrderSunc",
    "PROVISIONING": "ProvisioningEngine",
    "BILLING_SENT": "BillingBridge",
}

def generate_order_stream(output_path:str , total_events: int=50):
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    current_time = datetime.now(timezone.utc)
    last_valid_line = None
    stats = {"healthy":0, "latency_spike":0, "null_skew": 0, "duplicate":0, "corrupt_json":0}
    
    with open(output_path, "w", encoding="utf-8") as output_file:
        for i in range(1, total_events + 1):
            current_time+=timedelta(seconds=random.randint(2,15))
            stage =  random.choice(STAGES)
            order_id = f"ORD-{1000 + random.randint(1, 20)}"
            customer_id = f"CUST-{random.randint(500,550)}"
            latency_ms = random.randint(80,450)
            status = "SUCCESS"
            error_obj = None
            
            roll = random.random()
            
            #1. Inject duplicate retry(5%)
            if roll<0.05 and last_valid_line is not None:
                output_file.write(last_valid_line + "\n")
                stats["duplicate"] += 1
                continue
            
            #2. Inject corrupt/truncated JSON (5%)
            elif roll<0.10:
                broken_line = f'{{"event_id": "EVT-{i:04d}", "order_id": "{order_id}", "status": "FAILED"'
                output_file.write(broken_line + "\n")
                stats["corrupt_json"]+=1
                continue
            
            #3. Inject Null/Skewed Customer Key (5%)
            elif roll < 0.15:
                customer_id=random.choice([None, "SYS_ERR"])
                status = "FAILED"
                error_obj = {"code": "ERR_NULL_ACCOUNT", "rteryable": False}
                stats["null_skew"]+=1
                
            #4. Inject SLA Latency spike (10%)
            elif roll < 0.25:
                latency_ms =  random.randint(3500,8000)
                status = random.choice(["SUCCESS", "FAILED"])
                if status == "FAILED":
                    error_obj = {"code": "ERR_DOWNSTREAM_TIMEOUT", "retryable": True}
                stats["latency_spike"]+=1
                
            #5. Healthy event (75%)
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
                "metrics": {"latency_ms": latency_ms},
            }
            
            json_line = json.dumps(payload)
            output_file.write(json_line + "\n")
            last_valid_line = json_line
    
    print(f"Generated {total_events} stream events -> {output_path}")
    print("Anamoly Injection Breakdown:", stats)
    
if __name__ == "__main__":
    generate_order_stream("data/raw_logs/order_stream_batch_01.jsonl", total_events=50)
