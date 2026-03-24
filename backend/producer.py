import time
import random
import json
import yaml
from datetime import datetime
from confluent_kafka import Producer

# ── Load config ──────────────────────────────────────────────
with open("config.yaml", "r") as f:
    config = yaml.safe_load(f)

kafka_config = {
    "bootstrap.servers": config["kafka"]["bootstrap_servers"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanism":    "PLAIN",
    "sasl.username":     config["kafka"]["api_key"],
    "sasl.password":     config["kafka"]["api_secret"],
}

TOPIC = config["kafka"]["topics"]["stock_ticks"]

# ── Stocks we'll simulate ─────────────────────────────────────
STOCKS = {
    "AAPL":  150.0,
    "GOOGL": 2800.0,
    "TSLA":  700.0,
    "MSFT":  300.0,
    "AMZN":  3400.0,
}

# ── Delivery confirmation callback ───────────────────────────
def delivery_report(err, msg):
    if err:
        print(f"[ERROR] Message delivery failed: {err}")
    else:
        print(f"[OK] Delivered → topic: {msg.topic()} | "
              f"partition: {msg.partition()} | "
              f"offset: {msg.offset()}")

# ── Price simulator ───────────────────────────────────────────
def simulate_price(symbol, current_price):
    """
    Randomly moves the price up or down by up to 2%.
    This mimics real market fluctuation.
    """
    change_percent = random.uniform(-0.02, 0.02)   # -2% to +2%
    new_price = round(current_price * (1 + change_percent), 2)
    return new_price

# ── Main loop ─────────────────────────────────────────────────
def main():
    producer = Producer(kafka_config)
    print("Producer started. Sending stock ticks to Confluent Cloud...")
    print(f"Topic: {TOPIC}")
    print("-" * 50)

    while True:
        for symbol, current_price in STOCKS.items():

            # Generate new price
            new_price = simulate_price(symbol, current_price)
            STOCKS[symbol] = new_price  # update for next iteration

            # Calculate % change from base price
            change_pct = round(
                ((new_price - current_price) / current_price) * 100, 4
            )

            # Build the message payload
            message = {
                "symbol":     symbol,
                "price":      new_price,
                "change_pct": change_pct,
                "volume":     random.randint(1000, 50000),
                "timestamp":  datetime.utcnow().isoformat(),
            }

            # Send to Kafka
            producer.produce(
                topic     = TOPIC,
                key       = symbol,                        # stock symbol as key
                value     = json.dumps(message),           # message as JSON string
                on_delivery = delivery_report
            )

        # Flush ensures messages are actually sent
        producer.poll(0)
        time.sleep(1)   # wait 1 second before next tick

if __name__ == "__main__":
    main()
