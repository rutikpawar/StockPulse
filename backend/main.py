import asyncio
import json
import yaml
import struct
from typing import Dict, Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from confluent_kafka import Consumer, KafkaError
import threading

# Load config
with open("config.yaml", "r") as f:
    config = yaml.safe_load(f)

# Kafka consumer configuration
kafka_config = {
    "bootstrap.servers": config["kafka"]["bootstrap_servers"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "PLAIN",
    "sasl.username": config["kafka"]["api_key"],
    "sasl.password": config["kafka"]["api_secret"],
    "group.id": config["kafka"]["consumer_group"],
    "auto.offset.reset": "latest",
    "enable.auto.commit": True,
}

# Topics
STOCK_TICKS_TOPIC = config["kafka"]["topics"]["stock_ticks"]
STOCK_ANALYTICS_TOPIC = config["kafka"]["topics"]["stock_analytics"]

# FastAPI app
app = FastAPI(title="StockPulse API")

# Enable CORS for Angular
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:4200", "http://localhost:50312"],  # Add Angular's port
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Store latest data for each stock
latest_ticks: Dict[str, Dict] = {}
latest_analytics: Dict[str, Dict] = {}

# WebSocket connection manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: Dict[str, Any]):
        """Send message to all connected clients"""
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except:
                pass

manager = ConnectionManager()

def decode_message(value_bytes):
    """
    Decode messages that may have Avro headers + JSON content
    Format: [magic byte (1)] + [schema ID (4)] + [JSON data]
    """
    if not value_bytes:
        return None
    
    try:
        # Check if it's the hybrid format (starts with magic byte 0x00)
        if value_bytes[0] == 0x00 and len(value_bytes) > 5:
            # Skip first 5 bytes (magic + schema ID)
            json_bytes = value_bytes[5:]
            return json.loads(json_bytes.decode('utf-8'))
        else:
            # Try as plain JSON
            return json.loads(value_bytes.decode('utf-8'))
    except Exception as e:
        print(f"Failed to decode: {e}")
        return None

# Kafka consumer thread for stock ticks (plain JSON)
def consume_ticks():
    consumer = Consumer(kafka_config)
    consumer.subscribe([STOCK_TICKS_TOPIC])
    
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Error: {msg.error()}")
                continue
        
        try:
            data = decode_message(msg.value())
            if data and 'symbol' in data:
                symbol = data['symbol']
                latest_ticks[symbol] = data
                
                asyncio.run(manager.broadcast({
                    "type": "tick",
                    "data": data
                }))
                
        except Exception as e:
            print(f"Error processing tick: {e}")
    
    consumer.close()

# Kafka consumer thread for analytics (hybrid Avro+JSON)
# def consume_analytics():
#     consumer = Consumer(kafka_config)
#     consumer.subscribe([STOCK_ANALYTICS_TOPIC])
    
#     while True:
#         msg = consumer.poll(1.0)
#         if msg is None:
#             continue
#         if msg.error():
#             if msg.error().code() == KafkaError._PARTITION_EOF:
#                 continue
#             else:
#                 print(f"Error: {msg.error()}")
#                 continue
        
#         try:
#             data = decode_message(msg.value())
#             if data and 'symbol' in data:
#                 symbol = data['symbol']
#                 latest_analytics[symbol] = data
                
#                 asyncio.run(manager.broadcast({
#                     "type": "analytics",
#                     "data": data
#                 }))
#                 print(f"✅ Analytics received for {symbol}: {data}")
                
#         except Exception as e:
#             print(f"Error processing analytics: {e}")
    
#     consumer.close()

def consume_analytics():
    consumer = Consumer(kafka_config)
    consumer.subscribe([STOCK_ANALYTICS_TOPIC])
    print(f"📡 Subscribed to topic: {STOCK_ANALYTICS_TOPIC}")
    
    # Print available partitions to confirm subscription
    metadata = consumer.list_topics()
    if STOCK_ANALYTICS_TOPIC in metadata.topics:
        partitions = metadata.topics[STOCK_ANALYTICS_TOPIC].partitions
        print(f"✅ Topic {STOCK_ANALYTICS_TOPIC} has {len(partitions)} partition(s)")
    else:
        print(f"❌ Topic {STOCK_ANALYTICS_TOPIC} not found!")
    
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                print(f"Reached end of partition {msg.partition()}")
                continue
            else:
                print(f"Error: {msg.error()}")
                continue
        
        print(f"📨 Received message from {msg.topic()} partition {msg.partition()} offset {msg.offset()}")
        print(f"   Raw bytes (first 50): {msg.value()[:50] if msg.value() else 'None'}")
        
        try:
            data = decode_message(msg.value())
            print(f"   Decoded data: {data}")
            
            if data and 'symbol' in data:
                symbol = data['symbol']
                latest_analytics[symbol] = data
                
                asyncio.run(manager.broadcast({
                    "type": "analytics",
                    "data": data
                }))
                print(f"✅ Analytics stored for {symbol}")
            else:
                print(f"   ⚠️ No symbol field in data: {data}")
                
        except Exception as e:
            print(f"❌ Error processing analytics: {e}")
            import traceback
            traceback.print_exc()
    
    consumer.close()


# Start Kafka consumers in background threads
@app.on_event("startup")
async def startup_event():
    print("Starting StockPulse backend...")
    
    # Start consumer threads
    tick_thread = threading.Thread(target=consume_ticks, daemon=True)
    analytics_thread = threading.Thread(target=consume_analytics, daemon=True)
    
    tick_thread.start()
    analytics_thread.start()
    
    print("Kafka consumers started")
    print(f"Listening to topics: {STOCK_TICKS_TOPIC}, {STOCK_ANALYTICS_TOPIC}")

# WebSocket endpoint
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    
    # Send current state immediately
    await websocket.send_json({
        "type": "init",
        "ticks": latest_ticks,
        "analytics": latest_analytics
    })
    
    try:
        while True:
            # Keep connection alive
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

# REST endpoints
@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "ticks_count": len(latest_ticks),
        "analytics_count": len(latest_analytics),
        "active_connections": len(manager.active_connections)
    }

@app.get("/stocks")
async def get_stocks():
    return {
        "ticks": latest_ticks,
        "analytics": latest_analytics
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)