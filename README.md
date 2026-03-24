# 📈 StockPulse - Real-time Stock Market Analytics

![Angular](https://img.shields.io/badge/Angular-16-red)
![FastAPI](https://img.shields.io/badge/FastAPI-0.100-green)
![Apache Kafka](https://img.shields.io/badge/Kafka-Confluent%20Cloud-blue)
![License](https://img.shields.io/badge/License-MIT-yellow)

## 🚀 Live Dashboard
Real-time stock monitoring with 1-minute window analytics powered by Kafka and Flink SQL.

![Dashboard Screenshot](dashboard.png)

## 📊 Overview

**StockPulse** is an enterprise-grade real-time stock market analytics platform that demonstrates stream processing using **Apache Kafka**, **Flink SQL**, and modern web technologies. It provides live stock prices and calculates 1-minute window analytics including average price, price range, and tick count for multiple stocks.

### ✨ Key Features

- **⚡ Real-time Stock Updates**: Live price streaming with color-coded changes (green ↑ / red ↓)
- **📊 1-Minute Window Analytics**: Average price, min/max range, and tick count per stock
- **🔌 WebSocket Broadcasting**: Sub-second latency updates from backend to frontend
- **✅ Schema Validation**: Avro schemas with Confluent Schema Registry
- **🛡️ Fault-tolerant**: No data loss with Kafka message persistence
- **📈 Scalable Architecture**: Handle thousands of stocks and concurrent users
- **🎨 Modern UI**: Clean, responsive Angular dashboard with real-time updates

## 🏗️ Architecture

┌─────────────┐ ┌──────────────┐ ┌─────────────┐ ┌──────────┐ ┌─────────┐
│ Stock │────▶│ Kafka │────▶│ Flink │────▶│ FastAPI │────▶│ Angular │
│ Generator │ │ Topics │ │ SQL │ │ Backend │ │ UI │
└─────────────┘ └──────────────┘ └─────────────┘ └──────────┘ └─────────┘
│ │ │
▼ ▼ ▼
┌─────────────────┐ ┌─────────────┐ ┌─────────────┐
│ Schema Registry │ │ 1-Minute │ │ WebSocket │
│ (Validation) │ │ Windows │ │ Broadcast │
└─────────────────┘ └─────────────┘ └─────────────┘


## 🛠️ Technology Stack

| Layer | Technology | Purpose |
|-------|------------|---------|
| **Frontend** | Angular 16 | Interactive real-time dashboard |
| **Backend** | FastAPI, WebSocket | API endpoints & real-time streaming |
| **Stream Processing** | Apache Kafka, Flink SQL | Data streaming & windowed analytics |
| **Schema Management** | Confluent Schema Registry | Data validation and compatibility |
| **Language** | TypeScript, Python | Modern type-safe development |

## 📋 Prerequisites

- **Node.js** 18+ and npm
- **Python** 3.9+
- **Confluent Cloud** account ([free tier available](https://confluent.cloud/signup))

## 🚀 Quick Start

### 1. Clone the Repository
```bash
git clone https://github.com/rutikpawar/StockPulse.git
cd StockPulse


### 2. Set Up Confluent Cloud
Create a free account at Confluent Cloud

Create a Kafka cluster (basic/free tier)

Create API keys with permissions:

stock-ticks topic: Write permission

stock-analytics topic: Read permission

Enable Schema Registry and get API credentials


### 3. Configure Environment Variables

# Copy the example environment file
cp .env.example .env

# Edit .env with your Confluent Cloud credentials
# You'll need:
# - BOOTSTRAP_SERVERS
# - API_KEY and API_SECRET
# - SCHEMA_REGISTRY_URL and credentials

### 4. Run the Backend

cd backend

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Start the FastAPI server
uvicorn main:app --reload --host 0.0.0.0 --port 8000

The backend will be available at:

API: http://localhost:8000

WebSocket: ws://localhost:8000/ws

### 5. Run the Frontend
cd frontend/stockpulse-ui

# Install dependencies
npm install

# Start Angular development server
ng serve


🔄 Data Flow Explained
Data Generation: Mock stock tickers generate price updates for AAPL, GOOGL, MSFT, TSLA, AMZN

Kafka Ingestion: Data sent to stock-ticks topic with schema validation

Flink Processing: 1-minute tumbling window calculates per-stock analytics:

Average price

Minimum price

Maximum price

Total tick count

Analytics Storage: Results stored in stock-analytics topic

Backend Consumption: FastAPI consumes both topics and maintains latest state

WebSocket Broadcast: Real-time updates pushed to all connected Angular clients

UI Display: Dashboard updates instantly with color-coded changes

📊 Dashboard Features
Stock Cards Display:
Stock Symbol & Company Name

Current Price with percentage change (green ↑ / red ↓)

Volume (formatted with K/M suffixes)

Last Trade Timestamp

1-Minute Analytics:

Average Price

Price Range (Min - Max)

Tick Count

Window Time Range

Real-time Updates:
Prices update automatically when new ticks arrive

Analytics refresh every minute with new window data

Status indicator shows connection state

🎯 Sample Stock Data
The dashboard displays these stocks:

AAPL - Apple Inc.

GOOGL - Alphabet Inc.

MSFT - Microsoft Corp.

TSLA - Tesla Inc.

AMZN - Amazon.com Inc.

📁 Project Structure

StockPulse/
├── backend/                 # FastAPI backend
│   ├── main.py             # FastAPI app & WebSocket endpoint
│   ├── consumer.py         # Kafka consumer logic
│   ├── models.py           # Pydantic data models
│   └── requirements.txt    # Python dependencies
├── frontend/               # Angular frontend
│   └── stockpulse-ui/      # Angular project
│       ├── src/
│       │   ├── app/
│       │   │   ├── dashboard/     # Dashboard component
│       │   │   ├── services/      # Stock service (WebSocket)
│       │   │   └── app.component.ts
│       │   └── index.html
│       ├── angular.json
│       └── package.json
├── .env.example            # Environment variables template
├── .gitignore             # Git ignore file
└── README.md              # This file

👤 Author
Rutik Pawar

GitHub: @rutikpawar

Project Link: https://github.com/rutikpawar/StockPulse

