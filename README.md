# Real-Time Tweets Sentiment Analysis

A real-time streaming pipeline that ingests live tweets into **Apache Kafka**, runs sentiment analysis using **Apache Spark Structured Streaming** and **Spark NLP**, and publishes 1-minute tumbling-window sentiment counts back to Kafka for downstream visualization.

## Architecture

![Real-time tweets analysis architecture](https://user-images.githubusercontent.com/77440761/214138566-0b36a1ed-5949-4e31-a3c4-46854f82b16b.png)

## Project Structure

```text
.
├── streaming_v2.py              # Twitter/X API v2 filtered stream -> Kafka producer
├── spark_sentiment_consumer.py  # Spark Structured Streaming + Spark NLP sentiment aggregator
├── .env.example                 # Example environment variables
├── requirements.txt             # Python dependencies
└── LICENSE                      # Apache 2.0 License
```

## Prerequisites

- Python 3.8+
- Java 8 or 11 (required by Apache Spark)
- Apache Kafka running locally (default: `localhost:9092`) with topics `tweets` and `sentiments`
- Twitter/X API v2 Bearer Token
- Pretrained Spark NLP pipeline `analyze_sentimentdl_use_twitter_en` downloaded locally

## Quick Start

```bash
git clone https://github.com/AHMEDBEL529/real-time-tweets-analysis.git
cd real-time-tweets-analysis

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Edit .env with your BEARER_TOKEN and local model path, then export variables:
set -a && source .env && set +a
```

### 1. Start the Kafka Producer

```bash
python streaming_v2.py
```

### 2. Start the Spark Structured Streaming Consumer

```bash
python spark_sentiment_consumer.py
```

## Security Note

Never commit your `BEARER_TOKEN` or `.env` file to version control. Always pass credentials through environment variables.
