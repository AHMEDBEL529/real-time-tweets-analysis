import json
import os
import requests
from kafka import KafkaProducer

BEARER_TOKEN = os.getenv("BEARER_TOKEN")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "tweets")
STREAM_RULE = os.getenv(
    "STREAM_RULE", "(covid OR covid19 OR covid-19) -is:retweet lang:en"
)
STREAM_RULE_TAG = os.getenv("STREAM_RULE_TAG", "covid")

STREAM_RULES_URL = "https://api.twitter.com/2/tweets/search/stream/rules"
STREAM_URL = (
    "https://api.twitter.com/2/tweets/search/stream"
    "?tweet.fields=created_at&expansions=geo.place_id"
    "&place.fields=country,country_code,full_name,geo,id,name,place_type"
)


def bearer_oauth(request):
    """Attach Twitter/X API v2 Bearer Token authentication headers."""
    if not BEARER_TOKEN:
        raise RuntimeError(
            "BEARER_TOKEN environment variable is not set. "
            "Export BEARER_TOKEN='<your_token>' before running this script."
        )
    request.headers["Authorization"] = f"Bearer {BEARER_TOKEN}"
    request.headers["User-Agent"] = "v2FilteredStreamPython"
    return request


def get_rules():
    response = requests.get(STREAM_RULES_URL, auth=bearer_oauth, timeout=30)
    if response.status_code != 200:
        raise RuntimeError(
            f"Cannot get rules (HTTP {response.status_code}): {response.text}"
        )
    return response.json()


def delete_all_rules(rules):
    if not rules or "data" not in rules:
        return None

    ids = [rule["id"] for rule in rules["data"]]
    response = requests.post(
        STREAM_RULES_URL,
        auth=bearer_oauth,
        json={"delete": {"ids": ids}},
        timeout=30,
    )
    if response.status_code != 200:
        raise RuntimeError(
            f"Cannot delete rules (HTTP {response.status_code}): {response.text}"
        )
    return response.json()


def set_rules():
    payload = {"add": [{"value": STREAM_RULE, "tag": STREAM_RULE_TAG}]}
    response = requests.post(
        STREAM_RULES_URL,
        auth=bearer_oauth,
        json=payload,
        timeout=30,
    )
    if response.status_code != 201:
        raise RuntimeError(
            f"Cannot add rules (HTTP {response.status_code}): {response.text}"
        )
    return response.json()


def get_stream(producer: KafkaProducer):
    response = requests.get(STREAM_URL, auth=bearer_oauth, stream=True, timeout=60)
    if response.status_code != 200:
        raise RuntimeError(
            f"Cannot get stream (HTTP {response.status_code}): {response.text}"
        )
    for response_line in response.iter_lines():
        if response_line:
            json_response = json.loads(response_line)
            data = json_response.get("data")
            if not data:
                continue
            message = {"text": data["text"], "created_at": data["created_at"]}
            producer.send(KAFKA_TOPIC, json.dumps(message).encode("utf-8"))
            print("Published message:", message)


def main():
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    print(f"Kafka producer connected to {KAFKA_BOOTSTRAP_SERVERS} (topic={KAFKA_TOPIC})")
    rules = get_rules()
    delete_all_rules(rules)
    set_rules()
    get_stream(producer)


if __name__ == "__main__":
    main()
