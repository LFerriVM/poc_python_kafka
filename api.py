from kafka import KafkaConsumer, KafkaProducer
from fastapi import FastAPI
from pydantic import BaseModel
from typing import Dict
import threading
import json
import random
import os
import time

app = FastAPI()

valores_globais=[]

topic='test_topic'

producer = KafkaProducer(
    bootstrap_servers='kafka:9092',
    api_version=(3, 8, 0),
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8')
)

consumer = KafkaConsumer(
    topic,
    api_version=(3, 8, 0),
    bootstrap_servers='kafka:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='test_consumer_group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

def kafka_consumer():
    for message in consumer:
        valores_globais.append(message.value)
        print(f"Received: {message.value}")
        time.sleep(2)
        print(f"sleep")
        time.sleep(2)

thread = threading.Thread(
        target=kafka_consumer
        )
thread.start()




@app.get('/')
def get_all():
    try:
        return json.dumps(valores_globais)
    except:
        return{"message":"fail"}


class ReqPayload(BaseModel):
    id:str
    prop1:str
    prop2:str
    dict1: Dict[str, str]

@app.post('/refine')
def post_refine(item: ReqPayload):
    producer.send(topic, key=item.id, value=item.model_dump(mode="json"))
    return {"itemId": str(random.randint(1,10000)), "status": "pending"}