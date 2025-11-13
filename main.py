# app.py
import asyncio, os, json
from datetime import datetime

from fastapi import FastAPI
from aiokafka import AIOKafkaConsumer
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker, declarative_base
from sqlalchemy import Column, String, JSON, DateTime, func, Integer


DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_NAME = os.getenv("DB_NAME", "postgres")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "messages")
DATABASE_URL = f"postgresql+asyncpg://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:5432/{DB_NAME}"

Base = declarative_base()
engine = create_async_engine(DATABASE_URL, echo=False)
AsyncSessionLocal = sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)

class MessageHistory(Base):
    __tablename__ = "history"
    id = Column(Integer, primary_key=True, autoincrement=True)  # автоинкремент
    key = Column(String, nullable=True)
    value = Column(JSON)
    timestamp = Column(DateTime(timezone=True), server_default=func.now())

class MessageLatest(Base):
    __tablename__ = "latest"
    key = Column(String, primary_key=True)
    value = Column(JSON)
    timestamp = Column(DateTime(timezone=True), server_default=func.now())

app = FastAPI()

async def process_message(msg):
    try:
        data = json.loads(msg.value)
    except json.JSONDecodeError:
        print(f"Invalid JSON received for key {msg.key}")
        return
    key = msg.key.decode() if msg.key else None
    async with AsyncSessionLocal() as session:
        session.add(MessageHistory(key=key, value=data))
        latest = await session.get(MessageLatest, key)
        if latest:
            latest.value = data
            latest.timestamp = datetime.utcnow()
        else:
            session.add(MessageLatest(key=key, value=data))

        await session.commit()

async def consume():
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="fastapi-group",
        auto_offset_reset="earliest"
    )
    await consumer.start()
    try:
        async for msg in consumer:
            await process_message(msg)
    finally:
        await consumer.stop()

@app.on_event("startup")
async def startup_event():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    asyncio.create_task(consume())

@app.get("/")
async def root():
    return {"status": "Kafka consumer is running"}
