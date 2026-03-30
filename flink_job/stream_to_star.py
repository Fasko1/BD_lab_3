import hashlib
import json
import os
from datetime import datetime

import psycopg2
from pyflink.common import Configuration, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import MapFunction


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "mock_data_topic")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "flink-star-group-v2")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "bigdata_lab3")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")


def parse_int(value):
    if value in (None, ""):
        return None
    return int(value)


def parse_float(value):
    if value in (None, ""):
        return None
    return float(value)


def parse_date(value):
    if value in (None, ""):
        return None
    return datetime.strptime(value, "%m/%d/%Y").date()


def date_key_from_date(value):
    if value is None:
        return None
    return int(value.strftime("%Y%m%d"))


def stable_hash_to_bigint(parts):
    raw = "||".join("" if p is None else str(p).strip() for p in parts)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return int(digest[:15], 16)


def month_name_en(value):
    return value.strftime("%B") if value is not None else None


def normalize_event(raw_json: str):
    data = json.loads(raw_json)

    sale_date = parse_date(data.get("sale_date"))
    product_release_date = parse_date(data.get("product_release_date"))
    product_expiry_date = parse_date(data.get("product_expiry_date"))

    customer_key = parse_int(data.get("sale_customer_id"))
    seller_key = parse_int(data.get("sale_seller_id"))
    product_key = parse_int(data.get("sale_product_id"))
    date_key = date_key_from_date(sale_date)

    store_key = stable_hash_to_bigint([
        data.get("store_name"),
        data.get("store_location"),
        data.get("store_city"),
        data.get("store_state"),
        data.get("store_country"),
        data.get("store_phone"),
        data.get("store_email"),
    ])

    supplier_key = stable_hash_to_bigint([
        data.get("supplier_name"),
        data.get("supplier_contact"),
        data.get("supplier_email"),
        data.get("supplier_phone"),
        data.get("supplier_address"),
        data.get("supplier_city"),
        data.get("supplier_country"),
    ])

    return {
        "source_sale_id": parse_int(data.get("id")),
        "sale_date": sale_date,
        "date_key": date_key,
        "customer_key": customer_key,
        "seller_key": seller_key,
        "product_key": product_key,
        "store_key": store_key,
        "supplier_key": supplier_key,
        "sale_quantity": parse_int(data.get("sale_quantity")),
        "sale_total_price": parse_float(data.get("sale_total_price")),

        "sale_customer_id": parse_int(data.get("sale_customer_id")),
        "customer_first_name": data.get("customer_first_name"),
        "customer_last_name": data.get("customer_last_name"),
        "customer_age": parse_int(data.get("customer_age")),
        "customer_email": data.get("customer_email"),
        "customer_country": data.get("customer_country"),
        "customer_postal_code": data.get("customer_postal_code"),
        "customer_pet_type": data.get("customer_pet_type"),
        "customer_pet_name": data.get("customer_pet_name"),
        "customer_pet_breed": data.get("customer_pet_breed"),

        "sale_seller_id": parse_int(data.get("sale_seller_id")),
        "seller_first_name": data.get("seller_first_name"),
        "seller_last_name": data.get("seller_last_name"),
        "seller_email": data.get("seller_email"),
        "seller_country": data.get("seller_country"),
        "seller_postal_code": data.get("seller_postal_code"),

        "sale_product_id": parse_int(data.get("sale_product_id")),
        "product_name": data.get("product_name"),
        "product_category": data.get("product_category"),
        "product_price": parse_float(data.get("product_price")),
        "product_quantity": parse_int(data.get("product_quantity")),
        "pet_category": data.get("pet_category"),
        "product_weight": parse_float(data.get("product_weight")),
        "product_color": data.get("product_color"),
        "product_size": data.get("product_size"),
        "product_brand": data.get("product_brand"),
        "product_material": data.get("product_material"),
        "product_description": data.get("product_description"),
        "product_rating": parse_float(data.get("product_rating")),
        "product_reviews": parse_int(data.get("product_reviews")),
        "product_release_date": product_release_date,
        "product_expiry_date": product_expiry_date,

        "store_name": data.get("store_name"),
        "store_location": data.get("store_location"),
        "store_city": data.get("store_city"),
        "store_state": data.get("store_state"),
        "store_country": data.get("store_country"),
        "store_phone": data.get("store_phone"),
        "store_email": data.get("store_email"),

        "supplier_name": data.get("supplier_name"),
        "supplier_contact": data.get("supplier_contact"),
        "supplier_email": data.get("supplier_email"),
        "supplier_phone": data.get("supplier_phone"),
        "supplier_address": data.get("supplier_address"),
        "supplier_city": data.get("supplier_city"),
        "supplier_country": data.get("supplier_country"),

        "day_num": sale_date.day if sale_date else None,
        "month_num": sale_date.month if sale_date else None,
        "month_name": month_name_en(sale_date) if sale_date else None,
        "quarter_num": ((sale_date.month - 1) // 3 + 1) if sale_date else None,
        "year_num": sale_date.year if sale_date else None,
    }


class PostgresStarWriter(MapFunction):
    def __init__(self):
        self.conn = None
        self.cur = None

    def ensure_connection(self):
        if self.conn is None or self.cur is None:
            self.conn = psycopg2.connect(
                host=POSTGRES_HOST,
                port=POSTGRES_PORT,
                dbname=POSTGRES_DB,
                user=POSTGRES_USER,
                password=POSTGRES_PASSWORD,
            )
            self.conn.autocommit = False
            self.cur = self.conn.cursor()
            print("PostgreSQL connection opened")

    def map(self, raw_value):
        self.ensure_connection()
        e = normalize_event(raw_value)

        print(f"PROCESSING sale_id={e['source_sale_id']}")

        self.cur.execute(
            """
            INSERT INTO dim_customers (
                customer_key, sale_customer_id, customer_first_name, customer_last_name,
                customer_age, customer_email, customer_country, customer_postal_code,
                customer_pet_type, customer_pet_name, customer_pet_breed
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (customer_key) DO UPDATE SET
                sale_customer_id = EXCLUDED.sale_customer_id,
                customer_first_name = EXCLUDED.customer_first_name,
                customer_last_name = EXCLUDED.customer_last_name,
                customer_age = EXCLUDED.customer_age,
                customer_email = EXCLUDED.customer_email,
                customer_country = EXCLUDED.customer_country,
                customer_postal_code = EXCLUDED.customer_postal_code,
                customer_pet_type = EXCLUDED.customer_pet_type,
                customer_pet_name = EXCLUDED.customer_pet_name,
                customer_pet_breed = EXCLUDED.customer_pet_breed
            """,
            (
                e["customer_key"], e["sale_customer_id"], e["customer_first_name"], e["customer_last_name"],
                e["customer_age"], e["customer_email"], e["customer_country"], e["customer_postal_code"],
                e["customer_pet_type"], e["customer_pet_name"], e["customer_pet_breed"]
            )
        )

        self.cur.execute(
            """
            INSERT INTO dim_sellers (
                seller_key, sale_seller_id, seller_first_name, seller_last_name,
                seller_email, seller_country, seller_postal_code
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (seller_key) DO UPDATE SET
                sale_seller_id = EXCLUDED.sale_seller_id,
                seller_first_name = EXCLUDED.seller_first_name,
                seller_last_name = EXCLUDED.seller_last_name,
                seller_email = EXCLUDED.seller_email,
                seller_country = EXCLUDED.seller_country,
                seller_postal_code = EXCLUDED.seller_postal_code
            """,
            (
                e["seller_key"], e["sale_seller_id"], e["seller_first_name"], e["seller_last_name"],
                e["seller_email"], e["seller_country"], e["seller_postal_code"]
            )
        )

        self.cur.execute(
            """
            INSERT INTO dim_products (
                product_key, sale_product_id, product_name, product_category, product_price,
                product_quantity, pet_category, product_weight, product_color, product_size,
                product_brand, product_material, product_description, product_rating,
                product_reviews, product_release_date, product_expiry_date
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (product_key) DO UPDATE SET
                sale_product_id = EXCLUDED.sale_product_id,
                product_name = EXCLUDED.product_name,
                product_category = EXCLUDED.product_category,
                product_price = EXCLUDED.product_price,
                product_quantity = EXCLUDED.product_quantity,
                pet_category = EXCLUDED.pet_category,
                product_weight = EXCLUDED.product_weight,
                product_color = EXCLUDED.product_color,
                product_size = EXCLUDED.product_size,
                product_brand = EXCLUDED.product_brand,
                product_material = EXCLUDED.product_material,
                product_description = EXCLUDED.product_description,
                product_rating = EXCLUDED.product_rating,
                product_reviews = EXCLUDED.product_reviews,
                product_release_date = EXCLUDED.product_release_date,
                product_expiry_date = EXCLUDED.product_expiry_date
            """,
            (
                e["product_key"], e["sale_product_id"], e["product_name"], e["product_category"], e["product_price"],
                e["product_quantity"], e["pet_category"], e["product_weight"], e["product_color"], e["product_size"],
                e["product_brand"], e["product_material"], e["product_description"], e["product_rating"],
                e["product_reviews"], e["product_release_date"], e["product_expiry_date"]
            )
        )

        self.cur.execute(
            """
            INSERT INTO dim_stores (
                store_key, store_name, store_location, store_city, store_state,
                store_country, store_phone, store_email
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (store_key) DO UPDATE SET
                store_name = EXCLUDED.store_name,
                store_location = EXCLUDED.store_location,
                store_city = EXCLUDED.store_city,
                store_state = EXCLUDED.store_state,
                store_country = EXCLUDED.store_country,
                store_phone = EXCLUDED.store_phone,
                store_email = EXCLUDED.store_email
            """,
            (
                e["store_key"], e["store_name"], e["store_location"], e["store_city"], e["store_state"],
                e["store_country"], e["store_phone"], e["store_email"]
            )
        )

        self.cur.execute(
            """
            INSERT INTO dim_suppliers (
                supplier_key, supplier_name, supplier_contact, supplier_email,
                supplier_phone, supplier_address, supplier_city, supplier_country
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (supplier_key) DO UPDATE SET
                supplier_name = EXCLUDED.supplier_name,
                supplier_contact = EXCLUDED.supplier_contact,
                supplier_email = EXCLUDED.supplier_email,
                supplier_phone = EXCLUDED.supplier_phone,
                supplier_address = EXCLUDED.supplier_address,
                supplier_city = EXCLUDED.supplier_city,
                supplier_country = EXCLUDED.supplier_country
            """,
            (
                e["supplier_key"], e["supplier_name"], e["supplier_contact"], e["supplier_email"],
                e["supplier_phone"], e["supplier_address"], e["supplier_city"], e["supplier_country"]
            )
        )

        self.cur.execute(
            """
            INSERT INTO dim_dates (
                date_key, full_date, day_num, month_num, month_name, quarter_num, year_num
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (date_key) DO UPDATE SET
                full_date = EXCLUDED.full_date,
                day_num = EXCLUDED.day_num,
                month_num = EXCLUDED.month_num,
                month_name = EXCLUDED.month_name,
                quarter_num = EXCLUDED.quarter_num,
                year_num = EXCLUDED.year_num
            """,
            (
                e["date_key"], e["sale_date"], e["day_num"], e["month_num"],
                e["month_name"], e["quarter_num"], e["year_num"]
            )
        )

        self.cur.execute(
            """
            INSERT INTO fact_sales (
                source_sale_id, date_key, customer_key, seller_key, product_key,
                store_key, supplier_key, sale_quantity, sale_total_price
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_sale_id) DO UPDATE SET
                date_key = EXCLUDED.date_key,
                customer_key = EXCLUDED.customer_key,
                seller_key = EXCLUDED.seller_key,
                product_key = EXCLUDED.product_key,
                store_key = EXCLUDED.store_key,
                supplier_key = EXCLUDED.supplier_key,
                sale_quantity = EXCLUDED.sale_quantity,
                sale_total_price = EXCLUDED.sale_total_price
            """,
            (
                e["source_sale_id"], e["date_key"], e["customer_key"], e["seller_key"], e["product_key"],
                e["store_key"], e["supplier_key"], e["sale_quantity"], e["sale_total_price"]
            )
        )

        self.conn.commit()
        print(f"WRITTEN sale_id={e['source_sale_id']}")
        return str(e["source_sale_id"])


def build_env():
    config = Configuration()
    config.set_string("parallelism.default", "1")
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.enable_checkpointing(10000)
    return env


def build_kafka_source():
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def main():
    env = build_env()
    kafka_source = build_kafka_source()

    stream = env.from_source(
        source=kafka_source,
        watermark_strategy=WatermarkStrategy.no_watermarks(),
        source_name="kafka-mock-data-source"
    )

    written_stream = stream.map(
        PostgresStarWriter(),
        output_type=Types.STRING()
    )

    written_stream.print()

    env.execute("flink-streaming-kafka-to-postgres-star")


if __name__ == "__main__":
    main()