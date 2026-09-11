from flask import Flask, request
import os
import json
import re
import requests
import logging
import hashlib
from google.cloud import storage, bigquery

print("Starting Flask app...")

app = Flask(__name__)

# Variabili ambiente
APIFY_TOKEN = os.environ.get("APIFY_TOKEN")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET")
BUCKET_NAME = os.environ.get("BUCKET_NAME")
BQ_DATASET = os.environ.get("BQ_DATASET")
DEFAULT_BRAND = os.environ.get("DEFAULT_BRAND", "Eataly")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def find_first_dataset_id(obj, path="root"):
    """Cerca ricorsivamente la prima chiave che contiene 'datasetId'."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if "datasetid" in k.lower() and isinstance(v, str):
                return v.strip(), path + "." + k
            found = find_first_dataset_id(v, path + "." + k)
            if found:
                return found
    elif isinstance(obj, list):
        for i, item in enumerate(obj):
            found = find_first_dataset_id(item, path + f"[{i}]")
            if found:
                return found
    return None


def safe_int(val):
    try:
        return int(val) if val is not None else None
    except ValueError:
        return None


def safe_float(val):
    try:
        return float(val) if val is not None else None
    except (ValueError, TypeError):
        return None


def generate_id_from_tripadvisor(rec):
    base_str = f"{rec.get('datePublished')}_{rec.get('authorName')}_{rec.get('reviewBody')}"
    return hashlib.md5(base_str.encode('utf-8')).hexdigest()


def map_sentiment(rating, sentiment):
    """Se sentiment è null, lo calcola dal rating."""
    if sentiment:
        return sentiment
    if rating in (1, 2):
        return "Negativo"
    elif rating == 3:
        return "Neutro"
    elif rating in (4, 5):
        return "Positivo"
    return None


def normalize_to_timestamp(date_str):
    """
    Converte una stringa data in formato timestamp compatibile con BigQuery.
    Se la stringa è solo una data (YYYY-MM-DD), aggiunge T00:00:00.
    Se è già un timestamp completo, la restituisce invariata.
    """
    if not date_str or not isinstance(date_str, str):
        return date_str
    date_str = date_str.strip()
    # Formato puro YYYY-MM-DD (esattamente 10 caratteri)
    if len(date_str) == 10 and date_str[4] == "-" and date_str[7] == "-":
        return f"{date_str}T00:00:00"
    return date_str


# Normalizzazione Città
CITY_MAPPING = {
    # Florence
    "firenze": "Florence",
    "florence": "Florence",
    # Genoa
    "genova": "Genoa",
    "genoa": "Genoa",
    # London
    "londra": "London",
    "london": "London",
    # Milan
    "milano": "Milan",
    "milan": "Milan",
    # Monticello d'Alba
    "alba": "Monticello d'Alba",
    "monticello": "Monticello d'Alba",
    "monticello d'alba": "Monticello d'Alba",
    "monticello d’alba": "Monticello d'Alba",
    # Munich
    "monaco": "Munich",
    "monaco di baviera": "Munich",
    "munich": "Munich",
    "münchen": "Munich",
    "muenchen": "Munich",
    # Paris
    "parigi": "Paris",
    "paris": "Paris",
    # Rome
    "roma": "Rome",
    "rome": "Rome",
    # Stockholm
    "stoccolma": "Stockholm",
    "stockholm": "Stockholm",
    # Turin
    "torino": "Turin",
    "turin": "Turin",
    # Invariati
    "bologna": "Bologna",
    "piacenza": "Piacenza",
    "pinerolo": "Pinerolo",
    "trieste": "Trieste",
    "verona": "Verona",
}


def normalize_city(raw_city, title=None):
    """
    Normalizza il nome della città secondo lo standard ufficiale internazionale.
    Se raw_city non è mappato o è assente, tenta la deduzione dal titolo del locale.
    """
    if raw_city and isinstance(raw_city, str):
        clean_key = raw_city.strip().lower()
        if clean_key in CITY_MAPPING:
            return CITY_MAPPING[clean_key]
        for k, standard_name in CITY_MAPPING.items():
            if k in clean_key:
                return standard_name

    # Fallback dal titolo del locale (es. "Eataly Milano Smeraldo")
    if title and isinstance(title, str):
        title_lower = title.strip().lower()
        for k, standard_name in CITY_MAPPING.items():
            if re.search(r'\b' + re.escape(k) + r'\b', title_lower):
                return standard_name

    if raw_city and isinstance(raw_city, str):
        return raw_city.strip().title()

    return raw_city


# Funzioni di mapping per canale
def map_record_gmb(rec, brand=DEFAULT_BRAND):
    rating = safe_int(rec.get("stars"))
    sentiment = rec.get("sentiment") or None
    location_obj = rec.get("location") or {}
    raw_title = rec.get("title")
    raw_city = rec.get("city")
    return {
        "source": "gmb",
        "review_id": str(rec.get("reviewId") or "").strip(),
        "date": rec.get("publishedAtDate"),
        "title": raw_title,
        "city": normalize_city(raw_city, title=raw_title),
        "rating": rating,
        "text": rec.get("text"),
        "username": rec.get("name"),
        "sentiment_": map_sentiment(rating, sentiment),
        "address": rec.get("address"),
        "latitudine": safe_float(location_obj.get("lat")),
        "longitudine": safe_float(location_obj.get("lng")),
        "brands": brand,
    }


def normalize_thefork_rating(val):
    """
    Normalizza il rating di TheFork (scala 1-10) nella scala a stelle 1-5 di BigQuery:
    - 1-2 / 10 -> 1 stella
    - 3-4 / 10 -> 2 stelle
    - 5-6 / 10 -> 3 stelle
    - 7-8 / 10 -> 4 stelle
    - 9-10 / 10 -> 5 stelle
    """
    if val is None:
        return None
    try:
        v = float(val)
        normalized = int(round(v / 2.0))
        return max(1, min(5, normalized))
    except (ValueError, TypeError):
        return None


def map_record_tripadvisor(rec, brand=DEFAULT_BRAND):
    rating = safe_int(rec.get("rating"))
    sentiment = rec.get("sentiment") or None
    raw_date = rec.get("publishedDate")
    place_info = rec.get("placeInfo") or {}
    raw_title = place_info.get("name")
    raw_city = (place_info.get("addressObj") or {}).get("city")
    return {
        "source": "tripadvisor",
        "review_id": str(rec.get("id") or "").strip(),
        "date": normalize_to_timestamp(raw_date),  # ← converte "YYYY-MM-DD" → "YYYY-MM-DDT00:00:00"
        "title": raw_title,
        "city": normalize_city(raw_city, title=raw_title),
        "rating": rating,
        "text": rec.get("text"),
        "username": (rec.get("user") or {}).get("name"),
        "sentiment_": map_sentiment(rating, sentiment),
        "latitudine": safe_float(place_info.get("latitude")),
        "longitudine": safe_float(place_info.get("longitude")),
        "brands": brand,
    }


def map_record_thefork(rec, brand=DEFAULT_BRAND):
    raw_rating = rec.get("rating_value")
    rating = normalize_thefork_rating(raw_rating)
    sentiment = rec.get("sentiment") or None
    raw_date = rec.get("created_at")
    raw_title = rec.get("restaurant_name")
    raw_city = rec.get("restaurant_city")
    
    # Gestione username con fallback su nome e cognome
    username = rec.get("reviewer_username")
    if not username:
        fname = rec.get("reviewer_first_name") or ""
        lname = rec.get("reviewer_last_name") or ""
        username = f"{fname} {lname}".strip() or None

    return {
        "source": "thefork",
        "review_id": str(rec.get("review_id") or "").strip(),
        "date": normalize_to_timestamp(raw_date),
        "title": raw_title,
        "city": normalize_city(raw_city, title=raw_title),
        "rating": rating,
        "text": rec.get("review_body"),
        "username": username,
        "sentiment_": map_sentiment(rating, sentiment),
        "address": rec.get("restaurant_address"),
        "latitudine": safe_float(rec.get("restaurant_latitude")),
        "longitudine": safe_float(rec.get("restaurant_longitude")),
        "brands": brand,
    }


@app.route("/", methods=["POST"])
def webhook_handler():
    # --- Verifica secret ---
    secret = request.args.get("secret")
    if secret != WEBHOOK_SECRET:
        logger.error("Secret errato nel webhook")
        return "Unauthorized", 403

    # --- Recupera source e brand ---
    source_param = request.args.get("source")
    if not source_param:
        return "Missing source", 400

    brand_param = (request.args.get("brand") or request.args.get("brands") or "").strip() or DEFAULT_BRAND
    logger.info(f"Parametri ricevuti - source: {source_param}, brand: {brand_param}")

    # --- Ricezione payload ---
    try:
        data = request.get_json(force=True)
        logger.info(f"Payload ricevuto:\n{json.dumps(data, indent=2, ensure_ascii=False)}")
    except Exception as e:
        logger.exception("Errore parsing JSON")
        return f"Invalid JSON: {e}", 400

    # --- Estrazione datasetId ---
    dataset_id = None
    dataset_path = None
    if data.get("defaultDatasetId"):
        dataset_id = data["defaultDatasetId"].strip()
        dataset_path = "root.defaultDatasetId"
    elif (data.get("payload") or {}).get("defaultDatasetId"):
        dataset_id = data["payload"]["defaultDatasetId"].strip()
        dataset_path = "root.payload.defaultDatasetId"
    elif (data.get("resource") or {}).get("defaultDatasetId"):
        dataset_id = data["resource"]["defaultDatasetId"].strip()
        dataset_path = "root.resource.defaultDatasetId"
    else:
        found = find_first_dataset_id(data)
        if found:
            dataset_id, dataset_path = found

    if not dataset_id:
        logger.error("Dataset ID non trovato nel payload Apify")
        return "Missing dataset ID", 400

    logger.info(f"Dataset ID trovato: {dataset_id} (percorso: {dataset_path})")

    # --- Scarica dataset da Apify ---
    url = f"https://api.apify.com/v2/datasets/{dataset_id}/items?token={APIFY_TOKEN}&format=json"
    logger.info(f"Scarico dati da Apify: {url}")
    try:
        resp = requests.get(url, timeout=60)
        resp.raise_for_status()
        raw_items = resp.json()
    except Exception as e:
        logger.exception("Errore durante il download dal dataset Apify")
        return f"Error fetching dataset from Apify: {e}", 500

    logger.info(f"Numero recensioni scaricate: {len(raw_items)}")

    # --- Applica mapping ---
    clean_source = source_param.lower().replace("_", "").strip()
    if clean_source in ("gmb", "google"):
        mapped = [map_record_gmb(r, brand=brand_param) for r in raw_items]
    elif clean_source in ("tripadvisor", "ta"):
        mapped = [map_record_tripadvisor(r, brand=brand_param) for r in raw_items]
    elif clean_source in ("thefork", "tf"):
        mapped = [map_record_thefork(r, brand=brand_param) for r in raw_items]
    else:
        return f"Unknown source '{source_param}'", 400

    # --- Filtra record senza data ---
    before = len(mapped)
    mapped = [r for r in mapped if r.get("date") is not None]
    logger.info(f"Record rimossi per data null: {before - len(mapped)} (rimasti: {len(mapped)})")

    if not mapped:
        logger.warning("Nessun record valido dopo il filtraggio, skip")
        return "No valid records", 200

    # --- Scrivi su GCS ---
    storage_client = storage.Client()
    bucket = storage_client.bucket(BUCKET_NAME)
    blob_name = f"{source_param}/{dataset_id}.json"
    ndjson_data = "\n".join(json.dumps(r, ensure_ascii=False) for r in mapped)

    logger.info(f"Scrivo file su GCS: gs://{BUCKET_NAME}/{blob_name}")
    try:
        blob = bucket.blob(blob_name)
        blob.upload_from_string(ndjson_data, content_type="application/json")
    except Exception as e:
        logger.exception("Errore durante il salvataggio su GCS")
        return f"Error saving to GCS: {e}", 500

    # --- Carica in staging ---
    bq_client = bigquery.Client()
    staging_table = f"{BQ_DATASET}.eataly_dev"
    job_config = bigquery.LoadJobConfig(
        schema=[
            bigquery.SchemaField("source", "STRING"),
            bigquery.SchemaField("review_id", "STRING"),
            bigquery.SchemaField("date", "TIMESTAMP"),
            bigquery.SchemaField("title", "STRING"),
            bigquery.SchemaField("city", "STRING"),
            bigquery.SchemaField("rating", "INTEGER"),
            bigquery.SchemaField("text", "STRING"),
            bigquery.SchemaField("username", "STRING"),
            bigquery.SchemaField("sentiment_", "STRING"),
            bigquery.SchemaField("address", "STRING"),
            bigquery.SchemaField("latitudine", "FLOAT"),
            bigquery.SchemaField("longitudine", "FLOAT"),
            bigquery.SchemaField("brands", "STRING"),
        ],
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition="WRITE_APPEND",
        ignore_unknown_values=True,
    )

    try:
        gcs_uri = f"gs://{BUCKET_NAME}/{blob_name}"
        logger.info(f"LOAD in BigQuery staging: {staging_table} da {gcs_uri}")
        load_job = bq_client.load_table_from_uri(gcs_uri, staging_table, job_config=job_config)
        load_job.result()
        logger.info("Caricamento in staging completato")
    except Exception as e:
        logger.exception("Errore durante il caricamento in BigQuery")
        return f"Errore BigQuery LOAD: {e}", 500

    # --- MERGE ---
    merge_sql = f"""
    MERGE `{bq_client.project}.{BQ_DATASET}.eataly_prod` T
    USING `{bq_client.project}.{BQ_DATASET}.eataly_dev` S
    ON TRIM(T.review_id) = TRIM(S.review_id) AND TRIM(T.source) = TRIM(S.source)
    WHEN NOT MATCHED THEN
      INSERT (source, review_id, date, title, city, rating, text, username, sentiment_, address, latitudine, longitudine, brands)
      VALUES (S.source, S.review_id, S.date, S.title, S.city, S.rating, S.text, S.username, S.sentiment_, S.address, S.latitudine, S.longitudine, S.brands)
    """
    try:
        logger.info(f"Eseguo MERGE nella tabella finale eataly_prod")
        bq_client.query(merge_sql).result()
        logger.info("MERGE completato")

        # Pulizia staging
        logger.info("Svuoto la tabella di staging")
        bq_client.query(f"TRUNCATE TABLE `{BQ_DATASET}.eataly_dev`").result()
    except Exception as e:
        logger.exception("Errore durante il MERGE in BigQuery")
        return f"Errore BigQuery MERGE: {e}", 500

    return f"Processed {len(mapped)} reviews for {source_param} (brand: {brand_param})", 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))

