import os
import shutil
import pandas as pd
import psycopg2
from PyPDF2 import PdfReader
from wordcloud import WordCloud
import matplotlib.pyplot as plt

DB_HOST = "localhost"
DB_PORT = "5432"
DB_NAME = "adventureworks_local"
DB_USER = "postgres"
DB_PASSWORD = "admin123"

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXTERNAL_DIR = os.path.join(BASE_DIR, 'External_Sources')
RAW_ZONE_DIR = os.path.join(BASE_DIR, 'Data_Lake', 'Raw_Zone')
OUTPUT_DIR = os.path.join(BASE_DIR, 'Data_Lake', 'Processed_Zone')

os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(os.path.join(RAW_ZONE_DIR, 'Logistics_Sensors'), exist_ok=True)
os.makedirs(os.path.join(RAW_ZONE_DIR, 'Social_Media_Feeds'), exist_ok=True)
os.makedirs(os.path.join(RAW_ZONE_DIR, 'Vendor_Intelligence'), exist_ok=True)

def ingest_data():
    print("[INGEST] Mengambil data dari sumber eksternal ke Data Lake...")
    
    src_csv = os.path.join(EXTERNAL_DIR, 'sensor_gudang_A.csv')
    dst_csv = os.path.join(RAW_ZONE_DIR, 'Logistics_Sensors', 'sensor_gudang_A.csv')
    if os.path.exists(src_csv):
        shutil.copy(src_csv, dst_csv)

    src_txt = os.path.join(EXTERNAL_DIR, 'twitter_adventureworks.txt')
    dst_txt = os.path.join(RAW_ZONE_DIR, 'Social_Media_Feeds', 'twitter_adventureworks.txt')
    if os.path.exists(src_txt):
        shutil.copy(src_txt, dst_txt)

    src_pdf = os.path.join(EXTERNAL_DIR, 'competitor_report_2026.pdf')
    dst_pdf = os.path.join(RAW_ZONE_DIR, 'Vendor_Intelligence', 'competitor_report_2026.pdf')
    if os.path.exists(src_pdf):
        shutil.copy(src_pdf, dst_pdf)

def analyze_csv_sensor():
    print("[ANALYZE] Memproses file CSV Sensor Logistik...")
    file_path = os.path.join(RAW_ZONE_DIR, 'Logistics_Sensors', 'sensor_gudang_A.csv')
    df = pd.read_csv(file_path)
    df['is_anomaly'] = df['temperature_celsius'].apply(lambda x: True if x > 25.0 else False)
    return df

def analyze_txt_social_media():
    print("[ANALYZE] Memproses file TXT Social Media & Generate Word Cloud...")
    file_path = os.path.join(RAW_ZONE_DIR, 'Social_Media_Feeds', 'twitter_adventureworks.txt')
    
    with open(file_path, 'r') as file:
        tweets = file.readlines()
        
    full_text = " ".join(tweets)
    
    wordcloud = WordCloud(width=800, height=400, background_color='white').generate(full_text)
    plt.figure(figsize=(10, 5))
    plt.imshow(wordcloud, interpolation='bilinear')
    plt.axis('off')
    wc_output_path = os.path.join(OUTPUT_DIR, 'wordcloud_adventureworks.png')
    plt.savefig(wc_output_path)
    print(f"   -> Word Cloud berhasil disimpan di: {wc_output_path}")
    
    processed_tweets = []
    for tweet in tweets:
        tweet = tweet.strip()
        if not tweet: continue
        
        sentiment = "NEUTRAL"
        if any(word in tweet.lower() for word in ['mantap', 'cepat', 'suka', 'luar biasa']):
            sentiment = "POSITIVE"
        elif any(word in tweet.lower() for word in ['lambat', 'kecewa', 'lecet', 'naik']):
            sentiment = "NEGATIVE"
            
        processed_tweets.append((tweet, sentiment))
        
    return processed_tweets

def analyze_pdf_vendor_intel():
    print("[ANALYZE] Mengekstrak teks dari PDF Vendor Intelligence...")
    file_path = os.path.join(RAW_ZONE_DIR, 'Vendor_Intelligence', 'competitor_report_2026.pdf')
    
    reader = PdfReader(file_path)
    extracted_text = ""
    for page in reader.pages:
        extracted_text += page.extract_text() + "\n"
        
    return extracted_text

def structure_data(sensor_df, tweets_data, pdf_text):
    print("[STRUCTURE] Ingest ke Staging Area dan Sinkronisasi ke Data Warehouse...")
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )
        cursor = conn.cursor()
        
        for _, row in sensor_df.iterrows():
            cursor.execute("""
                INSERT INTO staging_dlh.logistics_sensor 
                (recorded_timestamp, sensor_id, temperature_celsius, status)
                VALUES (%s, %s, %s, %s)
            """, (row['timestamp'], row['sensor_id'], row['temperature_celsius'], row['status']))
            
        for tweet, sentiment in tweets_data:
            cursor.execute("""
                INSERT INTO staging_dlh.social_media_feeds 
                (tweet_text, sentiment_category)
                VALUES (%s, %s)
            """, (tweet, sentiment))
            
        cursor.execute("""
            INSERT INTO staging_dlh.vendor_intelligence 
            (extracted_text, source_file)
            VALUES (%s, %s)
        """, (pdf_text, 'competitor_report_2026.pdf'))
        
        if "vision" in pdf_text.lower() and "logistik" in pdf_text.lower():
            cursor.execute("""
                UPDATE dwh.dim_vendor 
                SET creditrating = 2 
                WHERE vendorname LIKE '%Vision Cycles%';
            """)
            print("   -> Integrasi DWH: Peringkat kredit Vision Cycles diturunkan akibat insight laporan PDF.")

        conn.commit()
        print("[SUCCESS] Seluruh data berhasil distrukturisasi ke skema staging dan dwh!")
        
    except Exception as e:
        print(f"[ERROR] Database operations failed: {e}")
    finally:
        if conn:
            cursor.close()
            conn.close()

if __name__ == "__main__":
    print("=== MEMULAI DATA LAKEHOUSE PROCESSING JOB ===")
    
    ingest_data()
    
    df_sensor = analyze_csv_sensor()
    data_tweets = analyze_txt_social_media()
    text_pdf = analyze_pdf_vendor_intel()
    
    structure_data(df_sensor, data_tweets, text_pdf)
    
    print("=== PROSES SELESAI ===")