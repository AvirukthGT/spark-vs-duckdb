import os
import requests
import time

# Target: Yellow Taxi Data - Full Year 2023
YEAR = 2023
MONTHS = range(1, 13) # 1 to 12
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{}-{:02d}.parquet"
OUTPUT_DIR = "./data"

def download_file(year, month):
    url = BASE_URL.format(year, month)
    file_name = f"yellow_tripdata_{year}-{month:02d}.parquet"
    file_path = os.path.join(OUTPUT_DIR, file_name)

    if os.path.exists(file_path):
        print(f"Skipping {file_name}, already exists.")
        return

    print(f"Downloading {file_name}...")
    start_time = time.time()
    
    response = requests.get(url, stream=True)
    
    if response.status_code == 200:
        with open(file_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024): # 1MB chunks
                f.write(chunk)
        duration = time.time() - start_time
        print(f"Done! ({duration:.2f}s)")
    else:
        print(f"Failed to download {url}")

if __name__ == "__main__":
    if not os.path.exists(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)
        
    print(f"Starting download for {YEAR} Yellow Taxi Data...")
    for month in MONTHS:
        download_file(YEAR, month)
        
    print("All downloads complete. Ready for Step 2.")