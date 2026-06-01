import os
import time
import random
from datetime import datetime, timedelta

INPUT_DIR = r"C:\Studia\lab11\data\input_stream"
os.makedirs(INPUT_DIR, exist_ok=True)

users = [f"u{str(i).zfill(3)}" for i in range(1, 11)]
categories = ["books", "electronics", "clothing", "toys", "food"]
statuses = ["paid", "pending", "failed"]

print("GENERATOR DANYCH DO ZADANIA 2 URUCHOMIONY")
print("Generuję próbki CSV co 10 sekund. Naciśnij Ctrl+C aby zatrzymać")

try:
    file_index = 1
    while True:
        filename = os.path.join(INPUT_DIR, f"data_{file_index}.csv")

        with open(filename, "w", encoding="utf-8") as f:
            f.write("event_time,user_id,category,amount,status\n")

            num_records = random.randint(5, 12)
            for _ in range(num_records):
                now = datetime.now()
                if random.random() < 0.1:
                    now = now - timedelta(minutes=15)

                event_time = now.strftime("%Y-%m-%d %H:%M:%S")
                user = random.choice(users)
                category = random.choice(categories)
                amount = round(random.uniform(10.0, 400.0), 2)
                status = random.choice(statuses)

                f.write(f"{event_time},{user},{category},{amount},{status}\n")

        print(f"[{datetime.now().strftime('%H:%M:%S')}] Utworzono plik: data_{file_index}.csv ({num_records} wierszy).")
        file_index += 1
        time.sleep(10)

except KeyboardInterrupt:
    print("\n[INFO] Generator został zatrzymany.")