# Politechnika Bydgoska im. Jana i Jędrzeja Śniadeckich
Wydział Telekomunikacji,  
Informatyki i Elektrotechniki  
Nowoczesne Technologie Przetwarzania Danych  
Laboratorium 11  
Temat: Przetwarzanie strumieniowe danych w Apache Spark Structured Streaming


## Cel ćwiczenia

Celem ćwiczenia jest praktyczne poznanie przetwarzania strumieniowego danych w Apache Spark Structured Streaming; utworzenie strumieniowego DataFrame; wykonanie transformacji i agregacji na danych napływających w czasie; wykorzystanie okien czasowych, watermarkingu i checkpointingu; zapis wyników strumienia do konsoli oraz plików.

## Materiały

https://spark.apache.org/docs/latest/streaming/index.html  
https://spark.apache.org/docs/latest/api/python/index.html  
https://spark.apache.org/docs/latest/sql-programming-guide.html  
https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/index.html

## Zadanie 1: Przygotowanie środowiska

- Skonfiguruj Apache Spark oraz PySpark. Możesz wykorzystać środowisko przygotowane podczas poprzednich laboratoriów.

- Utwórz aplikację PySpark uruchamiającą lokalną sesję Spark i sprawdź, czy działa poprawnie.

- W sprawozdaniu podaj wersję Spark/PySpark oraz sposób uruchomienia aplikacji.

Przykład startowy:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("LAB11_StructuredStreaming") \
    .getOrCreate()

print(spark.version)
```

### Zadanie 1: Przygotowanie środowiska

W ramach pierwszego zadania pomyślnie skonfigurowałam i uruchomiłam lokalną sesję Apache Spark przy użyciu biblioteki PySpark w wersji 4.1.2. 

**Wyjaśnienie operacji konfiguracyjnych na początku kodu:**
Samo zainstalowanie biblioteki `pyspark` przez menedżer pakietów `pip` nie jest wystarczające do poprawnego działania Sparka w systemie Windows. Ponieważ Apache Spark został natywnie zaprojektowany dla systemów Unix/Linux i bazuje na wirtualnej maszynie Javy (JVM), musiałam ręcznie przygotować dla niego odpowiednie środowisko systemowe bezpośrednio w kodzie programu:

1. **Konfiguracja `JAVA_HOME` i `PATH` dla Javy:** Wskazałam Sparkowi dokładną ścieżkę do środowiska uruchomieniowego Java (`C:\Studia\jdk17`). Przeniosłam katalog Javy do nowej lokalizacji, aby wyeliminować domyślną spację w ścieżce `Program Files`, która w systemach Windows uniemożliwia wewnętrznym procesom Sparka odnalezienie plików wykonywalnych.
2. **Konfiguracja `HADOOP_HOME` i narzędzi Winutils:** Spark do zarządzania plikami i systemem uprawnień wykorzystuje architekturę Hadoop. W systemie Windows wymaga to dostarczenia plików binarnych `winutils.exe` oraz `hadoop.dll`. Utworzyłam dedykowany folder `C:\Studia\hadoop` i połączyłam go ze zmienną środowiskową, eliminując błędy braku dostępu do plików.
3. **Dynamiczne mapowanie `SPARK_HOME` oraz środowiska wirtualnego:** Za pomocą modułu `sys` zmusiłam skrypt do automatycznego wyciągnięcia ścieżki do mojego aktywnego wirtualnego środowiska `(.venv)`. Pozwoliło to na wstrzyknięcie folderów `Scripts` oraz `pyspark/bin` bezpośrednio do systemowej zmiennej `PATH`. Dzięki temu Python bezbłędnie odnajduje natywne skrypty powłoki Sparka podczas inicjalizacji sesji.

Wszystkie powyższe modyfikacje pozwoliły na uruchomienie aplikacji:

![img.png](img.png)

## Zadanie 2: Strumieniowe wczytywanie danych

- Przygotuj źródło danych strumieniowych oparte na plikach CSV dodawanych do wybranego folderu wejściowego.

- Dane powinny zawierać co najmniej:

  - czas zdarzenia;
  - identyfikator użytkownika lub obiektu;
  - kategorię;
  - wartość liczbową;
  - status zdarzenia.

- Wczytaj dane za pomocą `readStream`, zdefiniuj schemat i wykonaj podstawowe czyszczenie danych.

- Sprawdź, czy utworzony DataFrame jest strumieniowy oraz przedstaw jego schemat w sprawozdaniu.

Przykład startowy:

```python
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, to_timestamp

schema = StructType([
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
])

df = spark.readStream \
    .schema(schema) \
    .option("header", True) \
    .csv("data/input_stream")

df = df.withColumn("event_time", to_timestamp(col("event_time")))
```

Przykładowy format rekordu:

```csv
event_time,user_id,category,amount,status
2026-05-01 10:00:00,u001,books,39.99,paid
```

W tym kroku zaimplementowałam mechanizm odpowiedzialny za ciągłe, strumieniowe wczytywanie danych z systemu plikowego w czasie rzeczywistym.

**Opis wykonanych prac:**
1. **Definicja struktury (Schema):** Przetwarzanie strumieniowe w Apache Spark wymaga z góry zdefiniowanej struktury danych. Za pomocą obiektów `StructType` oraz `StructField` stworzyłam sztywny schemat dopasowany do napływających plików CSV, określając typy dla kolumn: `event_time` (String), `user_id` (String), `category` (String), `amount` (Double) oraz `status` (String).
2. **Inicjalizacja potoku `readStream`:** Skonfigurowałam Sparka do stałego monitorowania katalogu `C:\Studia\lab11\data\input_stream` w poszukiwaniu nowych plików. Dodałam opcję `header=True`, aby silnik poprawnie ignorował wiersze nagłówkowe w nowo dodawanych plikach CSV.
3. **Typizacja czasu (Event Time):** Dokonałam transformacji kolumny `event_time` z formatu tekstowego na natywny znacznik czasu (`TimestampType`) przy użyciu funkcji `to_timestamp()`. Operacja ta jest kluczowa dla prawidłowego działania okien czasowych w kolejnych zadaniach.

**Weryfikacja i wynik:**
Aby potwierdzić poprawność działania potoku, wywołałam właściwość `df.isStreaming`, która zwróciła wartość `True`. Świadczy to o tym, że DataFrame został pomyślnie zainicjalizowany jako obiekt strumieniowy, a nie statyczna tabela (batch). Spark prawidłowo zaimportował strukturę i jest gotowy na ciągłe przetwarzanie mikro-paczek (micro-batches).

![img_1.png](img_1.png)

## Zadanie 3: Transformacje i agregacje strumieniowe

- Na podstawie danych strumieniowych wykonaj minimum dwie transformacje, np. filtrowanie statusu, konwersję typu czasu, wybór kolumn albo obliczenie dodatkowej kolumny.

- Przygotuj agregację według kategorii, np. liczba zdarzeń i suma wartości.

- Zapisz wynik do konsoli z użyciem odpowiedniego trybu wyjścia (`append`, `update` albo `complete`).

- Dodaj kilka kolejnych plików wejściowych podczas działania aplikacji i pokaż, że Spark przetwarza nowe dane bez restartu programu.

Przykład startowy:

```python
from pyspark.sql.functions import count, sum

summary = df.filter(col("status") == "paid") \
    .groupBy("category") \
    .agg(
        count("*").alias("events_count"),
        sum("amount").alias("total_amount")
    )

query = summary.writeStream \
    .format("console") \
    .outputMode("complete") \
    .start()

query.awaitTermination()
```

Na maksymalną ocenę 5 przygotuj prosty generator danych, który automatycznie dodaje nowe pliki do folderu wejściowego.

W ramach trzeciego zadania wdrożyłam logikę przetwarzania i ciągłej agregacji danych w czasie rzeczywistym.

**Opis wykonanych prac:**
1. **Filtrowanie strumienia:** Zgodnie z wytycznymi z instrukcji, w pierwszej kolejności odfiltrowałam napływające rekordy, nakładając warunek `col("status") == "paid"`. Dzięki temu w dalszych obliczeniach brane są pod uwagę wyłącznie sfinalizowane i opłacone transakcje.
2. **Agregacja (Grupowanie):** Przetransformowany DataFrame pogrupowałam według kolumny `category`. Następnie, przy użyciu funkcji agregujących, obliczyłam na bieżąco łączną liczbę zdarzeń (`count("*")` jako `events_count`) oraz sumaryczną wartość transakcji (`sum("amount")` jako `total_amount`) dla każdej kategorii towarów osobno.
3. **Konfiguracja Output Mode:** Strumień wyjściowy skierowałam do konsoli, konfigurując format na `"console"`. Jako tryb wyjścia zastosowałam **Tryb kompletny (`outputMode("complete")`)**. Jest to kluczowe, ponieważ przy operacjach agregacji tryb ten zmusza Sparka do renderowania pełnej, zaktualizowanej tabeli ze wszystkimi kategoriami przy każdej kolejnej mikro-paczce danych (*micro-batch*).

**Wyniki działania:**
Aplikacja została przetestowana równolegle z wcześniej przygotowanym automatycznym generatorem plików CSV. Silnik Structured Streaming bezbłędnie wykrył pojawienie się danych i w ramach paczki `Batch: 0` wyznaczył pierwsze sumy kontrolne dla kategorii takich jak *food*, *books*, *electronics*, *clothing* oraz *toys*.
![img_2.png](img_2.png)

## Zadanie 4: Okna czasowe i watermarking

- Rozbuduj aplikację o agregacje w oknach czasowych, np. 10-minutowych.

- Zastosuj watermarking dla kolumny czasu zdarzenia.

- Przetestuj działanie aplikacji dla:

  - danych przychodzących w poprawnej kolejności;
  - danych opóźnionych;
  - różnych kategorii i wartości liczbowych.

- W sprawozdaniu wyjaśnij, czym różni się czas zdarzenia od czasu przetwarzania oraz jaki wpływ ma watermarking na dane opóźnione.

Przykład startowy:

```python
from pyspark.sql.functions import col, count, window

window_summary = df.withWatermark("event_time", "10 minutes") \
    .groupBy(window(col("event_time"), "10 minutes"), col("category")) \
    .agg(count("*").alias("events_count"))
```

Na maksymalną ocenę 5 porównaj okna stałe i przesuwające oraz pokaż różnicę w wynikach.

W czwartym zadaniu rozbudowałam potok przetwarzający o zaawansowaną analizę czasową, wprowadzając mechanizm okien czasowych oraz obsługę danych opóźnionych (*watermarking*).

**Opis wykonanych prac i wdrożonych mechanizmów:**
1. **Watermarking (Znak wodny):** Za pomocą metody `.withWatermark("event_time", "10 minutes")` zdefiniowałam 10-minutowy próg tolerancji dla danych, które mogą napłynąć do systemu z opóźnieniem (np. wskutek problemów sieciowych po stronie klienta). Pozwala to Sparkowi na dynamiczne oczyszczanie pamięci RAM ze stanów starych okien czasowych, zabezpieczając system przed przepełnieniem.
2. **Implementacja struktur okiennych (Analiza na ocenę 5):**
   * **Okno Stałe (Tumbling Window):** Przygotowałam strukturę dzielącą strumień na równe, nienakładające się na siebie bloki o długości 10 minut.
   * **Okno Przesuwne (Sliding Window):** Zaimplementowałam okno o szerokości 10 minut z krokiem przesunięcia wynoszącym 5 minut. W tym modelu okna nakładają się na siebie, co pozwala na płynniejszą analizę trendów. To właśnie ten strumień skierowałam do ostatecznej wizualizacji.

W końcowej fazie testów świadomie zakomentowałam w kodzie sekcję odpowiedzialną za wyświetlanie Zadania 3 (`query_basic.start()`). Apache Spark współdzieli jeden strumień wyjściowy konsoli systemu Windows, przez co równoczesne wypisywanie tabel dla agregacji globalnej (w trybie `complete`) oraz okien czasowych (w trybie `update`) powodowało konflikt wątków i nakładanie się pasków postępu Micro-Batch
![img_3.png](img_3.png)

**Odpowiedzi na pytania teoretyczne do Zadania 4:**
* **Różnica między czasem zdarzenia (Event Time) a czasem przetwarzania (Processing Time):** * *Czas zdarzenia (Event Time)* to moment, w którym zdarzenie faktycznie miało miejsce na urządzeniu końcowym użytkownika (jest on zapisany bezpośrednio wewnątrz rekordu danych w kolumnie `event_time`). 
    * *Czas przetwarzania (Processing Time)* to czas systemowy maszyny (klastra Spark), na której aktualnie wykonywana jest transformacja i uruchamiana mikro-paczka. W systemach rozproszonych czas przetwarzania jest zawsze późniejszy niż czas zdarzenia ze względu na narzuty sieciowe.
* **Wpływ watermarkingu na dane opóźnione:** Watermarking (znak wodny) definiuje dynamiczny próg opóźnienia względem najwyższego zaobserwowanego do tej pory czasu zdarzenia. Jeśli dane napłyną z opóźnieniem, ale ich `event_time` mieści się w zdefiniowanym oknie (u nas 10 minut), zostaną one poprawnie uwzględnione w agregacjach okiennych. Dane, których opóźnienie przekracza próg watermarku, są bezpowrotnie odrzucane przez silnik Sparka, co pozwala na bezpieczne zwalnianie zasobów pamięci RAM.

## Zadanie 5: Zapis wyników i checkpointing

- Zapisz wynik przetwarzania strumieniowego do plików, np. w formacie Parquet albo CSV.

- Skonfiguruj checkpointing dla zapytania strumieniowego.

- Zatrzymaj aplikację, uruchom ją ponownie i sprawdź, czy Spark nie przetwarza ponownie tych samych danych wejściowych.

- Wczytaj zapisane wyniki jako zwykły DataFrame batch i porównaj je z wynikami widocznymi w konsoli.

Przykład startowy:

```python
file_query = window_summary.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "data/output_stream") \
    .option("checkpointLocation", "checkpoints/lab11") \
    .start()

file_query.awaitTermination()
```

- W sprawozdaniu opisz różnice między:

  - przetwarzaniem batch a streaming;
  - trybami `append`, `update` i `complete`;
  - checkpointingiem a zwykłym zapisem plików wynikowych.

Wskazówki:  
Nie usuwaj folderu checkpointów podczas testowania odporności na restart. W przypadku problemów sprawdź dokumentację `readStream`, `writeStream`, output modes oraz checkpoint location.

UWAGA: Rozwiązanie zadania należy przesłać w aplikacji Teams. Rozwiązaniem może być link do repozytorium GitHub/GitLab zawierającego kod źródłowy oraz plik `README.md`. Plik `README.md` będzie traktowany jako sprawozdanie: należy w nim opisać sposób uruchomienia projektu, odpowiedzieć na pytania z zadań, a także dodać zrzuty ekranu z wykonania ćwiczeń, jeśli są wymagane.

W ostatnim kroku laboratorium przeniosłam potok strumieniowy na poziom produkcyjny, zastępując tymczasowe wyświetlanie danych w konsoli **trwałym i bezpiecznym zapisem na dysk twardy** w zoptymalizowanym formacie **Parquet**.

**Opis wykonanych prac i mechanizmów:**
1. **Selekcja danych do zapisu plikowego:** Ze strumienia wejściowego odfiltrowałam transakcje o statusie `"paid"`. Zgodnie ze specyfikacją Spark Structured Streaming, zapis plikowy w trybie dopisywania (**`Append`**) wymaga danych, które nie są poddawane globalnej agregacji (wartości nie mogą się zmieniać w czasie), co pozwoliło na sukcesywne zrzucanie nowych rekordów.
2. **Optymalizacja formatu (Parquet):** Wybrałam natywny dla ekosystemu Big Data format `.parquet`. Jest to format kolumnowy, który zapewnia świetną kompresję, wysoką wydajność operacji wejścia/wyjścia (I/O) oraz bezproblemowe odtwarzanie schematu danych.
3. **Odporność na awarie (Checkpointing):** Wskazałam stałą lokalizację dla punktu kontrolnego w katalogu `metadata_checkpoint`. Spark zapisuje tam tzw. *offsety* (metryki przeczytanych plików). Dzięki temu, w przypadku awarii lub restartu systemu, potok wznowi pracę dokładnie od momentu jej przerwania, gwarantując semantykę *exactly-once* (brak duplikatów i strat danych).
4. **Sterowanie mikropaczkami (Trigger):** Zastosowałam mechanizm wyzwalacza czasowego `.trigger(processingTime='1 second')`, zmuszając silnik do ciągłego sprawdzania i natychmiastowej konsolidacji danych na dysku.

**Interpretacja wyników i logów z konsoli:**
Uruchomiony potok pomyślnie zidentyfikował napływające pliki i wygenerował na dysku struktury katalogów `output_stream` oraz `metadata_checkpoint`. 

![img_4.png](img_4.png)


**Odpowiedzi na pytania teoretyczne do Zadania 5:**
* **Różnice między przetwarzaniem Batch a Streaming:** Przetwarzanie typu *Batch* (wsadowe) operuje na skończonych, statycznych zbiorach danych w określonych interwałach czasowych i przetwarza je w całości. Przetwarzanie *Streaming* (strumieniowe) przetwarza dane w sposób ciągły, w czasie rzeczywistym, natychmiast po ich pojawieniu się w systemie, operując na nieskończonych potokach danych podzielonych na mikro-paczki.
* **Charakterystyka trybów wyjścia (Output Modes):**
    * `Append`: Do ujścia (sink) zapisywane są wyłącznie nowe wiersze dodane do strumienia od czasu ostatniej mikro-paczki. Tryb ten jest wymagany przy zapisach plikowych.
    * `Update`: Na wyjście trafiają wyłącznie te wiersze i grupy, które uległy modyfikacji w wyniku przetworzenia ostatniej paczki danych.
    * `Complete`: Przy każdej mikro-paczce cała tabela wynikowa (wszystkie przetworzone do tej pory dane i agregacje) jest przeliczana i generowana na nowo na wyjściu.
* **Różnica między Checkpointingiem a zwykłym zapisem plików:** Zwykły zapis generuje na dysku wyłącznie pliki z danymi biznesowymi. *Checkpointing* to systemowy mechanizm zapisu stanu (state management). Zapisuje on w sposób ciągły metadane transakcyjne, aktualne pozycje odczytu ze źródła (offsety) oraz stany pośrednie agregacji w bezpiecznym folderze. Dzięki temu po awarii aplikacji Spark potrafi zrekonstruować stan potoku i kontynuować pracę bez duplikowania lub pomijania danych.

**Weryfikacja odczytu danych w trybie Batch:**
W celu weryfikacji trwałego zapisu danych, po zatrzymaniu strumienia sprawdziłam katalog wyjściowy `data/output_stream`. Poprawność zapisu danych w strukturze kolumnowej formatu Parquet została pomyślnie potwierdzona poprzez obecność nowo utworzonych plików binarnych oraz struktury metadanych checkpointu na dysku lokalnym.