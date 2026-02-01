# ==============================================================================
# BUYUK VERI PROJESİ SUNUM KONTROL PANELİ (FINAL FIX)
# ==============================================================================

.PHONY: help up down setup stream-producer stream-flink stream-query batch-job batch-query

# 0. YARDIM MENUSU
help:
	@echo "================================================================"
	@echo " SUNUM SENARYOSU"
	@echo "================================================================"
	@echo " 1. make up           : Sistemi baslat"
	@echo " 2. make setup        : Verileri yukle (Tablolari kur)"
	@echo " 3. make stream-prod  : Producer'i baslat (Tweet Akisi)"
	@echo " 4. make stream-flink : Flink'i baslat (Analiz)"
	@echo " 5. make monitor      : [YENI] Canli ALERT'leri izle (Console)"
	@echo " 6. make stream-query : Canli veriyi goster (Hive Tablosu)"
	@echo " 7. make batch-job    : Batch analizi yap (Gecmis Veri)"
	@echo " 8. make batch-query  : Batch sonuclarini goster"
	@echo " 9. make down         : Kapat"
	@echo "================================================================"
	
# 1. SISTEM
up:
	@echo "[ BASLATILIYOR ] Konteynerler ayaga kaldiriliyor..."
	sudo docker compose up -d
	@echo "[ BEKLE ] Servisler hazirlaniyor (20sn)..."
	@sleep 20
	@echo "[ OKEY ] Sistem hazir."

setup:
	@echo "[ ISLEM ] Veriler HDFS'e yukleniyor..."
	-sudo docker exec -it namenode hdfs dfs -mkdir -p /project/raw/
	-sudo docker cp Tweets.csv namenode:/tmp/Tweets.csv
	-sudo docker exec -it namenode hdfs dfs -put -f /tmp/Tweets.csv /project/raw/
	@echo "[ ISLEM ] Hive Tablolari kayit altina aliniyor..."
	@sudo docker compose run --rm --entrypoint /bin/bash hive-server -c "\
		rm -rf metastore_db *.log; \
		/opt/hive/bin/schematool -dbType derby -initSchema > /dev/null 2>&1; \
		/opt/hive/bin/hive -hiveconf hive.execution.engine=mr -e \"\
			CREATE EXTERNAL TABLE IF NOT EXISTS tweets_raw_csv (tweet_id STRING, airline_sentiment STRING, airline_sentiment_confidence STRING, negativereason STRING, negativereason_confidence STRING, airline STRING, airline_sentiment_gold STRING, name STRING, negativereason_gold STRING, retweet_count INT, text STRING, tweet_coord STRING, tweet_created STRING, tweet_location STRING, user_timezone STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde' STORED AS TEXTFILE LOCATION 'hdfs://namenode:9000/project/raw/' TBLPROPERTIES ('skip.header.line.count'='1'); \
			CREATE EXTERNAL TABLE IF NOT EXISTS streamed_tweets (tweet_id STRING, airline_sentiment STRING, airline STRING, retweet_count INT, text STRING, tweet_created STRING) ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe' STORED AS TEXTFILE LOCATION 'hdfs://namenode:9000/project/streamed_tweets_avro/'; \
			CREATE EXTERNAL TABLE IF NOT EXISTS batch_airline_sentiment (airline STRING, total_tweets BIGINT, positive_count BIGINT, negative_count BIGINT, neutral_count BIGINT, negative_ratio DOUBLE) STORED AS PARQUET LOCATION 'hdfs://namenode:9000/project/batch_results_parquet/';\""
	@echo "[ OKEY ] Setup Tamam."

# 2. STREAMING
stream-prod:
	@echo "[ KONTROL ] Venv kutuphaneleri kontrol ediliyor..."
	@if [ ! -d "venv" ]; then python3 -m venv venv; fi
	@./venv/bin/pip install kafka-python pandas > /dev/null
	@echo "[ BILGI ] Producer baslatiliyor..."
	@./venv/bin/python3 kafka-scripts/producer.py

stream-flink:
	@echo "[ HAZIRLIK ] Kutuphaneler (Jars) yukleniyor..."
	# 1. JobManager ve TaskManager'a JAR dosyalarini kopyala
	-sudo docker cp jars flink-jobmanager:/opt/flink/
	-sudo docker cp jars flink-taskmanager:/opt/flink/
	
	# 2. JAR'lari 'lib' klasorune tasi (Flink'in gorebilmesi icin)
	-sudo docker exec -u 0 flink-jobmanager bash -c "mv /opt/flink/jars/* /opt/flink/lib/ 2>/dev/null || true"
	-sudo docker exec -u 0 flink-taskmanager bash -c "mv /opt/flink/jars/* /opt/flink/lib/ 2>/dev/null || true"
	
	@echo "[ RESTART ] Konteynerler yeniden baslatiliyor (Kutuphanelerin taninmasi icin)..."
	# 3. Konteynerleri yeniden baslat (ARTIK KAFKA'YI GORECEKLER)
	sudo docker restart flink-jobmanager flink-taskmanager
	@echo "⏳ Sistem aciliyor (15 saniye bekle)..."
	@sleep 15
	
	@echo "[ PYTHON ] Python ortami kuruluyor..."
	# 4. Her iki makineye de Python kur (Restart sonrasi gitmisse diye)
	-sudo docker exec -u 0 flink-jobmanager bash -c "apt-get update > /dev/null 2>&1 && apt-get install -y python3 python3-pip > /dev/null 2>&1 && (ln -s /usr/bin/python3 /usr/bin/python 2>/dev/null || true)"
	-sudo docker exec -u 0 flink-taskmanager bash -c "apt-get update > /dev/null 2>&1 && apt-get install -y python3 python3-pip > /dev/null 2>&1 && (ln -s /usr/bin/python3 /usr/bin/python 2>/dev/null || true)"
	
	@echo "[ BASLAT ] Streaming Job Gonderiliyor..."
	# 5. Scripti kopyala ve calistir
	sudo docker cp flink-jobs/streaming_job.py flink-jobmanager:/opt/flink/streaming_job.py
	sudo docker exec -u 0 flink-jobmanager chmod 777 /opt/flink/streaming_job.py
	
	sudo docker exec -it flink-jobmanager ./bin/flink run \
		-py /opt/flink/streaming_job.py	

stream-query:
	@echo "[ HACK ] Gizli Flink dosyalari gorunur yapiiliyor..."
	# 1. Gizli dosyalari (.*) oku -> visible_data.json dosyasina yaz
	sudo docker exec namenode bash -c "hdfs dfs -cat /project/streamed_tweets_avro/.* | hdfs dfs -put -f - /project/streamed_tweets_avro/visible_data.json"
	
	@echo "[ SORGU ] Hive tablosu sorgulaniyor..."
	# 2. Hem kilitleri temizle (rm -rf) hem de sorguyu calistir
	@sudo docker compose run --rm --entrypoint /bin/bash hive-server -c "\
		rm -rf metastore_db *.log; \
		/opt/hive/bin/schematool -dbType derby -initSchema > /dev/null 2>&1; \
		/opt/hive/bin/hive -hiveconf hive.execution.engine=mr -e \"\
			DROP TABLE IF EXISTS streamed_tweets; \
			CREATE EXTERNAL TABLE streamed_tweets (tweet_id STRING, airline_sentiment STRING, airline STRING, retweet_count INT, text STRING, tweet_created STRING) ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe' STORED AS TEXTFILE LOCATION 'hdfs://namenode:9000/project/streamed_tweets_avro/'; \
			SELECT airline, airline_sentiment, text FROM streamed_tweets WHERE tweet_id IS NOT NULL LIMIT 10;\""
# 3. BATCH
batch-job:
	@echo "[ ISLEM ] Spark Batch..."
	@sudo docker cp spark-jobs/spark_batch.py spark-master:/tmp/spark_batch.py
	@sudo docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /tmp/spark_batch.py

batch-query:
	@echo "[ RAPOR ] Batch Sonuclari (Spark Tarafindan Hesaplandi)..."
	@sudo docker compose run --rm --entrypoint /bin/bash hive-server -c "\
		rm -rf metastore_db *.log; \
		/opt/hive/bin/schematool -dbType derby -initSchema > /dev/null 2>&1; \
		/opt/hive/bin/hive -hiveconf hive.execution.engine=mr -e \"\
			CREATE EXTERNAL TABLE IF NOT EXISTS batch_airline_sentiment (airline STRING, total_tweets BIGINT, positive_count BIGINT, negative_count BIGINT, neutral_count BIGINT, negative_ratio DOUBLE) STORED AS PARQUET LOCATION 'hdfs://namenode:9000/project/batch_results_parquet/'; \
			SELECT * FROM batch_airline_sentiment;\""

# Yeni eklenen kisim: Canli Log Izleme
monitor:
	@echo "[ IZLE ] Flink Canli Loglari aciliyor (Cikmak icin CTRL+C yap)..."
	sudo docker logs -f flink-taskmanager

# 4. TEMIZLIK
down:
	@echo "[ KAPATILIYOR ]..."
	sudo docker compose down
