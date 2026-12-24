# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

SUMO ile simüle edilen gerçek bir kentsel yol ağında (İzmit merkez, Kocaeli – OpenStreetMap) kavşak verileri
TraCI ile okunur, **Kafka** üzerinden akıtılır, **Spark Structured Streaming** ile pencere tabanlı analiz edilir,
ayrı bir **karar servisi** eşik + histerezis kurallarıyla sinyal planı seçer ve komut TraCI ile SUMO'ya geri beslenir.
Tüm veriler **ClickHouse**'ta saklanır, **Grafana** ile canlı izlenir. Her şey **Docker Compose** ile başlatılır.
Makine öğrenmesi ya da pekiştirmeli öğrenme kullanılmaz.

## Mimari ve veri akışı

```mermaid
flowchart LR
    OSM[OpenStreetMap<br/>izmit_merkez.osm] -->|netconvert| SUMO
    subgraph SIM[sim servisi]
      SUMO[SUMO<br/>mikroskobik simülasyon] <-->|TraCI| PROD[Python üretici /<br/>kontrol uygulayıcı]
    end
    PROD -->|traffic.raw<br/>şerit ölçümleri| K[(Apache Kafka)]
    K -->|traffic.raw| SP[Spark Structured Streaming<br/>10 s olay-zamanı penceresi]
    SP -->|traffic.metrics| K
    K -->|traffic.metrics| DEC[Karar servisi<br/>eşik + histerezis + min. aralık]
    DEC -->|traffic.control| K
    K -->|traffic.control| PROD
    DEC -->|traffic.tls_state| K
    PROD -->|traffic.events<br/>uygulanan değişim + gecikme| K
    K -->|Kafka engine + MV| CH[(ClickHouse)]
    SP -->|pipeline_stats| CH
    CH --> G[Grafana dashboard]
```

Analiz (Spark) ve kontrol (karar servisi) katmanları **ayrıdır**: Spark yalnızca gösterge üretir, plan seçmez.

| Topic | Üreten → Tüketen | İçerik |
|---|---|---|
| `traffic.raw` | sim → Spark, ClickHouse | Her saniye, seçili kavşakların her giriş şeridi: araç sayısı, duran araç, hız, doluluk, bekleme |
| `traffic.metrics` | Spark → karar, ClickHouse | (koşu, kavşak, faz grubu, pencere) göstergeleri: kuyruk, ort. bekleme, ort. hız, doluluk |
| `traffic.tls_state` | karar → ClickHouse | Her pencere için seviye (LOW/MEDIUM/HIGH), aktif/istenen plan, gecikme |
| `traffic.control` | karar → sim | Plan değiştirme komutu |
| `traffic.events` | sim → ClickHouse | Uygulanan plan değişimi + uçtan uca gecikme |

Topic, servis, eşik, pencere, senaryo ve plan parametrelerinin tamamı `config/config.yaml` dosyasındadır;
host/şifre gibi ortam ayarları `.env` dosyasındadır. Kod içinde gömülü yapılandırma yoktur
(topic adları ve Kafka adresi `.env` içinde; ClickHouse şeması `clickhouse/init/schema.sql.tpl` şablonundan bu değerlerle üretilir).

## Gereksinimler

* Docker Desktop (Windows/macOS) veya Docker Engine + Compose v2 (Linux), en az 6 GB RAM ayrılmış
* İlk kurulumda internet (imajlar, pip paketleri, Spark-Kafka jar'ları ve Grafana ClickHouse eklentisi indirilir)

Yerel olarak SUMO, Python veya Java kurmak **gerekmez**; hepsi konteyner içindedir.

## Çalıştırma

```bash
# 1) Tüm sistemi başlat (ilk seferde imajlar derlenir, ~5-10 dk)
docker compose up -d --build

# 2) Demo koşusunun loglarını izle (ağı üretir, 'surge' senaryosunu adaptif modda koşar)
docker compose logs -f sim decision
```

* Grafana: http://localhost:3000  (kullanıcı/şifre `.env` içinde: admin / admin) → **Trafik / Adaptif Trafik Sinyal Kontrolü – Canlı**
  Üstteki **Koşu (run_id)** listesinden izlemek istediğiniz koşuyu seçin.
* Spark UI: http://localhost:4040
* ClickHouse HTTP: http://localhost:8123 (kullanıcı `traffic`)

### Tek koşu

```bash
docker compose run --rm sim run --scenario side_inflow --seed 22 --mode adaptive
docker compose run --rm sim run --scenario side_inflow --seed 22 --mode fixed
```

### Tam deney matrisi (Bölüm 7)

4 senaryo × 3 tohum × 2 kontrol yöntemi = 24 koşu. `SIM_SPEED=10` ve 1800 s'lik koşularla yaklaşık 75–80 dakika sürer.

```bash
docker compose run --rm sim experiments
```

Bittiğinde `results/` klasöründe şunlar oluşur:

| Dosya | İçerik |
|---|---|
| `runs.csv` | Her koşunun trafik + sistem özet metrikleri |
| `demo_runs.csv` | `docker compose up` ile çalışan demo koşusunun özeti (deney analizine katılmaz) |
| `summary.csv` | Senaryo × mod için ortalama ve standart sapma |
| `comparison.csv`, `comparison.md` | Sabit vs adaptif tablo ve yüzde iyileşme, koşu başına gecikme / kayıt/s |
| `system_metrics.csv` | Uçtan uca gecikme (ort/p95), pencere→karar gecikmesi, ham kayıt/s, maksimum veri boşluğu |
| `plots/*.png` | Metrik başına karşılaştırma grafikleri, `improvement_pct.png` |
| `runs/<run_id>/` | `tripinfo.xml`, kullanılan sinyal planları (`plans.json`), `summary.json` |

Analizi yeniden üretmek için: `docker compose run --rm sim analyze`

### Durdurma / sıfırlama

```bash
docker compose down          # servisleri durdur
docker compose down -v       # ClickHouse verisini de sil
```

Ağı başka bir OSM dosyasından yeniden üretmek için `config/config.yaml` içinde `network.osm_file` değerini değiştirin,
`network.tls_programs` değerini `{}` yapın (kavşak ID'leri ağa özeldir),
`data/network/` ve `data/routes/` içeriğini silin ve `docker compose run --rm sim network --force` çalıştırın.

## Veri seti ve senaryolar

* **Konum:** İzmit merkez (Kocaeli), sınır kutusu `29.932,40.758 – 29.950,40.768`.
  Kaynak: © OpenStreetMap katkıcıları, ODbL lisansı. Dosya: `data/osm/izmit_merkez.osm` (OSM API v0.6 `map` çağrısı).
* **Ağ:** `netconvert` ile yalnızca binek araç yolları, OSM sinyalleri (`--tls.guess-signals --tls.join`), sabit zamanlı programlar.
  `config.yaml` içindeki `network.tls_programs` ile bir kavşağın üretilen programı değiştirilebilir. Kavşak 4'te (Atatürk / Cumhuriyet Blv.)
  netconvert 9 dur çizgisine sırayla yeşil verip 333 s'lik döngü ürettiği için 4 fazlı, 120 s'lik program tanımlanmıştır.
* **Kavşak seçimi:** En az 6 bağlantıya sahip sinyaller arasından, 450 m yarıçapta en çok komşusu olan kavşak merkez alınır
  ve ona en yakın kavşaklar eklenerek **4 bağlantılı sinyalize kavşak** seçilir (`data/network/selected_tls.json`).
  `network.tls_ids` ile elle de verilebilir.

  ![Kontrol edilen kavşaklar](docs/kavsak_haritasi.png)

* **Talep:** Ağ kenarındaki giriş/çıkış yolları arasında Poisson gelişli sentetik yolculuklar (tohum ile tekrarlanabilir),
  `duarouter` ile rotalanır. Aynı (senaryo, tohum) için rota dosyası bir kez üretilir ve sabit/adaptif koşularda **aynen** kullanılır.

| Senaryo | Tanım |
|---|---|
| `normal` | Dengeli arka plan talebi |
| `surge` | 600–1400 s arası Kavşak 1'in ana yaklaşımına ani talep artışı |
| `side_inflow` | 300–1500 s arası Kavşak 2'nin yan yolundan yüksek katılım |
| `lane_reduction` | 500–1500 s arası Kavşak 3'ün ana yaklaşımında tek şerit kapasite azalması (hız 2 m/s) + yüksek talep |

## Eşik (threshold) mantığı

1. Spark her 10 s'lik pencere için kavşağın her **faz grubunda** (aynı yeşil fazı paylaşan şeritler) kuyruk, ortalama bekleme,
   araç ağırlıklı hız ve doluluğu hesaplar.
2. Karar servisi grupları birleştirir ve **şerit başına** normalize eder:

   | Gösterge | LOW (<) | HIGH (≥) |
   |---|---|---|
   | Kuyruk / şerit (araç) | 1.0 | 3.0 |
   | Ort. bekleme (s) | 12 | 35 |
   | Doluluk (%) | 10 | 28 |

   Herhangi biri HIGH eşiğini aşarsa HIGH, hepsi LOW altındaysa LOW, aksi halde MEDIUM.
   **Histerezis:** HIGH'dan çıkmak için tüm göstergelerin HIGH eşiğinin %20 altına inmesi gerekir.
3. HIGH **3 ardışık pencere** sürerse:
   * en yoğun faz grubunun kuyruk payı ≥ %45 ise `prio_k` (o fazın yeşili ×1.7, diğerleri ×0.8),
   * değilse `high_balanced` (tüm yeşiller ×1.35, daha uzun döngü).
4. LOW/MEDIUM **4 ardışık pencere** sürerse `fixed` plana dönülür.
5. İki plan değişikliği arasında en az **60 sim-saniye** olmalıdır.

Tüm planlar aynı faz dizisini kullanır, yalnızca yeşil süreleri değişir; geçişte faz indeksi korunduğundan çakışan yeşil oluşmaz.

## Ölçülen metrikler

* **Trafik** (SUMO `tripinfo`): ortalama bekleme süresi, ortalama kuyruk (kontrol edilen kavşaklar), seyahat süresi,
  zaman kaybı, throughput (araç/saat), ortalama hız, duruş sayısı, teleport sayısı.
* **Sistem:** uçtan uca gecikme (SUMO'da ölçümün üretilmesi → kararın TraCI ile uygulanması), pencere→karar gecikmesi,
  Spark işlenen kayıt/saniye ve mikro-batch süresi, üretici kayıt/saniye, ham veri akışındaki en büyük boşluk (süreklilik).
* **Karşılaştırma:** sabit ve adaptif arasında yüzde iyileşme (`results/comparison.md`).

Ortalamalar yola çıkan tüm araçları kapsar (koşu sonunda yolda kalanlar dahil); throughput yalnızca varışını tamamlayanlardan hesaplanır.

## Sonuç özeti

24 koşunun (4 senaryo × 3 tohum × 2 yöntem) tohum ortalamaları:

| Senaryo | Bekleme sabit → adaptif (s) | Bekleme iyileşmesi | Kuyruk iyileşmesi | Throughput iyileşmesi |
|---|---|---:|---:|---:|
| `normal` | 24,9 → 25,5 | −%2,4 | −%1,5 | −%0,1 |
| `surge` | 107,7 → 87,2 | **+%19,0** | **+%27,1** | **+%10,2** |
| `side_inflow` | 60,1 → 58,2 | +%3,0 | −%5,9 | +%0,3 |
| `lane_reduction` | 25,6 → 27,3 | −%6,4 | −%4,3 | −%0,5 |

Uçtan uca gecikme (144 plan değişimi): ortalama 2,20 s, p95 2,69 s. Ayrıntılar: [results/comparison.md](results/comparison.md) ve `results/plots/`.

## Klasör yapısı

```
config/config.yaml        merkezi yapılandırma (topic'ler, eşikler, senaryolar, planlar)
data/osm/                 OpenStreetMap kaynak verisi
data/network/, routes/    üretilen SUMO ağı ve rota dosyaları
sim/                      SUMO + TraCI simülasyon, Kafka üreticisi, deney koşucusu, analiz
spark/                    Spark Structured Streaming işi
decision/                 eşik tabanlı karar servisi
common/                   ortak yapılandırma ve ClickHouse yardımcıları
clickhouse/init/          şema (Kafka engine + materialized view)
grafana/                  veri kaynağı ve dashboard provisioning
docs/                     proje raporu (RAPOR.md) ve şekiller
results/                  deney çıktıları
```

## Kullanılan üçüncü taraf yazılımlar

SUMO 1.21 (eclipse-sumo, traci, sumolib), Apache Kafka 3.8 (KRaft), Apache Spark 3.5.1 + spark-sql-kafka,
ClickHouse 24.8, Grafana 11.2 + grafana-clickhouse-datasource 4.4, confluent-kafka-python, PyYAML, pandas, matplotlib.
Harita verisi © OpenStreetMap katkıcıları (ODbL).

## Sorun giderme

* **Dashboard boş:** Grafana'nın sağ üstündeki zaman aralığını koşunun yapıldığı zamana getirin ve `run` değişkenini seçin.
* **`sim` "pipeline bekleniyor" diyor:** Spark ilk açılışta 30–60 s sürebilir; `docker compose logs spark` ile kontrol edin.
* **Plan hiç değişmiyor:** `config/config.yaml` içindeki eşikleri `normal` senaryosu sonuçlarına göre ayarlayın
  (`tls_state` tablosundaki `queue_per_lane` / `avg_wait_s` dağılımına bakın).
* **Bellek yetersiz:** Docker Desktop'a en az 6 GB RAM verin veya `SIM_SPEED` değerini düşürün.
