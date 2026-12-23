# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi – Proje Raporu (TASLAK)

> Bu taslak dokümandaki (Bölüm 9) zorunlu başlıkları ve 24 koşuluk deneyin sonuçlarını içerir.
> Metin, teslimden önce ekip tarafından gözden geçirilip son haline getirilmelidir.

## Özet
Sabit zamanlı sinyal planlarının kısa süreli talep değişimlerine uyum sağlayamaması problemine karşı; SUMO, Kafka,
Spark Structured Streaming, ClickHouse ve Grafana'dan oluşan, Docker Compose ile tek komutla başlatılan bir akış
işleme altyapısı ve bunun üzerinde çalışan eşik tabanlı adaptif kontrol geliştirilmiştir. İzmit merkezden alınan
ağda 4 senaryo × 3 tohum ile sabit ve adaptif kontrol karşılaştırılmıştır. Ani talep artışında (surge) ortalama
bekleme %19,0, kuyruk %27,1 azalmış, throughput %10,2 artmıştır. Diğer senaryolarda etki küçüktür (bekleme −%6,4 ile
+%3,0 arası; eksi değer adaptifin daha kötü olduğunu gösterir). Uçtan uca gecikme ortalama 2,20 s, p95 2,69 s'dir.

## 1. Giriş ve Problem Tanımı
- Sabit zamanlı kontrolün sınırları; bağlantılı kavşaklarda kuyruk yayılımı.
- Amaç: ML/RL kullanmadan, ölçülebilir göstergelere dayalı eşik kontrolü; trafik performansına ve sistem gecikmesine etkisinin ölçülmesi.
- Katkılar: (i) yeniden üretilebilir, modüler akış mimarisi, (ii) analiz/kontrol katman ayrımı, (iii) deneysel karşılaştırma.

## 2. Seçilen Gerçek Konum
- İzmit merkez, Kocaeli; sınır kutusu 29.932,40.758 – 29.950,40.768 (≈1.5 km × 1.1 km).
- Kaynak: OpenStreetMap (ODbL), OSM API v0.6.

| Kavşak | Yollar | Konum (K, D) | Kontrol edilen bağlantı | Sabit döngü |
|---|---|---|---:|---:|
| 1 – İstanbul-İzmit Yanyolu* | ana yol + bağlantı yolu | 40.7625, 29.9425 | 11 | 90 s |
| 2 – Salim Dervişoğlu (doğu) | Oramiral Salim Dervişoğlu Cad. + yan yol | 40.7618, 29.9445 | 7 | 90 s |
| 3 – Salim Dervişoğlu (batı) | Oramiral Salim Dervişoğlu Cad. + bağlantı yolu | 40.7616, 29.9403 | 6 | 90 s |
| 4 – Atatürk / Cumhuriyet Blv. | Atatürk, Cumhuriyet, Gazanfer Bilge, Şehit Rafet Karacan Bulvarları | 40.7653, 29.9406 | 16 | 120 s |

\* Kavşak 1'in yol adı OpenStreetMap'te tanımlı değildir; konumuna göre ekip tarafından adlandırılmıştır.

![Kontrol edilen kavşaklar](kavsak_haritasi.png)

## 3. Veri ve Senaryo Hazırlama
- netconvert parametreleri ve gerekçeleri (binek araç filtresi, sinyal tahmini/birleştirme, kavşak birleştirme).
- Sinyal süreleri gerçek saha verisi değildir. Kavşak 1–3'te netconvert'in ürettiği programlar kullanılmıştır.
- Kavşak 4 düzeltmesi: netconvert 9 ayrı dur çizgisini tek sinyalde birleştirip sırayla yeşil verdiği için döngü 333 s
  olmuş; ilk denemede normal trafikte bile ortalama bekleme 154,5 s çıkmış ve araçlar SUMO'nun 300 s sınırı nedeniyle
  ışınlanmıştır (teleport). Yerine her yöne bir faz veren, çakışmayan sağ dönüşleri eş zamanlı geçiren 120 s'lik program
  tanımlanmış (`network.tls_programs`), tüm deney baştan yapılmıştır. Sabit planda normal senaryo beklemesi 24,9 s'ye inmiş,
  24 koşunun hiçbirinde ışınlanma olmamıştır.
- Sentetik talep: kenar yollar arası Poisson geliş (ortalama aralık 2.2 s; lane_reduction için 2.0 s), duarouter ile rotalama, tohum ile tekrarlanabilirlik.
- Senaryolar: normal, surge (Kavşak 1), side_inflow (Kavşak 2), lane_reduction (Kavşak 3) – README'deki tablo.
- Adillik: aynı rota dosyası, aynı süre (1800 s), aynı SUMO tohumu her iki kontrol yönteminde.

## 4. Yazılım Mimarisi
Sistem birbirinden bağımsız servislerden oluşur; ölçüm, gösterge ve kontrol mesajları Kafka topic'leri üzerinden taşınır. Böylece bir
servis diğerlerinin iç yapısını bilmeden değiştirilebilir. Kapalı döngü şu sırayla işler: SUMO'da üretilen ölçüm Kafka'ya
yazılır, Spark bunu pencere göstergelerine çevirir, karar servisi plan seçer ve seçilen plan TraCI ile SUMO'ya geri uygulanır.

```mermaid
flowchart LR
    OSM[OpenStreetMap] -->|netconvert| SUMO[SUMO]
    SUMO <-->|TraCI| SIM[Python üretici ve<br/>plan uygulayıcı]
    SIM -->|traffic.raw| K1[(Kafka)]
    K1 --> SP[Spark Structured Streaming<br/>10 s pencere]
    SP -->|traffic.metrics| K2[(Kafka)]
    K2 --> DEC[Karar servisi<br/>eşik + histerezis]
    DEC -->|traffic.control| SIM
    K1 --> CH[(ClickHouse)]
    K2 --> CH
    DEC -->|traffic.tls_state| CH
    SIM -->|traffic.events| CH
    CH --> G[Grafana]
```

Şekilde Kafka, okunabilirlik için iki kez gösterilmiştir; sistemde tek bir Kafka sunucusu vardır ve bütün topic'ler onun
üzerindedir. Spark hiçbir aşamada plan seçmez; analiz ve kontrol katmanları bu şekilde ayrı tutulmuştur.

- Servisler: sim (SUMO+TraCI+üretici), Kafka (KRaft), Spark, karar servisi, ClickHouse, Grafana.
- Topic tablosu ve mesaj şemaları (README).
- Yapılandırma: `config/config.yaml` + `.env`; başka ağa taşınabilirlik.
- Uçtan uca gecikme ölçümü: `produced_ts_ms` → `spark_emit_ts_ms` → `decision_ts_ms` → `applied_ts_ms`.

## 5. Yöntem – Göstergeler ve Threshold Mantığı
- Spark: 10 s olay-zamanı tumbling pencere, 2 s watermark, faz grubu bazında kuyruk / bekleme / hız / doluluk formülleri.
- Seviyeler ve eşik tablosu, histerezis (%20), ardışık pencere koşulları (3 HIGH / 4 normal), minimum kontrol aralığı (60 s).
- Plan kütüphanesi: fixed, high_balanced, prio_k; güvenli geçiş (aynı faz dizisi).

Karar servisi, bir kavşağın tüm faz grupları için pencere verisi geldiğinde aşağıdaki akışı çalıştırır:

```mermaid
flowchart TD
    A[Yeni pencere göstergeleri] --> B[Şerit başına kuyruk, bekleme ve<br/>doluluktan seviye belirle]
    B --> C{Seviye HIGH mı?<br/>çıkışta %20 histerezis}
    C -->|Evet| D{3 ardışık pencere<br/>oldu mu?}
    D -->|Hayır| Z[Planı koru]
    D -->|Evet| E{En yoğun faz grubunun<br/>kuyruk payı ≥ %45 mi?}
    E -->|Evet| F[Hedef: prio_k]
    E -->|Hayır| G[Hedef: high_balanced]
    C -->|Hayır| H{4 ardışık pencere oldu mu ve<br/>aktif plan fixed dışında mı?}
    H -->|Hayır| Z
    H -->|Evet| I[Hedef: fixed]
    F --> J{Hedef aktif plandan farklı mı ve<br/>son değişimden 60 s geçti mi?}
    G --> J
    I --> J
    J -->|Hayır| Z
    J -->|Evet| K[traffic.control'e komut gönder]
```

Ardışık pencere koşulu anlık dalgalanmaların plan değiştirmesini önler. Histerezis, eşik çevresinde gidip gelmeyi; 60 s'lik
alt sınır ise planların art arda değişmesini engeller. Süreler simülasyon zamanıdır.

## 6. Deneysel Tasarım
- 4 senaryo × 3 tohum (11, 22, 33) × 2 yöntem = 24 koşu; simülasyon süresi 1800 s; hız çarpanı 10.
- Trafik ortalamaları yola çıkan tüm araçları kapsar (koşu sonunda yolda kalanlar dahil); throughput yalnızca varanlardan hesaplanır.
- Geçerlilik: her koşu 57.600 ham kayıt üretmiş, en büyük veri boşluğu 1 s olmuştur.

## 7. Sonuçlar
### 7.1 Trafik metrikleri (3 tohum ortalaması)

| Senaryo | Metrik | Sabit | Adaptif | İyileşme % |
|---|---|---:|---:|---:|
| normal | Ort. bekleme süresi (s) | 24.917 | 25.517 | -2.41 |
| normal | Ort. kuyruk (araç/kavşak) | 1.913 | 1.941 | -1.48 |
| normal | Ort. seyahat süresi (s) | 201.053 | 201.527 | -0.24 |
| normal | Ort. zaman kaybı (s) | 61.003 | 61.543 | -0.89 |
| normal | Ort. duruş sayısı | 0.929 | 0.931 | -0.22 |
| normal | Throughput (araç/saat) | 1286.0 | 1285.333 | -0.05 |
| normal | Ort. hız (m/s) | 9.878 | 9.853 | -0.25 |
| surge | Ort. bekleme süresi (s) | 107.673 | 87.223 | 18.99 |
| surge | Ort. kuyruk (araç/kavşak) | 13.209 | 9.628 | 27.11 |
| surge | Ort. seyahat süresi (s) | 292.2 | 277.157 | 5.15 |
| surge | Ort. zaman kaybı (s) | 170.493 | 150.75 | 11.58 |
| surge | Ort. duruş sayısı | 3.189 | 2.856 | 10.44 |
| surge | Throughput (araç/saat) | 1536.667 | 1692.667 | 10.15 |
| surge | Ort. hız (m/s) | 6.16 | 6.807 | 10.51 |
| side_inflow | Ort. bekleme süresi (s) | 60.067 | 58.243 | 3.04 |
| side_inflow | Ort. kuyruk (araç/kavşak) | 3.037 | 3.215 | -5.87 |
| side_inflow | Ort. seyahat süresi (s) | 263.023 | 260.58 | 0.93 |
| side_inflow | Ort. zaman kaybı (s) | 114.033 | 111.673 | 2.07 |
| side_inflow | Ort. duruş sayısı | 2.041 | 1.958 | 4.08 |
| side_inflow | Throughput (araç/saat) | 1610.667 | 1615.333 | 0.29 |
| side_inflow | Ort. hız (m/s) | 8.101 | 8.177 | 0.94 |
| lane_reduction | Ort. bekleme süresi (s) | 25.63 | 27.26 | -6.36 |
| lane_reduction | Ort. kuyruk (araç/kavşak) | 2.113 | 2.203 | -4.29 |
| lane_reduction | Ort. seyahat süresi (s) | 201.907 | 203.363 | -0.72 |
| lane_reduction | Ort. zaman kaybı (s) | 62.247 | 64.01 | -2.83 |
| lane_reduction | Ort. duruş sayısı | 0.96 | 0.966 | -0.62 |
| lane_reduction | Throughput (araç/saat) | 1410.667 | 1404.0 | -0.47 |
| lane_reduction | Ort. hız (m/s) | 9.767 | 9.672 | -0.97 |

Pozitif değer adaptifin daha iyi olduğunu gösterir.

![Bekleme](../results/plots/avg_waiting_time_s.png)
![Kuyruk](../results/plots/avg_queue_veh.png)
![Seyahat süresi](../results/plots/avg_travel_time_s.png)
![Throughput](../results/plots/throughput_veh_h.png)

Bekleme süresinin tohumlara göre değişimi (sabit → adaptif, s):

| Senaryo | Tohum 11 | Tohum 22 | Tohum 33 |
|---|---|---|---|
| normal | 25,7 → 25,5 | 25,6 → 27,7 | 23,4 → 23,4 |
| surge | 101,6 → 82,4 | 109,0 → 95,4 | 112,4 → 83,9 |
| side_inflow | 58,0 → 53,4 | 60,9 → 58,2 | 61,3 → 63,2 |
| lane_reduction | 26,7 → 27,8 | 25,2 → 25,9 | 24,9 → 28,1 |

### 7.2 Yüzde iyileşme
![İyileşme](../results/plots/improvement_pct.png)

### 7.3 Sistem metrikleri

| Metrik | Değer |
|---|---:|
| Uçtan uca gecikme (144 plan değişimi) ort. / p95 / en yüksek | 2200 / 2691 / 2776 ms |
| Üretilen kayıt/s | ≈320 |
| Spark işlenen kayıt/s ort. / en yüksek | 735,2 / 1411,8 |
| Spark ortalama mikro-batch süresi | 447 ms |
| En büyük veri boşluğu | 1 s |

Koşu bazında değerler: `results/system_metrics.csv`.

### 7.4 Dashboard
Aşağıdaki görüntü surge senaryosunun adaptif koşusuna (tohum 11) aittir. Pano, dört kavşağın son durumunu, kuyruk ve bekleme
grafiklerini, her kavşağın aktif planını ve yoğunluk seviyesini zaman ekseninde gösterir.

![Grafana panosu](grafana_surge_s11_adaptif.png)

Talep artışı simülasyonun 600. saniyesinde başlar. Kavşak 1'de kuyruk büyüdükçe seviye HIGH'a çıkmakta, karar servisi `prio_0`
planına geçmekte ve bu planı koşunun sonuna kadar büyük ölçüde korumaktadır. Kavşak 2 ve 3 yoğunlaşmadığı için sabit planda
kalmıştır. Bu koşuda 17 plan değişimi uygulanmış, uçtan uca gecikme ortalama 2,70 s olmuştur. Karşılaştırma sonuçları bu
görüntüye değil, 7.1 ve 7.2'deki tablo ve grafiklere dayanır.

## 8. Tartışma
- **Surge:** iyileşme 3 tohumda da görülmüştür. Kazanç, talebin geldiği Kavşak 1'dedir: ortalama kuyruk 45,4'ten 30,6 araca
  inmiştir. Sabit planda ağa hiç giremeyen araçlar (64 / 43 / 9) adaptifte 0'dır; bu araçlar bekleme ortalamasına
  girmediği için sabit planın gerçek durumu tablodakinden daha kötüdür.
- **Side_inflow:** bekleme biraz azalmış, kuyruk artmıştır ve sonuç tohuma göre değişmektedir; net bir etki yoktur.
  Kavşak 4 sürenin %49'unda sabit dışı plandadır ve oradaki pencere bekleme ortalaması 24,6'dan 29,9 s'ye çıkmıştır.
- **Normal ve lane_reduction:** adaptif biraz daha kötüdür (−%2,4 ve −%6,4). Kapasite azalması uygulanan Kavşak 3 hemen
  hiç HIGH seviyesine çıkmamış ve plan değiştirmemiştir; bu senaryo hedef kavşağı yeterince zorlamamaktadır. Plan
  değişimlerinin neredeyse tamamı Kavşak 4'tedir.
- **Gecikme:** simülasyon 10 kat hızlı çalıştığından 2,2 s'lik gecikme yaklaşık 22 simülasyon saniyesine karşılık gelir.
  10 s pencere ve 3 ardışık HIGH koşulu da eklenince tepki, yoğunluğun başlamasından en az 30–50 s sonra gelir.
- **Sınırlılıklar:** sentetik talep, gerçek olmayan sinyal süreleri, elle ayarlanan eşikler, senaryo başına 3 tohum
  (istatistiksel anlamlılık testi için az), tek düğümlü Spark, sınırlı plan kütüphanesi.
- **Gelecek çalışma:** Kavşak 4 için ayrı eşikler, koordineli (yeşil dalga) planlar, eşiklerin otomatik kalibrasyonu, gerçek sayım verisi.

## 9. Sonuç
Bu projede, İzmit merkezden alınan gerçek bir yol ağında dört bağlantılı kavşağı izleyen ve sinyal planını eşik kurallarıyla
değiştiren kapalı döngülü bir sistem kurulmuştur. Ölçümün SUMO'da üretilmesinden kararın uygulanmasına kadar olan zincir, 24
koşu boyunca en fazla 1 s'lik veri boşluğuyla çalışmış; uçtan uca gecikme ortalama 2,20 s olmuştur.

Deneyler, eşik tabanlı kontrolün her koşulda değil, belirli bir koşulda işe yaradığını göstermektedir. Talep tek bir yönde
aniden arttığında bekleme %19,0, kuyruk %27,1 azalmış ve bu kazanç üç tohumda da görülmüştür. Trafik zaten rahat akarken plan
değiştirmek fayda sağlamamış, normal ve lane_reduction senaryolarında bekleme biraz artmıştır. Yan yoldan katılımda ise net bir
sonuç elde edilememiştir.

Çalışmanın bir diğer çıkarımı, karşılaştırma tabanının önemidir. Kavşak 4'ün hatalı sinyal programı düzeltilmeden yapılan ilk
deneyde sonuçlar yanıltıcı çıkmıştır. Adaptif bir yöntemi değerlendirmeden önce sabit planın makul olduğundan emin olunmalıdır.
Bulgular sentetik talebe ve senaryo başına üç tohuma dayandığı için gerçek trafiğe doğrudan genellenemez. Sonraki adım olarak
eşiklerin kavşak bazında ayarlanması ve gerçek sayım verisiyle deneme yapılması önerilir.

## Kaynaklar ve Kullanılan Yazılımlar
- SUMO – Lopez et al., "Microscopic Traffic Simulation using SUMO", IEEE ITSC 2018.
- Apache Kafka, Apache Spark Structured Streaming, ClickHouse, Grafana dokümantasyonları.
- OpenStreetMap katkıcıları, ODbL.
