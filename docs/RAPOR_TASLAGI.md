# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi – Proje Raporu (TASLAK)

> Bu taslak dokümandaki (Bölüm 9) zorunlu başlıkları içerir. `[...]` ile işaretli yerler deneyler
> çalıştırıldıktan sonra `results/comparison.md` ve `results/plots/` çıktılarıyla doldurulmalıdır.
> Rapor ekip tarafından kendi cümleleriyle son haline getirilmelidir.

## Özet
Sabit zamanlı sinyal planlarının kısa süreli talep değişimlerine uyum sağlayamaması problemine karşı; SUMO, Kafka,
Spark Structured Streaming, ClickHouse ve Grafana'dan oluşan, Docker Compose ile tek komutla başlatılan bir akış
işleme altyapısı ve bunun üzerinde çalışan eşik tabanlı adaptif kontrol geliştirilmiştir. Gerçek bir konumdan
(İzmit merkez) alınan ağda 4 senaryo × 3 tohum ile sabit ve adaptif kontrol karşılaştırılmış;
ortalama bekleme süresinde [...]%, kuyrukta [...]% değişim gözlenmiştir. Ortalama uçtan uca gecikme [...] ms'dir.

## 1. Giriş ve Problem Tanımı
- Sabit zamanlı kontrolün sınırları; bağlantılı kavşaklarda kuyruk yayılımı.
- Amaç: ML/RL kullanmadan, ölçülebilir göstergelere dayalı eşik kontrolü; trafik performansına ve sistem gecikmesine etkisinin ölçülmesi.
- Katkılar: (i) yeniden üretilebilir, modüler akış mimarisi, (ii) analiz/kontrol katman ayrımı, (iii) deneysel karşılaştırma.

## 2. Seçilen Gerçek Konum
- İzmit merkez, Kocaeli; sınır kutusu 29.932,40.758 – 29.950,40.768 (≈1.5 km × 1.1 km).
- Kaynak: OpenStreetMap (ODbL), OSM API v0.6.
- Seçilen kavşaklar: `data/network/selected_tls.json` → [kavşak ID'leri, cadde adları, giriş sayıları tablosu]
- [Harita ekran görüntüsü: sumo-gui / netedit üzerinde seçili kavşaklar işaretlenmiş]

## 3. Veri ve Senaryo Hazırlama
- netconvert parametreleri ve gerekçeleri (binek araç filtresi, sinyal tahmini/birleştirme, kavşak birleştirme).
- Sentetik talep: kenar yollar arası Poisson geliş (ortalama aralık 2.2 s), duarouter ile rotalama, tohum ile tekrarlanabilirlik.
- Senaryolar: normal, surge, side_inflow, lane_reduction (README'deki tablo).
- Adillik: aynı rota dosyası, aynı süre (1800 s), aynı SUMO tohumu her iki kontrol yönteminde.

## 4. Yazılım Mimarisi
- [Mimari diyagram – README'deki mermaid diyagramının ekip tarafından çizilmiş hali]
- Servisler: sim (SUMO+TraCI+üretici), Kafka (KRaft), Spark, karar servisi, ClickHouse, Grafana.
- Topic tablosu ve mesaj şemaları (README).
- Yapılandırma: `config/config.yaml` + `.env`; başka ağa taşınabilirlik.
- Uçtan uca gecikme ölçümü: `produced_ts_ms` → `spark_emit_ts_ms` → `decision_ts_ms` → `applied_ts_ms`.

## 5. Yöntem – Göstergeler ve Threshold Mantığı
- Spark: 10 s olay-zamanı tumbling pencere, 2 s watermark, faz grubu bazında kuyruk / bekleme / hız / doluluk formülleri.
- Seviyeler ve eşik tablosu, histerezis (%20), ardışık pencere koşulları (3 HIGH / 4 normal), minimum kontrol aralığı (60 s).
- Plan kütüphanesi: fixed, high_balanced, prio_k; güvenli geçiş (aynı faz dizisi).
- [Karar akış şeması]

## 6. Deneysel Tasarım
- 4 senaryo × 3 tohum (11, 22, 33) × 2 yöntem = 24 koşu; simülasyon süresi 1800 s; hız çarpanı 10.
- Metrikler (Bölüm 8 tablosu).

## 7. Sonuçlar
### 7.1 Trafik metrikleri
[results/comparison.md tablosu]
[plots/avg_waiting_time_s.png, plots/avg_queue_veh.png, plots/avg_travel_time_s.png, plots/throughput_veh_h.png]
### 7.2 Yüzde iyileşme
[plots/improvement_pct.png]
### 7.3 Sistem metrikleri
[system_metrics.csv: uçtan uca gecikme ort/p95, Spark kayıt/s, mikro-batch süresi, veri sürekliliği]
### 7.4 Dashboard
[Grafana ekran görüntüleri – sonuçların tek kanıtı olarak değil, tamamlayıcı olarak]

## 8. Tartışma
- Adaptif kontrolün hangi senaryoda daha faydalı olduğu, nerede etkisiz/olumsuz kaldığı ve nedenleri.
- Gecikmenin karar kalitesine etkisi (pencere boyu + watermark + ardışık pencere koşulu).
- Sınırlılıklar: sentetik talep, eşiklerin elle ayarlanması, tek düğümlü Spark, plan kütüphanesinin sınırlı olması.
- Gelecek çalışma: koordineli (yeşil dalga) planlar, eşiklerin otomatik kalibrasyonu, gerçek sayım verisi.

## 9. Sonuç

## Kaynaklar ve Kullanılan Yazılımlar
- SUMO – Lopez et al., "Microscopic Traffic Simulation using SUMO", IEEE ITSC 2018.
- Apache Kafka, Apache Spark Structured Streaming, ClickHouse, Grafana dokümantasyonları.
- OpenStreetMap katkıcıları, ODbL.
