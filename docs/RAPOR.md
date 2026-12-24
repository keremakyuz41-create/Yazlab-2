# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

## Özet

Sabit zamanlı trafik sinyal planları, talepteki kısa süreli değişimlere uyum sağlayamaz. Bu projede, kavşak verisini akış olarak işleyen ve sinyal planını eşik kurallarıyla değiştiren kapalı döngülü bir sistem geliştirilmiştir. Sistem SUMO, Apache Kafka, Spark Structured Streaming, ClickHouse ve Grafana bileşenlerinden oluşur ve Docker Compose ile tek komutla başlatılır. Kontrol yöntemi, İzmit merkezden alınan gerçek bir yol ağında dört senaryo ve üç rastgele tohumla sabit zamanlı kontrole karşı denenmiştir.

Ani talep artışı senaryosunda ortalama bekleme süresi %19,0, ortalama kuyruk %27,1 azalmış, throughput %10,2 artmıştır. Diğer üç senaryoda etki küçüktür: bekleme süresindeki değişim, %6,4 kötüleşme ile %3,0 iyileşme arasında kalmıştır. Ölçümün üretilmesinden kararın uygulanmasına kadar geçen süre ortalama 2,20 s, 95. yüzdelikte 2,69 s'dir.

## 1. Giriş ve Problem Tanımı

Sabit zamanlı sinyal kontrolünde yeşil süreleri önceden belirlenir ve gün içinde değişmez. Bu yaklaşım talep öngörülebilir olduğunda yeterlidir. Ancak bir yönde trafik aniden arttığında, boş kalan yönlere yeşil verilmeye devam edilirken yoğun yönde kuyruk büyür. Birbirine yakın kavşaklarda sorun tek bir noktada kalmaz, uzayan kuyruk komşu kavşağı da etkileyebilir.

Projenin amacı, makine öğrenmesi veya pekiştirmeli öğrenme kullanmadan, ölçülebilir göstergelere dayanan bir eşik kontrolü geliştirmek ve bunun trafik performansı ile sistem gecikmesine etkisini deneyle ölçmektir. Eşik tabanlı yaklaşımda her kararın nedeni açıkça görülebilir: hangi göstergenin hangi sınırı aştığı ve hangi planın bu yüzden seçildiği kayıt altındadır.

Çalışma üç bölümden oluşur. Önce gerçek bir konumdan simülasyon ağı ve tekrarlanabilir trafik senaryoları hazırlanmıştır. Ardından analiz ve kontrol katmanları birbirinden ayrı, servis tabanlı bir akış mimarisi kurulmuştur. Son olarak iki kontrol yöntemi aynı koşullarda 24 koşuyla karşılaştırılmıştır.

## 2. Seçilen Gerçek Konum

Çalışma alanı Kocaeli'nin İzmit ilçe merkezidir. Alan 29,932–29,950 doğu boylamları ile 40,758–40,768 kuzey enlemleri arasında kalır ve yaklaşık 1,5 km × 1,1 km büyüklüğündedir. Yol geometrisi ve kavşak bağlantıları OpenStreetMap'ten alınmıştır.

Ağdaki sinyalize kavşaklardan en az altı bağlantısı olanlar aday kabul edilmiştir. 450 m yarıçapında en çok komşusu olan kavşak merkez seçilmiş, ona en yakın kavşaklar eklenerek dört kavşaklık bir küme oluşturulmuştur. Seçilen kavşaklar Tablo 1'de ve Şekil 1'de gösterilmiştir.

**Tablo 1.** Kontrol edilen kavşaklar

| Kavşak | Yollar | Konum (K, D) | Bağlantı | Sabit döngü |
|---|---|---|---:|---:|
| 1 – İstanbul-İzmit Yanyolu | Ana yol ve bağlantı yolu | 40,7625; 29,9425 | 11 | 90 s |
| 2 – Salim Dervişoğlu (doğu) | Oramiral Salim Dervişoğlu Caddesi ve yan yol | 40,7618; 29,9445 | 7 | 90 s |
| 3 – Salim Dervişoğlu (batı) | Oramiral Salim Dervişoğlu Caddesi ve bağlantı yolu | 40,7616; 29,9403 | 6 | 90 s |
| 4 – Atatürk / Cumhuriyet Blv. | Atatürk, Cumhuriyet, Gazanfer Bilge ve Şehit Rafet Karacan bulvarları | 40,7653; 29,9406 | 16 | 120 s |

Kavşak 1'in yol adı OpenStreetMap'te tanımlı değildir. Bu kavşak, konumuna göre ekip tarafından adlandırılmıştır.

![Şekil 1. Kontrol edilen dört kavşak (harita verisi © OpenStreetMap katkıcıları)](kavsak_haritasi.png)

## 3. Veri ve Senaryo Hazırlama

### 3.1 Yol ağı

OpenStreetMap verisi, SUMO'nun netconvert aracıyla simülasyon ağına dönüştürülmüştür. Dönüşümde yalnızca binek araçların kullanabildiği yollar tutulmuş, birbirine çok yakın düğümler tek kavşakta birleştirilmiş ve kavşak çevresindeki sinyal noktaları ilgili kavşağa bağlanmıştır.

Sinyal süreleri gerçek saha verisi değildir. Kavşak 1, 2 ve 3'te netconvert'in ürettiği 90 saniyelik programlar kullanılmıştır. Kavşak 4'te ise üretilen program kullanılamaz durumdaydı. Araç, bu kavşaktaki dokuz ayrı dur çizgisini tek sinyal altında birleştirip her birine sırayla yeşil verdiği için döngü 333 saniyeye çıkmıştı.

Bu durum yapılan ilk deneyde fark edilmiştir. Normal trafikte bile ortalama bekleme 154,5 s çıkmış, 300 saniyeden uzun süre hareketsiz kalan araçlar SUMO tarafından ışınlanmıştır (teleport). Kavşak 4 için her yöne bir faz veren ve çakışmayan sağ dönüşleri eş zamanlı geçiren 120 saniyelik bir program tanımlanmış, deneyin tamamı baştan yapılmıştır. Yeni programla sabit planda normal senaryonun beklemesi 24,9 s'ye inmiş ve 24 koşunun hiçbirinde ışınlanma olmamıştır. Bu rapordaki sonuçların tümü ikinci deneye aittir.

### 3.2 Trafik talebi ve senaryolar

Trafik talebi sentetiktir. Araçlar ağın kenarındaki giriş yollarından Poisson sürecine göre gelir ve çıkış yollarından birine yönelir. Şerit sayısı fazla olan yollara daha çok talep atanmıştır. Rotalar duarouter ile hesaplanmıştır. Rastgele sayı üreteci bir tohumla başlatıldığı için aynı tohum her zaman aynı talebi üretir. Tablo 2'deki dört senaryo tanımlanmıştır.

**Tablo 2.** Trafik senaryoları

| Senaryo | Hedef | Zaman aralığı | Tanım |
|---|---|---|---|
| normal | – | Tüm koşu | Dengeli talep, iki araç arası ortalama 2,2 s |
| surge | Kavşak 1 | 600–1400 s | Ana yaklaşıma ek talep, ortalama 2,5 s'de bir araç |
| side_inflow | Kavşak 2 | 300–1500 s | Yan yoldan ek talep, ortalama 3,0 s'de bir araç |
| lane_reduction | Kavşak 3 | 500–1500 s | Ana yaklaşımda hız 2 m/s'ye düşer; talep aralığı 2,0 s |

## 4. Yazılım Mimarisi

Sistem birbirinden bağımsız servislerden oluşur. Ölçüm, gösterge ve kontrol mesajları Kafka topic'leri üzerinden taşınır, böylece bir servis diğerlerinin iç yapısını bilmeden değiştirilebilir. Kapalı döngü dört adımda işler: SUMO'da üretilen ölçüm Kafka'ya yazılır, Spark bunu pencere göstergelerine çevirir, karar servisi plan seçer ve seçilen plan TraCI ile SUMO'ya geri uygulanır (Şekil 2).

Spark hiçbir aşamada plan seçmez. Analiz ve kontrol katmanlarının ayrı tutulması, karar kurallarını akış işini durdurmadan değiştirmeye ve iki katmanı ayrı ayrı sınamaya olanak verir.

![Şekil 2. Sistem mimarisi ve veri akışı](sekil_mimari.png)

Kullanılan topic'ler Tablo 3'te verilmiştir.

**Tablo 3.** Kafka topic'leri

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| traffic.raw | Simülasyon | Spark, ClickHouse | Her saniye, her giriş şeridi için ham ölçüm |
| traffic.metrics | Spark | Karar servisi, ClickHouse | Pencere ve faz grubu başına göstergeler |
| traffic.control | Karar servisi | Simülasyon | Plan değiştirme komutu |
| traffic.tls_state | Karar servisi | ClickHouse | Pencere başına seviye ve plan |
| traffic.events | Simülasyon | ClickHouse | Uygulanan değişim ve gecikmesi |

ClickHouse bu topic'leri doğrudan tüketerek zaman serisi olarak saklar, Grafana da panoyu ClickHouse sorgularıyla oluşturur. Eşikler, pencere boyu, senaryolar ve sinyal planları tek bir yapılandırma dosyasında, topic adları ve bağlantı bilgileri ortam değişkenlerinde tutulur. Sistem bu sayede kod değiştirilmeden başka bir ağla çalıştırılabilir.

Gecikmeyi ölçmek için her mesaj zaman damgası taşır. Ölçümün üretildiği, Spark'ın göstergeyi yayımladığı, kararın verildiği ve planın uygulandığı anlar kaydedilir. Uçtan uca gecikme, penceredeki son ölçümün üretilmesi ile planın SUMO'da uygulanması arasındaki süredir.

## 5. Yöntem: Göstergeler ve Eşik Mantığı

### 5.1 Pencere göstergeleri

Spark, ham ölçümleri olay zamanına göre 10 saniyelik, örtüşmeyen pencerelere ayırır. Geç gelen kayıtlar için 2 saniye beklenir. Göstergeler, kavşağın her faz grubu için ayrı hesaplanır. Faz grubu, yeşili aynı anda alan şeritlerdir. Kuyruk, pencere boyunca duran araç sayısının ortalamasıdır. Ortalama bekleme, araçların birikmiş bekleme süresinin araç sayısına bölümüdür. Hız araç sayısıyla ağırlıklandırılır, doluluk ise şeritlerin yüzde olarak ortalamasıdır.

### 5.2 Yoğunluk seviyeleri

Karar servisi faz gruplarını birleştirip kavşağın seviyesini Tablo 4'teki eşiklerle belirler. Göstergelerden herhangi biri üst eşiğe ulaşırsa seviye HIGH, tümü alt eşiğin altındaysa LOW, diğer durumlarda MEDIUM olur.

**Tablo 4.** Yoğunluk eşikleri

| Gösterge | LOW (altında) | HIGH (ulaştığında) |
|---|---:|---:|
| Şerit başına kuyruk (araç) | 1,0 | 3,0 |
| Ortalama bekleme (s) | 12 | 35 |
| Doluluk (%) | 10 | 28 |

### 5.3 Plan seçimi

Üç tür plan vardır. *fixed* karşılaştırma tabanı olan sabit plandır. *high_balanced* tüm yeşilleri 1,35 katına çıkarır ve yoğunluk yönlere dengeli dağıldığında kullanılır. *prio_k* ise k numaralı faz grubunun yeşilini 1,7 katına çıkarıp diğerlerini 0,8 katına indirir. Yeşil süreleri 8 ile 70 saniye arasında sınırlandırılmıştır. Bütün planlar aynı faz sırasını kullandığı ve geçişte bulunulan faz korunduğu için plan değişimi çakışan yeşil oluşturmaz.

Karar servisi, bir kavşağın tüm faz gruplarına ait veriler geldiğinde Şekil 3'teki akışı çalıştırır.

Kararsız geçişleri azaltmak için üç önlem alınmıştır. Ardışık pencere koşulu, anlık dalgalanmaların plan değiştirmesini önler. Histerezis, HIGH seviyesinden çıkmak için göstergelerin eşiğin %20 altına inmesini şart koşarak eşik çevresinde gidip gelmeyi engeller. İki plan değişimi arasında en az 60 saniye olması ise planların art arda değişmesini sınırlar. Bu süreler simülasyon zamanıdır.

![Şekil 3. Karar servisinin akış şeması](sekil_karar.png)

## 6. Deneysel Tasarım

Dört senaryonun her biri üç tohumla (11, 22, 33) ve iki kontrol yöntemiyle çalıştırılmış, toplam 24 koşu yapılmıştır. Her koşu 1800 simülasyon saniyesi sürmüş, simülasyon gerçek zamandan 10 kat hızlı yürütülmüştür. Karşılaştırmanın adil olması için aynı senaryo ve tohumda iki yöntem de aynı rota dosyasını, aynı süreyi ve aynı başlangıç koşullarını kullanmıştır.

Bekleme, seyahat süresi, zaman kaybı, hız ve duruş ortalamaları yola çıkan bütün araçları kapsar. Koşu bittiğinde hâlâ yolda olan araçlar da hesaba katılmıştır, aksi halde en çok bekleyen araçlar ortalamanın dışında kalırdı. Throughput yalnızca varışını tamamlayan araçlardan hesaplanmıştır. Kuyruk, kontrol edilen dört kavşağın ortalamasıdır.

Koşuların geçerliliği ayrıca denetlenmiştir. Her koşu 57.600 ham kayıt üretmiş, hiçbirinde veri akışında 1 saniyeden uzun boşluk oluşmamıştır.

## 7. Sonuçlar

### 7.1 Trafik metrikleri

Tablo 5, üç tohumun ortalamasını sabit → adaptif biçiminde verir. Parantez içindeki yüzde iyileşmeyi gösterir, eksi değer adaptif kontrolün daha kötü olduğu anlamına gelir.

**Tablo 5.** Sabit ve adaptif kontrolün karşılaştırması (üç tohum ortalaması)

| Metrik | normal | surge | side_inflow | lane_reduction |
|---|---:|---:|---:|---:|
| Ort. bekleme süresi (s) | 24,9 → 25,5 (−%2,4) | 107,7 → 87,2 (+%19,0) | 60,1 → 58,2 (+%3,0) | 25,6 → 27,3 (−%6,4) |
| Ort. kuyruk (araç/kavşak) | 1,91 → 1,94 (−%1,5) | 13,21 → 9,63 (+%27,1) | 3,04 → 3,21 (−%5,9) | 2,11 → 2,20 (−%4,3) |
| Ort. seyahat süresi (s) | 201,1 → 201,5 (−%0,2) | 292,2 → 277,2 (+%5,2) | 263,0 → 260,6 (+%0,9) | 201,9 → 203,4 (−%0,7) |
| Ort. zaman kaybı (s) | 61,0 → 61,5 (−%0,9) | 170,5 → 150,8 (+%11,6) | 114,0 → 111,7 (+%2,1) | 62,2 → 64,0 (−%2,8) |
| Ort. duruş sayısı | 0,93 → 0,93 (−%0,2) | 3,19 → 2,86 (+%10,4) | 2,04 → 1,96 (+%4,1) | 0,96 → 0,97 (−%0,6) |
| Throughput (araç/saat) | 1286 → 1285 (−%0,1) | 1537 → 1693 (+%10,2) | 1611 → 1615 (+%0,3) | 1411 → 1404 (−%0,5) |
| Ort. hız (m/s) | 9,88 → 9,85 (−%0,2) | 6,16 → 6,81 (+%10,5) | 8,10 → 8,18 (+%0,9) | 9,77 → 9,67 (−%1,0) |

En belirgin fark surge senaryosundadır. Burada yedi metriğin tamamı iyileşmiştir. Diğer senaryolarda seyahat süresi ve throughput farkı %1'in altındadır.

![Şekil 4. Ortalama bekleme süresi (hata çubukları tohumlar arası standart sapmadır)](../results/plots/avg_waiting_time_s.png)

![Şekil 5. Kontrol edilen kavşaklarda ortalama kuyruk](../results/plots/avg_queue_veh.png)

![Şekil 6. Adaptif kontrolün sabit kontrole göre yüzde iyileşmesi](../results/plots/improvement_pct.png)

Üç tohum az olduğu için tek tek sonuçlara da bakılmalıdır. Tablo 6'da görüldüğü gibi surge senaryosunda iyileşme her tohumda vardır. side_inflow senaryosunda iki tohumda iyileşme, birinde kötüleşme görülür. lane_reduction senaryosunda ise üç tohumda da küçük bir kötüleşme vardır.

**Tablo 6.** Tohumlara göre ortalama bekleme süresi (sabit → adaptif, s)

| Senaryo | Tohum 11 | Tohum 22 | Tohum 33 |
|---|---:|---:|---:|
| normal | 25,7 → 25,5 | 25,6 → 27,7 | 23,4 → 23,4 |
| surge | 101,6 → 82,4 | 109,0 → 95,4 | 112,4 → 83,9 |
| side_inflow | 58,0 → 53,4 | 60,9 → 58,2 | 61,3 → 63,2 |
| lane_reduction | 26,7 → 27,8 | 25,2 → 25,9 | 24,9 → 28,1 |

### 7.2 Sistem metrikleri

Deney boyunca 144 plan değişimi uygulanmıştır. Tablo 7'deki uçtan uca gecikme değerleri bu değişimlerin tamamından hesaplanmıştır. En yüksek gecikme ile ortalama arasındaki fark 0,6 saniyenin altındadır, yani sistem deney süresince kararlı çalışmıştır. Koşu başına değerler proje deposundaki results/system_metrics.csv dosyasındadır.

**Tablo 7.** Sistem metrikleri

| Metrik | Değer |
|---|---:|
| Uçtan uca gecikme, ortalama | 2,20 s |
| Uçtan uca gecikme, 95. yüzdelik | 2,69 s |
| Uçtan uca gecikme, en yüksek | 2,78 s |
| Üretilen kayıt | yaklaşık 320 kayıt/s |
| Spark'ın işlediği kayıt, ortalama | 735 kayıt/s |
| Spark mikro-batch süresi, ortalama | 0,45 s |
| Veri akışındaki en uzun boşluk | 1 s |

### 7.3 Gerçek zamanlı pano

Grafana panosu dört kavşağın son durumunu, kuyruk ve bekleme grafiklerini, her kavşağın aktif planını ve yoğunluk seviyesini zaman ekseninde gösterir. Şekil 7, surge senaryosunun adaptif koşusuna (tohum 11) aittir.

![Şekil 7. Grafana panosu: kavşakların durumu, kuyruk, bekleme, aktif plan ve seviye](sekil_grafana.png)

Talep artışı simülasyonun 600. saniyesinde başlar. Kavşak 1'de kuyruk büyüdükçe seviye HIGH'a çıkmış, karar servisi prio_0 planına geçmiş ve bu planı kısa bir kesinti dışında koşunun sonuna kadar korumuştur. Kavşak 2 ve 3 yoğunlaşmadığı için sabit planda kalmıştır. Bu koşuda 17 plan değişimi uygulanmış, uçtan uca gecikme ortalama 2,70 s olmuştur.

## 8. Tartışma

**Adaptif kontrol nerede işe yaradı?** surge senaryosundaki kazanç, ek talebin geldiği Kavşak 1'den kaynaklanmaktadır. Bu kavşakta ortalama kuyruk 45,4 araçtan 30,6 araca inmiştir. Talep tek yönde yoğunlaştığı için o yöne daha uzun yeşil veren öncelik planı doğrudan sorunu hedef almıştır. Gerçek kazanç tablodakinden büyük de olabilir. Sabit planda koşu bittiğinde sırasıyla 64, 43 ve 9 araç kuyruk yüzünden ağa hiç girememiştir, adaptif kontrolde bu sayı sıfırdır. Ağa giremeyen araçlar bekleme ortalamasına dahil değildir.

**Nerede işe yaramadı?** normal ve lane_reduction senaryolarında bekleme sırasıyla %2,4 ve %6,4 artmıştır. Bu senaryolarda plan değişimlerinin neredeyse tamamı Kavşak 4'te gerçekleşmiştir. Trafik akarken bir yöne öncelik vermek diğer yönlerin yeşilini kısaltmakta ve toplamda fayda sağlamamaktadır. side_inflow senaryosunda da benzer bir etki görülür: Kavşak 4 sürenin %49'unda sabit plan dışında kalmış, buradaki ortalama bekleme 24,6 s'den 29,9 s'ye çıkmıştır.

**Senaryoların sınırı.** lane_reduction senaryosunda hızı düşürülen Kavşak 3 neredeyse hiç HIGH seviyesine çıkmamış ve hiç plan değiştirmemiştir. Senaryo, hedeflediği kavşağı yeterince zorlamamaktadır. Bu nedenle sonuçlarından adaptif kontrolün kapasite azalmasına karşı etkisiz olduğu çıkarılamaz.

**Gecikmenin etkisi.** Simülasyon 10 kat hızlı çalıştığı için 2,2 saniyelik gecikme yaklaşık 22 simülasyon saniyesine karşılık gelir. Yoğunluğun üç pencere, yani 30 saniye sürmesi koşulu da eklendiğinde sistem yeni bir yoğunluğa yaklaşık 50 simülasyon saniyesinde tepki verir. Gerçek zamanlı bir kurulumda gecikmenin payı daha küçük olurdu ve tepki süresini asıl olarak ardışık pencere koşulu belirlerdi.

**Sınırlılıklar.** Trafik talebi sentetiktir ve sinyal süreleri gerçek saha verisi değildir. Eşikler elle belirlenmiş ve bütün kavşaklarda aynı kullanılmıştır. Senaryo başına üç tohum, farkların istatistiksel anlamlılığını sınamak için azdır. Karar döngüsü gerçek zamanlı çalıştığı için adaptif koşular aynı tohumla birebir tekrarlanmaz. surge senaryosu tohum 11 ile üç kez daha koşulduğunda ortalama bekleme 82,4 s yerine 83,3 s ile 89,1 s arasında çıkmış, üç koşuda da sabit planın 101,6 saniyelik değerinin altında kalmıştır. Spark tek düğümde çalıştırıldığından sistemin daha büyük ağlardaki ölçeklenmesi ölçülmemiştir.

## 9. Sonuç

Bu projede, gerçek bir yol ağında dört bağlantılı kavşağı izleyen ve sinyal planını eşik kurallarıyla değiştiren kapalı döngülü bir sistem kurulmuş ve sabit zamanlı kontrolle karşılaştırılmıştır.

Deneyler, eşik tabanlı kontrolün her koşulda değil, belirli bir koşulda işe yaradığını göstermektedir. Talep tek yönde aniden arttığında bekleme %19,0, kuyruk %27,1 azalmış ve bu kazanç üç tohumda da görülmüştür. Trafik zaten rahat akarken plan değiştirmek fayda sağlamamıştır. Yan yoldan katılımda ise net bir sonuç elde edilememiştir.

Çalışma, karşılaştırma tabanının önemini de göstermiştir. Kavşak 4'ün hatalı programıyla yapılan ilk deney yanıltıcı sonuçlar vermiştir. Adaptif bir yöntem değerlendirilmeden önce sabit planın makul olduğundan emin olunmalıdır.

Sonraki adımda eşiklerin kavşak bazında ayarlanması, komşu kavşakların planlarının birbiriyle eşgüdümlü seçilmesi, lane_reduction senaryosunun daha yoğun bir kavşağa taşınması ve sistemin gerçek sayım verisiyle denenmesi önerilir.

## Kaynaklar ve Kullanılan Yazılımlar

1. P. A. Lopez ve diğerleri, "Microscopic Traffic Simulation using SUMO", IEEE International Conference on Intelligent Transportation Systems (ITSC), 2018.
2. OpenStreetMap katkıcıları, harita verisi, ODbL lisansı. https://www.openstreetmap.org/copyright
3. Eclipse SUMO 1.21 (TraCI, sumolib, netconvert, duarouter). https://sumo.dlr.de/docs/
4. Apache Kafka 3.8. https://kafka.apache.org/documentation/
5. Apache Spark 3.5.1, Structured Streaming. https://spark.apache.org/docs/3.5.1/
6. ClickHouse 24.8. https://clickhouse.com/docs
7. Grafana 11.2 ve ClickHouse veri kaynağı eklentisi 4.4. https://grafana.com/docs/
8. Docker Compose. https://docs.docker.com/compose/
9. Python kütüphaneleri: confluent-kafka, PyYAML, pandas, matplotlib.
