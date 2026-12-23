# Deney Sonuçları (otomatik üretildi)

Koşu sayısı: 24  |  Tohumlar: [11, 22, 33]

## Sabit zamanlı vs adaptif (tohum ortalamaları)

| Senaryo | Metrik | Sabit | Adaptif | İyileşme % |
|---|---|---:|---:|---:|
| lane_reduction | Ort. bekleme süresi (s) | 25.63 | 27.26 | -6.36 |
| lane_reduction | Ort. kuyruk (araç/kavşak) | 2.113 | 2.203 | -4.29 |
| lane_reduction | Ort. seyahat süresi (s) | 201.907 | 203.363 | -0.72 |
| lane_reduction | Ort. zaman kaybı (s) | 62.247 | 64.01 | -2.83 |
| lane_reduction | Ort. duruş sayısı | 0.96 | 0.966 | -0.62 |
| lane_reduction | Throughput (araç/saat) | 1410.667 | 1404.0 | -0.47 |
| lane_reduction | Ort. hız (m/s) | 9.767 | 9.672 | -0.97 |
| normal | Ort. bekleme süresi (s) | 24.917 | 25.517 | -2.41 |
| normal | Ort. kuyruk (araç/kavşak) | 1.913 | 1.941 | -1.48 |
| normal | Ort. seyahat süresi (s) | 201.053 | 201.527 | -0.24 |
| normal | Ort. zaman kaybı (s) | 61.003 | 61.543 | -0.89 |
| normal | Ort. duruş sayısı | 0.929 | 0.931 | -0.22 |
| normal | Throughput (araç/saat) | 1286.0 | 1285.333 | -0.05 |
| normal | Ort. hız (m/s) | 9.878 | 9.853 | -0.25 |
| side_inflow | Ort. bekleme süresi (s) | 60.067 | 58.243 | 3.04 |
| side_inflow | Ort. kuyruk (araç/kavşak) | 3.037 | 3.215 | -5.87 |
| side_inflow | Ort. seyahat süresi (s) | 263.023 | 260.58 | 0.93 |
| side_inflow | Ort. zaman kaybı (s) | 114.033 | 111.673 | 2.07 |
| side_inflow | Ort. duruş sayısı | 2.041 | 1.958 | 4.08 |
| side_inflow | Throughput (araç/saat) | 1610.667 | 1615.333 | 0.29 |
| side_inflow | Ort. hız (m/s) | 8.101 | 8.177 | 0.94 |
| surge | Ort. bekleme süresi (s) | 107.673 | 87.223 | 18.99 |
| surge | Ort. kuyruk (araç/kavşak) | 13.209 | 9.628 | 27.11 |
| surge | Ort. seyahat süresi (s) | 292.2 | 277.157 | 5.15 |
| surge | Ort. zaman kaybı (s) | 170.493 | 150.75 | 11.58 |
| surge | Ort. duruş sayısı | 3.189 | 2.856 | 10.44 |
| surge | Throughput (araç/saat) | 1536.667 | 1692.667 | 10.15 |
| surge | Ort. hız (m/s) | 6.16 | 6.807 | 10.51 |

## Sistem metrikleri (koşu başına)

| Koşu | Mod | Kayıt/s (üretici) | Pencere gecikmesi ort/p95 (ms) | Uçtan uca gecikme ort/p95 (ms) | Plan değişimi | Maks. veri boşluğu (s) |
|---|---|---:|---:|---:|---:|---:|
| normal-s11-fixed-20261223213851 | fixed | 319.9 | 1936/2025 | -/- | - | 1 |
| normal-s11-adaptive-20261223214200 | adaptive | 319.8 | 2058/2104 | 1994.0/2043.0 | 2 | 1 |
| normal-s22-fixed-20261223214510 | fixed | 319.9 | 1716/1763 | -/- | - | 1 |
| normal-s22-adaptive-20261223214819 | adaptive | 319.9 | 1943/2038 | 1869.0/1917.0 | 9 | 1 |
| normal-s33-fixed-20261223215129 | fixed | 319.9 | 2639/2694 | -/- | - | 1 |
| normal-s33-adaptive-20261223215438 | adaptive | 319.8 | 1813/1852 | -/- | - | 1 |
| surge-s11-fixed-20261223215748 | fixed | 319.9 | 2513/2567 | -/- | - | 1 |
| surge-s11-adaptive-20261223220057 | adaptive | 319.8 | 2725/2784 | 2701.0/2774.0 | 17 | 1 |
| surge-s22-fixed-20261223220407 | fixed | 319.9 | 2360/2420 | -/- | - | 1 |
| surge-s22-adaptive-20261223220716 | adaptive | 319.8 | 2509/2565 | 2473.0/2492.0 | 18 | 1 |
| surge-s33-fixed-20261223221026 | fixed | 319.9 | 2197/2299 | -/- | - | 1 |
| surge-s33-adaptive-20261223221336 | adaptive | 319.9 | 2239/2307 | 2248.0/2360.0 | 10 | 1 |
| side_inflow-s11-fixed-20261223221645 | fixed | 319.8 | 2032/2151 | -/- | - | 1 |
| side_inflow-s11-adaptive-20261223221955 | adaptive | 319.9 | 2106/2185 | 2082.0/2175.0 | 17 | 1 |
| side_inflow-s22-fixed-20261223222305 | fixed | 319.9 | 1774/1819 | -/- | - | 1 |
| side_inflow-s22-adaptive-20261223222614 | adaptive | 319.9 | 1936/1988 | 1924.0/1985.0 | 17 | 1 |
| side_inflow-s33-fixed-20261223222924 | fixed | 319.9 | 2613/2648 | -/- | - | 1 |
| side_inflow-s33-adaptive-20261223223233 | adaptive | 319.8 | 1815/1883 | 1815.0/1940.0 | 26 | 1 |
| lane_reduction-s11-fixed-20261223223543 | fixed | 319.9 | 2362/2435 | -/- | - | 1 |
| lane_reduction-s11-adaptive-20261223223852 | adaptive | 319.8 | 2507/2581 | 2505.0/2665.0 | 12 | 1 |
| lane_reduction-s22-fixed-20261223224202 | fixed | 319.9 | 2214/2262 | -/- | - | 1 |
| lane_reduction-s22-adaptive-20261223224511 | adaptive | 319.9 | 2421/2482 | 2387.0/2444.0 | 5 | 1 |
| lane_reduction-s33-fixed-20261223224821 | fixed | 319.9 | 2128/2228 | -/- | - | 1 |
| lane_reduction-s33-adaptive-20261223225131 | adaptive | 319.9 | 2305/2452 | 2351.0/2607.0 | 11 | 1 |

Spark: ortalama işlenen kayıt/s = 735.2, maks = 1411.8, ortalama mikro-batch süresi = 447 ms

Grafikler: `results/plots/` klasöründe.
