# Event Driven Microservices – Test Rehberi

Bu doküman EventDriven-BOOT-53 projesinin 11 Aralık 2026 tarihindeki durumunu kapsar. Önceki synchronous API Gateway projesindeki test sonuçları tarihsel kanıt olarak ayrılmıştır; mevcut mimaride yeniden çalıştırılmadıkları sürece güncel doğrulama sayılmazlar.

## 1. Test ön koşulları

Komutları proje root directory'sinden çalıştırın. Docker Desktop çalışıyor olmalıdır. SOPS/age private key erişilebilir, `gateway/kong.local.yml` mevcut ve mkcert sertifikaları `gateway/certs/` altında olmalıdır.

```bash
sops exec-env secrets/rabbitmq.enc.env 'docker compose config --quiet'
export API_KEY=$(awk '/- key:/ {print $3}' gateway/kong.local.yml)
```

API Key, RabbitMQ password, age private key ve TLS private key değerlerini paylaşmayın. Local Kong configuration ve sertifikaları commit etmeyin. Container oluşturma işlemlerinde RabbitMQ secret değerlerini SOPS üzerinden sağlayın.

| Bileşen | Adres |
| --- | --- |
| Acme Store ve Kong API Gateway | https://localhost:8443 |
| Portfolio | https://localhost:8443/portfolio/ |
| RabbitMQ Management UI | http://localhost:15672 |

Kong rate limit consumer başına dakikada 10 request'tir. Gerektiğinde yeni rate limit zaman aralığında teste başlayın. HTTPS testlerinde mkcert CA güvenilir olmalıdır; normal testlerde `curl -k` kullanmayın.

## 2. Build ve Deployment

```bash
sops exec-env secrets/rabbitmq.enc.env 'docker compose build'
sops exec-env secrets/rabbitmq.enc.env 'docker compose up -d --remove-orphans'
docker compose ps -a
docker compose logs --tail=30
```

**Beklenen sonuç:** Orders, Inventory, Payments, Notifications, Kong ve RabbitMQ çalışır. Kong ve RabbitMQ `healthy`, tek seferlik topology initialization yapan `rabbitmq-init` ise `Exited (0)` durumundadır. Ayrı frontend/Nginx container'ı bulunmaz. Backend ve AMQP portları host üzerinde publish edilmez.

**Durum:** RabbitMQ dahil container startup ve topology initialization doğrulandı. HTTPS frontend erişimi kullanıcı tarafından doğrulandı. Son portfolio değişikliklerinden sonraki tam deployment ve canlı test çıktıları henüz kaydedilmedi.

## 3. HTTPS ve API Key Authentication

```bash
curl -i https://localhost:8443/
curl -i https://localhost:8443/inventory
curl -i https://localhost:8443/inventory -H 'apikey: invalid-key'
curl -i https://localhost:8443/inventory -H "apikey: $API_KEY"
```

**Beklenen sonuç:** Ana sayfa API Key olmadan 200, API endpoint'i eksik/geçersiz key ile 401, geçerli key ile 200 döndürür. TLS certificate validation başarılı olur. Browser üzerinden aynı authentication senaryoları tekrarlanabilir.

**Durum:** HTTPS frontend erişimi kullanıcı tarafından doğrulandı. Authentication önceki HTTP mimarisinde doğrulanmıştı; HTTPS geçişinden sonraki 401/200 ve certificate validation CLI sonuçları ayrıca kaydedilmedi.

## 4. Gateway Routing

```bash
for service in orders inventory payments notifications; do
  echo "===== $service ====="
  curl -i "https://localhost:8443/$service" -H "apikey: $API_KEY"
done
```

**Beklenen sonuç:** Her endpoint HTTP 200 ve kendi servis verisini döndürür. Frontend doğrudan aynı origin üzerindeki API path'lerine request gönderir. Eski `/api/` prefix'i ve ayrı Nginx proxy artık kullanılmaz.

**Durum:** Önceki mimaride tüm servis routing'i doğrulandı. Yeni HTTPS mimarisinde dört endpoint'in tamamı ayrı ayrı yeniden doğrulanmadı.

## 5. RabbitMQ Topology

```bash
docker compose exec rabbitmq rabbitmqctl list_exchanges name type durable
docker compose exec rabbitmq rabbitmqctl list_bindings source_name destination_name routing_key
docker compose exec rabbitmq rabbitmqctl list_queues name durable messages_ready messages_unacknowledged consumers
```

**Beklenen configuration:**

| Exchange | Type | Durable |
| --- | --- | --- |
| order.events | topic | true |

| Source | Destination | Routing key |
| --- | --- | --- |
| Default Exchange (boş isim) | inventory.queue | inventory.queue |
| order.events | inventory.queue | order.placed |

Normal, boş queue durumunda:

| Queue | Durable | Ready | Unacked | Consumers |
| --- | --- | --- | --- | --- |
| inventory.queue | true | 0 | 0 | 1 |

`messages_ready`: tüketilmeyi bekleyen mesajlar. `messages_unacknowledged`: consumer'a teslim edilmiş fakat ACK alınmamış mesajlar. `consumers`: bağlı consumer sayısı.

Ek kontroller:

```bash
docker compose exec rabbitmq rabbitmqctl list_consumers
docker compose exec rabbitmq rabbitmqctl list_connections
docker compose exec rabbitmq rabbitmqctl list_channels
```

Management UI üzerinden Exchanges, Queues and Streams, Connections ve Channels sekmelerinden aynı bilgiler incelenebilir. Login bilgileri şifreli `secrets/rabbitmq.enc.env` dosyasındadır.

**Durum:** `inventory.queue` durability, consumer bağlantısı ve iki binding doğrulandı. Exchange tipi configuration'da `topic` olarak tanımlıdır. Ek CLI ve Management UI kontrollerinin tamamının çıktısı kaydedilmedi.

## 6. OrderPlaced ve Inventory Consumer

**Amaç:** Orders Service'in siparişi kaydetmesini, RabbitMQ'ya event yayınlamasını ve Inventory Consumer'ın kendi SQLite database'inde stok azaltmasını doğrulamak.

1. Frontend'i açın ve geçerli API Key'i girin.
2. Stokta yeterli miktarı olan bir ürünün stok değerini kaydedin.
3. Quantity değerini seçin ve payment failure simulation kapalıyken Purchase butonuna basın.
4. Order ID ve Correlation ID değerlerini kaydedin.
5. Orders ve Inventory kayıtlarını, queue durumunu ve servis loglarını inceleyin.

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
docker compose exec orders tail -n 20 /logs/access.log
docker compose exec inventory tail -n 20 /logs/access.log
```

**Beklenen sonuç:** HTTP 202 Accepted, order status `pending`, `OrderPlaced` event'i RabbitMQ'ya yayınlanır. Inventory Consumer stok miktarını azaltır, DB commit sonrasında ACK gönderir. Queue boşalır. Payment ve Notification consumer'ları henüz implement edilmediğinden order'ın `completed` olması veya bu servislerde otomatik kayıt oluşması beklenmez.

**Durum:** Doğrulandı. İlk testte Order ID `1`, iki laptop siparişi, stok 10'dan 8'e düştü. Orders publish logu görüldü ve queue boşaldı. Inventory logger isim uyuşmazlığı nedeniyle ilgili consumer logu o testte görülmedi; düzeltmenin son doğrulaması kaydedilmedi.

Kaydedilen Event ID: `cc7eb778-e435-4a0c-8d28-22ac9f9b74ef`

Kaydedilen Correlation ID: `61aea88d-e9ee-4c8d-880f-ddcf67d639bf`

## 7. Failure Isolation: Inventory Service kesintisi

**Amaç:** Producer ve Consumer'ın aynı anda çalışması gerekmediğini (Temporal Decoupling) doğrulamak.

Önce queue'nun boş olduğunu ve test ürününde yeterli stok bulunduğunu kontrol edin.

```bash
docker compose stop inventory
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

Frontend üzerinden yeni bir sipariş oluşturun. Orders Service'in 202 döndürdüğünü kontrol edin. Inventory kapalı olduğu için event queue'da beklemelidir.

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
docker compose start inventory
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

Consumer bağlantısı kurulup mesaj işlendiğinde stok değerini ve logları kontrol edin.

**Kaydedilen gerçek sonuçlar:**

| Aşama | Ready | Unacked | Consumers |
| --- | --- | --- | --- |
| Inventory durduruldu | 0 | 0 | 0 |
| Sipariş oluşturuldu | 1 | 0 | 0 |
| Inventory yeniden başlatıldı | 0 | 0 | 1 |

**Durum:** Queue davranışı ve consumer downtime testi doğrulandı. Son siparişin stok değişimi ayrıca kaydedilmedi. Idempotency ve automatic retry henüz mevcut değildir.

## 8. RabbitMQ Message Persistence

**Amaç:** Broker restart sırasında daha önce kabul edilmiş persistent mesajların korunmasını doğrulamak.

```bash
docker compose stop inventory
```

Queue boşken ve yeterli stok varken bir sipariş oluşturun. Event'in queue'da beklediğini doğrulayın.

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
docker compose restart rabbitmq
docker compose ps -a
```

RabbitMQ tekrar healthy olduktan sonra:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
docker compose start inventory
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

**Kaydedilen gerçek sonuçlar:**

| Aşama | Ready | Unacked | Consumers |
| --- | --- | --- | --- |
| RabbitMQ restart öncesi | 1 | 0 | 0 |
| RabbitMQ restart sonrası | 1 | 0 | 0 |
| Inventory yeniden başlatıldı | 0 | 0 | 1 |

Mesajın korunmasını sağlayan configuration: durable exchange, durable queue, `delivery_mode=2`, Publisher Confirm ve `rabbitmq-data` named volume.

**Durum:** Broker restart sırasında mesajın korunduğu doğrulandı. Son stok değişimi ayrıca kaydedilmedi. Bu test broker kapalıyken yeni event yayınlamayı veya aktif consumer'ın otomatik reconnect davranışını doğrulamaz.

## 9. Correlation ID ve Distributed Logging

### 9.1. Event akışı

Frontend'den sipariş oluşturun ve Correlation ID'yi alın.

```bash
CID='REPLACE_WITH_CORRELATION_ID'
for service in kong orders inventory; do
  echo "===== $service ====="
  docker compose exec -T "$service" grep -aF "$CID" /logs/access.log
done
```

**Beklenen sonuç:** Aynı Correlation ID Kong request logunda, Orders event publishing logunda ve Inventory event processing logunda bulunur. Orders ve Inventory aynı Event ID'yi de loglar. Correlation ID HTTP header'dan event payload ve AMQP properties'e aktarılır.

**Durum:** Orders publishing logu doğrulandı. Inventory logger düzeltmesi sonrası uçtan uca log testi henüz kaydedilmedi.

### 9.2. Bağımsız request'ler

```bash
for i in 1 2; do
  curl -s -D - -o /dev/null https://localhost:8443/inventory \
    -H "apikey: $API_KEY" | grep -i '^x-correlation-id:'
done
```

**Beklenen sonuç:** Client correlation header göndermediğinde farklı ID değerleri oluşur.

**Durum:** Önceki HTTP mimarisinde doğrudan doğrulandı; HTTPS üzerinden yeniden doğrulanmadı.

### 9.3. Log konumları

| Service | Log path | Volume |
| --- | --- | --- |
| Kong | /logs/access.log | kong-logs |
| Orders | /logs/access.log | orders-logs |
| Inventory | /logs/access.log | inventory-logs |
| Payments | /logs/access.log | payments-logs |
| Notifications | /logs/access.log | notifications-logs |
| RabbitMQ | stdout/stderr (mevcut container logları) | Docker logging |

```bash
docker compose exec inventory tail -f /logs/access.log
docker compose logs -f rabbitmq
```

Arşivlenmiş loglar için `access.log.1` ve diğer arşivleri de inceleyin. `grep` eşleşme yoksa exit code 1 döndürür.

## 10. Rate Limiting

```bash
for i in {1..12}; do
  curl -s -o /dev/null -w "Request $i: %{http_code}\n" \
    https://localhost:8443/inventory -H "apikey: $API_KEY"
done
```

**Beklenen sonuç:** Temiz bir zaman aralığında ilk 10 request 200, sonrakiler 429 döndürür. Zaman aralığı değişirse sıra farklı olabilir. Reset sonrasında request'ler yeniden başarılı olmalıdır.

**Durum:** Önceki HTTP mimarisinde kullanıcı tarafından doğrulandı. Reset sonrası davranış ve HTTPS regresyon testi kaydedilmedi.

## 11. Log Rotation

Yalnızca gözden çıkarılabilir development loglarında test edin. `truncate` arşivlerde sıfır dolgulu alanlar oluşturabilir ve mevcut log içeriğini etkileyebilir.

### 11.1. Python RotatingFileHandler

```bash
docker compose exec orders ls -lh /logs
docker compose exec orders truncate -s 10M /logs/access.log
curl -s -o /dev/null https://localhost:8443/orders -H "apikey: $API_KEY"
curl -s -o /dev/null https://localhost:8443/orders -H "apikey: $API_KEY"
docker compose exec orders ls -lh /logs
```

**Beklenen sonuç:** Yaklaşık 10 MiB sınırında `access.log.1` oluşur, en fazla üç backup tutulur ve aktif dosyaya yazılır.

**Durum:** Önceki mimaride Orders üzerinde doğrulandı; ikinci request gerekmişti. Diğer servisler ve güncel HTTPS regresyonu ayrıca test edilmedi.

### 11.2. Kong Manual Rotation

```bash
docker compose exec kong truncate -s 11M /logs/access.log
docker compose exec kong logrotate -v -s /logs/logrotate.status /etc/kong-logrotate.conf
docker compose exec kong ls -lh /logs
curl -s -o /dev/null https://localhost:8443/orders -H "apikey: $API_KEY"
docker compose exec kong ls -lh /logs
```

**Beklenen sonuç:** Arşiv oluşur, yeni aktif dosyaya log yazılır. Scheduled rotation zaten gerçekleşmişse mevcut dosyaları inceleyin.

**Durum:** Önceki mimaride rotation ve yeni dosyaya log yazılması doğrulandı.

### 11.3. Kong Automatic Rotation

```bash
docker compose exec kong truncate -s 11M /logs/access.log
sleep 65
docker compose exec kong ls -lh /logs
docker compose logs --tail=30 kong
curl -s -o /dev/null https://localhost:8443/orders -H "apikey: $API_KEY"
docker compose exec kong ls -lh /logs
```

**Beklenen sonuç:** 60 saniyelik rotation döngüsü arşiv oluşturur ve yeni dosyaya yazım devam eder.

**Durum:** Önceki mimaride 65 saniye sonunda aktif dosya 0 B ve iki arşiv görüldü. Sonraki request 200 döndürdü; yeni dosyadaki ilgili kayıt ayrıca gösterilmedi. Güncel mimaride yeniden test edilmedi.

## 12. Data ve Log Persistence

Önce UI üzerinden database kayıtlarını kaydedin, ardından checksum alın. Queue boş ve servisler işlem yapmıyorken gerçekleştirin. Arşiv dosyası varsa karşılaştırmaya dahil edin.

```bash
docker compose exec orders sha256sum /logs/access.log /logs/access.log.1
sops exec-env secrets/rabbitmq.enc.env 'docker compose down'
docker volume ls
sops exec-env secrets/rabbitmq.enc.env 'docker compose up -d'
docker compose ps -a
docker compose exec orders sha256sum /logs/access.log /logs/access.log.1
```

**Beklenen sonuç:** Dört database, beş log ve bir RabbitMQ named volume korunur. Yeni log veya rotation oluşmadıysa checksum değerleri aynı kalır. Database kayıtları korunur.

`docker compose down -v` kullanmayın; named volume'leri siler.

**Durum:** Önceki mimaride dokuz volume, Orders log checksum'ları ve dokuz sipariş doğrulandı. Inventory ve Payments mevcut kayıtlarını döndürdü fakat tüm database'ler karşılaştırılmadı. Yeni RabbitMQ volume'ü için broker restart persistence testi doğrulandı; güncel tam Compose down/up testi ayrıca kaydedilmedi.

Önceki Orders checksum değerleri:

```text
8830b3dde9a6e0f57b1bbdacd5f141727733cb88296deedae3035f77db5b88d9  /logs/access.log
5cca71e23f7fedd76a41fb004c8d15ef5cb092eca9c4f3b70bccd62425243a23  /logs/access.log.1
```

## 13. Independent Deployment ve Endpoint Isolation

```bash
docker compose ps -q
sops exec-env secrets/rabbitmq.enc.env 'docker compose build notifications'
sops exec-env secrets/rabbitmq.enc.env 'docker compose up -d --no-deps --force-recreate notifications'
docker compose ps -q
curl -i https://localhost:8443/notifications -H "apikey: $API_KEY"
curl -i https://localhost:8443/inventory -H "apikey: $API_KEY"
```

**Beklenen sonuç:** Yalnızca Notifications container ID değişir; diğer servisler çalışmaya devam eder ve notification kayıtları korunur.

**Durum:** Önceki projede kullanıcı tarafından tamamlanmış olarak işaretlendi; container ID karşılaştırması kaydedilmedi.

Ek endpoint isolation testi:

```bash
docker compose stop notifications
for service in orders inventory payments notifications; do
  curl -s -o /dev/null -w "$service: %{http_code}\n" \
    "https://localhost:8443/$service" -H "apikey: $API_KEY"
done
docker compose start notifications
```

**Beklenen sonuç:** Notifications gateway error döndürürken diğer bağımsız endpoint'ler erişilebilir kalır.

**Durum:** Önceki HTTP mimarisinde Notifications 502, diğer üç endpoint 200 ve Kong healthy olarak doğrulandı. Yeni event consumer outage testi değildir; Notifications Consumer henüz yoktur.

## 14. Credential Logging Security

```bash
curl -i https://localhost:8443/orders -H 'apikey: security-test-invalid-key'
docker compose exec -T kong grep -aF -c 'security-test-invalid-key' /logs/access.log
test -n "$API_KEY" && docker compose exec -T kong grep -aF -c "$API_KEY" /logs/access.log
```

**Beklenen sonuç:** HTTP 401 ve iki arama için sıfır eşleşme. Eşleşme varsa credential redaction yapılandırılmalı ve tekrar test edilmelidir. Hassas logları paylaşmayın.

**Durum:** Önceki HTTP mimarisinde aktif log için doğrulandı; arşivler taranmadı. HTTPS regresyonu kaydedilmedi. Sıfır eşleşme tek başına tüm request'lerin loglandığını veya tüm credential'ların maskelendiğini kanıtlamaz.

## 15. Statik Portfolio

Son bildirilen test rehberinde kaynak UI `../../BOOT-2/Kind-Local-Deployment-BOOT53/frontend/` altında, proje verileri ilgili backend `data/projects.md` dosyasında bulunur. Static export Flask API yerine `projects.json` kullanır. Kong dosyaları read-only mount üzerinden sunar.

```bash
(cd ../../BOOT-2/Kind-Local-Deployment-BOOT53/frontend && npm run build:portfolio)
sops exec-env secrets/rabbitmq.enc.env 'docker compose up -d --no-deps --force-recreate kong'
curl -I https://localhost:8443/portfolio
curl -f https://localhost:8443/portfolio/
curl -f https://localhost:8443/portfolio/projects.json
curl -I https://localhost:8443/
```

**Beklenen sonuç:** `/portfolio` adresi `/portfolio/` adresine 301 redirect yapar. Portfolio HTML, CSS, JavaScript ve on proje kaydı sunulur; API Key gerekmez. Acme Store ana sayfası çalışmaya devam eder. Build çıktısını kaynak değişiklikleriyle commit edin.

**Durum:** Kullanıcının son paylaştığı rehbere göre Vite build ve Compose configuration kontrolleri başarılı; Docker socket erişimi olmadığı için canlı Kong testi yapılmadı. Daha önce Jenkins-Pipeline-BOOT-23 tabanlı dokuz projeli export da bildirilmişti. Burada en son paylaşılan rehber esas alınmıştır; güncel repository içeriği ayrıca doğrulanmadı.

## 16. Henüz implement edilmemiş failure senaryoları

Aşağıdaki senaryolar mevcut checkpoint için başarılı olarak işaretlenmemelidir.

| Senaryo | Planlanan çözüm | Durum |
| --- | --- | --- |
| Orders DB commit sonrası servis çökmesi | Transactional Outbox | Bekliyor |
| RabbitMQ kapalıyken sipariş oluşturulması | Transactional Outbox | Bekliyor |
| Consumer DB commit sonrası ACK öncesi çökmesi | Idempotency | Bekliyor |
| Duplicate event teslimi | processed_events ve atomic transaction | Bekliyor |
| Payment success ve failure | Payments Consumer | Bekliyor |
| Ödeme başarısızlığında stok geri yükleme | PaymentFailed ve Saga Compensation | Bekliyor |
| Notification kesintisinde mesajların birikmesi | Notifications Consumer ve durable queue | Bekliyor |
| Yetersiz stok ve geçersiz event | Business error handling ve limited retry | Bekliyor |
| Poison message | DLX/DLQ | Bekliyor |
| Aktif consumer sırasında broker bağlantısı kopması | Automatic Reconnection | Bekliyor |
| Siparişin completed/failed durumuna geçmesi | Order Status Lifecycle | Bekliyor |

Mevcut Orders implementation'ında DB commit ve event publishing ayrı işlemlerdir. Publish başarısız olursa HTTP 503 dönebilir ve sipariş DB'de kalabilir. Confirm kaybında event'in gerçekten yayınlanıp yayınlanmadığı belirsiz olabilir. Inventory Consumer hata halinde `requeue=True` kullandığından kalıcı hatalarda sonsuz tekrar riski vardır. Bu senaryoları kontrolsüz şekilde çalıştırmayın; stok ve queue durumunu bozabilirler.

## 17. Önceki synchronous mimarinin test geçmişi

Bu sonuçlar eski API Gateway projesine aittir ve yeni Event Driven akış için kanıt değildir.

| Test | Önceki sonuç |
| --- | --- |
| Başarılı sipariş | HTTP 200, completed order/payment, stok azalması ve notification kullanıcı tarafından doğrulandı |
| Payment failure ve rollback | HTTP 400, failed order/payment, stok reserve/release ve ilgili loglar doğrulandı |
| Yetersiz stok | Failed order kayıtları görüldü; 409 ve downstream kayıtlarının yokluğu ayrı doğrulanmadı |
| Notifications outage | Bağımsız endpoint isolation doğrulandı; purchase response kaydedilmedi |
| Payments outage | HTTP 503 ve pending_review senaryosu planlandı fakat test edilmedi |
| Correlation ID | Failed payment propagation ve benzersiz ID'ler doğrulandı; başarılı sipariş propagation kullanıcı tarafından doğrulandı |

Eski Orders orchestration artık kullanılmadığından HTTP 200 completed purchase, HTTP 400 payment failure ve HTTP 409 insufficient stock beklentileri mevcut `POST /orders` için geçerli değildir.

## 18. Güncel test özeti

| Test | Durum |
| --- | --- |
| RabbitMQ deployment ve init | Doğrulandı |
| RabbitMQ queue ve binding | Doğrulandı |
| OrderPlaced publishing | Doğrulandı |
| Inventory Consumer stok azaltma | Doğrulandı (ilk sipariş) |
| Inventory Consumer downtime | Queue davranışı doğrulandı |
| RabbitMQ restart persistence | Queue davranışı doğrulandı |
| HTTPS frontend | Kullanıcı doğruladı |
| HTTPS authentication/routing/rate limit regresyonu | Bekliyor |
| Inventory consumer logları ve uçtan uca correlation | Son doğrulama bekliyor |
| Log rotation ve credential logging | Önceki HTTP mimarisinde doğrulandı; regresyon bekliyor |
| Güncel Compose down/up persistence | Bekliyor; önceki Orders testi ve RabbitMQ restart testi mevcut |
| Portfolio build/configuration | Kullanıcı bildirimine göre doğrulandı |
| Portfolio canlı erişim | Bekliyor |
| Transactional Outbox, Idempotency, Payments/Notifications, Saga, Retry/DLQ | Henüz implement edilmedi |

## 19. Bilinen limitasyonlar

- Tek replica ve tek RabbitMQ node; high availability garantisi yoktur.
- Classic durable queue ve persistent mesajlar broker restart için kullanılır; node veya disk kaybına karşı replication sağlanmaz.
- Publisher her event için yeni AMQP connection açar.
- Transactional Outbox, Idempotency, bounded retry, DLQ ve automatic reconnect henüz yoktur.
- Orders durumu pending kalır; payment ve notification event consumer'ları henüz mevcut değildir.
- Client sipariş fiyatını belirler; production için server-side fiyat doğrulaması gerekir.
- Kong local rate limit distributed counter değildir.
- TLS yalnızca client ve Kong arasındadır; backend HTTP ve AMQP bağlantıları local development network'ünde şifrelenmemiştir.
- RabbitMQ Management UI localhost üzerinde HTTP kullanır.
- Merkezi logging sistemi bulunmaz. Log rotation tek worker ile test edilmiştir.
- SOPS şifreli secret dosyası sağlar; runtime sırasında yetkili Docker/host kullanıcıları secret değerlerine erişebilir.
