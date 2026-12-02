# Практична робота № 8
 
Тема: асинхронна обробка черг (RabbitMQ / AMQP 0-9-1) та роздача потокового медіа HLS.
 
Опис: конвеєр відеообробки на Go. Сервіс-виробник (Producer) публікує завдання в чергу RabbitMQ, фоновий сервіс (Worker) конкурентно обробляє їх пулом горутин із ручним підтвердженням доставки, а HTTP-сервер роздає HLS-потік (плейлист `.m3u8` та сегменти `.ts`) з коректними MIME-типами, кешуванням і CORS.
 
## Встановлення та запуск
 
```bash
git clone https://github.com/dorpinet/lab8_go.git
cd lab8_go
go mod download
docker compose up -d
```
 
Вимоги: Go 1.22 або новіша версія, Docker та Docker Compose, (опційно) FFmpeg.
 
Брокер RabbitMQ: AMQP на `localhost:5672`, вебпанель керування на http://localhost:15672 (логін і пароль `guest` / `guest`).
 
Запуск сервісів (кожен у окремому терміналі):
 
```bash
go run ./cmd/worker      # фоновий обробник
go run ./cmd/producer    # публікація 6 завдань у чергу
go run ./cmd/server      # HLS-сервер на :8080
```
 
Перевірка HLS-маніфесту (у PowerShell потрібно саме `curl.exe`):
 
```bash
curl.exe -I http://localhost:8080/hls/playlist.m3u8
```
 
Потік також можна відкрити у VLC: Media → Open Network Stream → `http://localhost:8080/hls/playlist.m3u8`.
 
## Як створено проєкт
 
```bash
mkdir lab8_go
cd lab8_go
go mod init lab8_go
go get github.com/rabbitmq/amqp091-go
go get github.com/google/uuid
```
 
Розбиття тестового відео на HLS-сегменти за допомогою FFmpeg:
 
```bash
ffmpeg -i test.mp4 -c:v copy -c:a copy -hls_time 3 -hls_list_size 0 -hls_segment_filename "hls/segment_%03d.ts" hls/playlist.m3u8
```
 
Запуск брокера:
 
```bash
docker compose up -d
```
 
![Запуск RabbitMQ через Docker Compose](screenshots/Screenshot%202026-12-02%20205816.png)
 
## Структура
 
```
lab8_go/
├── go.mod
├── go.sum
├── docker-compose.yml
├── test.mp4
├── model/
│   └── task.go
├── cmd/
│   ├── producer/
│   │   └── main.go
│   ├── worker/
│   │   └── main.go
│   └── server/
│       └── main.go
├── hls/
│   ├── playlist.m3u8
│   ├── segment_000.ts
│   ├── segment_001.ts
│   └── segment_002.ts
└── screenshots/
```
 
| Файл | Призначення |
|---|---|
| docker-compose.yml | розгортання RabbitMQ (`rabbitmq:3-management`) з портами 5672 та 15672 |
| model/task.go | структура повідомлення `VideoTask` (ID, Filename, Resolution, CreatedAt) |
| cmd/producer/main.go | публікація завдань у чергу `video_tasks` |
| cmd/worker/main.go | пул горутин-споживачів, QoS Prefetch, ручний ACK, Graceful Shutdown |
| cmd/server/main.go | HTTP-сервер роздачі HLS з мідлваркою для MIME-типів, кешу та CORS |
| hls/ | плейлист `playlist.m3u8` і сегменти `segment_000.ts` … `segment_002.ts` |
| test.mp4 | вихідне тестове відео для нарізання на HLS |
 
## Маршрути та черги
 
| Компонент | Адреса / назва | Опис |
|---|---|---|
| HTTP GET | /hls/playlist.m3u8 | HLS-маніфест, `application/vnd.apple.mpegurl`, `Cache-Control: no-cache` |
| HTTP GET | /hls/segment_NNN.ts | відеосегмент, `video/MP2T`, `Cache-Control: max-age=3600` |
| Черга RabbitMQ | video_tasks | стійка (durable) черга завдань на обробку відео |
| AMQP | amqp://guest:guest@localhost:5672/ | підключення до брокера |
 
## Реалізація
 
**Рівень 1 (брокер, Producer, базовий Worker):**
- у `docker-compose.yml` описано сервіс `rabbitmq` на образі `rabbitmq:3-management` з пробросом портів 5672 (AMQP) та 15672 (вебпанель);
- у пакеті `model` описано `VideoTask` з полями `ID` (UUID), `Filename`, `Resolution`, `CreatedAt`, які серіалізуються в JSON;
- `Producer` підключається через `amqp.Dial()`, відкриває канал і оголошує стійку чергу `video_tasks` через `QueueDeclare`;
- у циклі формується 6 завдань (`video_1.mp4` … `video_6.mp4`, роздільна здатність `720p`, ID через `uuid.NewString()`), кожне серіалізується в JSON і публікується через `PublishWithContext` з `DeliveryMode: amqp.Persistent` та таймаутом 5 секунд;
- `Worker` підключається до брокера, оголошує ту саму чергу і відкриває канал отримання через `ch.Consume()` з `autoAck = false`, тобто підтвердження виконується вручну;
- для кожного повідомлення виконується `json.Unmarshal`, пишеться лог початку та завершення обробки і викликається `msg.Ack(false)`.
![Producer: публікація завдань у чергу](screenshots/Screenshot%202026-12-02%20205809.png)
 
**Рівень 2 (пул горутин, HLS, HTTP-сервер):**
- перед `Consume` виставлено `ch.Qos(3, 0, false)`, тобто брокер віддає воркеру не більше 3 непідтверджених повідомлень одночасно;
- запущено пул із 3 горутин (константа `workers = 3`), які конкурентно вичитують завдання з одного каналу доставки `msgs`, імітують обробку відео через `time.Sleep(1 * time.Second)` і підтверджують кожне завдання через `msg.Ack(false)`;
- Graceful Shutdown: `signal.Notify` слухає `os.Interrupt` і `syscall.SIGTERM`, після сигналу викликається `ch.Cancel("worker", false)`, канал `msgs` закривається, горутини завершують поточні завдання, а `sync.WaitGroup` дочікується їх виходу;
- каталог `hls/` згенеровано з `test.mp4` за допомогою FFmpeg: вийшов плейлист `playlist.m3u8` і 3 сегменти `segment_000.ts` … `segment_002.ts`;
- HTTP-сервер (`cmd/server`) віддає каталог `hls/` за префіксом `/hls/` через `http.FileServer` із `http.StripPrefix`;
- мідлварка `media` для всіх відповідей ставить `Access-Control-Allow-Origin: *`, а за розширенням файлу виставляє `Content-Type` і `Cache-Control`: для `.m3u8` це `application/vnd.apple.mpegurl` та `no-cache`, для `.ts` це `video/MP2T` та `max-age=3600`; кожен запит логується.
![Worker: обробка завдань пулом горутин](screenshots/Screenshot%202026-12-02%20205822.png)
 
![Нарізання відео на HLS-сегменти у FFmpeg і відео, що відкрилося у плеєрі](screenshots/Screenshot%202026-12-02%20210434.png)
 
![Перевірка HLS-маніфесту через curl -I](screenshots/Screenshot%202026-12-02%20210739.png)
 
**Рівень 3 (DLX, вебсторінка з hls.js):**
- не реалізовано в поточній версії: потребує оголошення обмінника `tasks_dlx`, черги `video_tasks_dlq`, аргументів `x-dead-letter-exchange` та `x-dead-letter-routing-key` для `video_tasks` і сторінки `static/index.html`;
- заготовку цього рівня вже закладено в Worker: при помилці `json.Unmarshal` повідомлення відхиляється через `msg.Nack(false, false)`, тобто без повернення в чергу.
## Результати
 
Запуск RabbitMQ у Docker: образ завантажено, мережу `lab8_go_default` створено, контейнер `rabbitmq-service` запущено.
 
![Docker Compose up](screenshots/Screenshot%202026-12-02%20205816.png)
 
Producer опублікував 6 завдань, Worker їх отримав і обробив:
 
![Producer](screenshots/Screenshot%202026-12-02%20205809.png)
 
![Worker](screenshots/Screenshot%202026-12-02%20205822.png)
 
HLS: FFmpeg створив плейлист і три сегменти, тестове відео відтворюється:
 
![FFmpeg і відтворення відео](screenshots/Screenshot%202026-12-02%20210434.png)
 
Сервер повернув плейлист зі статусом 200, правильним `Content-Type`, `Cache-Control: no-cache` та `Access-Control-Allow-Origin: *`:
 
![curl -I playlist.m3u8](screenshots/Screenshot%202026-12-02%20210739.png)
 
## Приклад виведення сервісів
 
Producer:
 
```
2026/12/02 20:58:03 [PRODUCER] sent task id=3d870ce7-928a-42c3-bfe3-9d313e512459 file=video_3.mp4
2026/12/02 20:58:03 [PRODUCER] sent task id=dd49c45-51b1-4fe5-be07-2b242471bb73 file=video_4.mp4
2026/12/02 20:58:03 [PRODUCER] sent task id=b1d71618-47b2-48de-ad49-861b50013550 file=video_5.mp4
2026/12/02 20:58:03 [PRODUCER] sent task id=80442ac5-99d4-496e-bb8b-c989da9300f4 file=video_6.mp4
```
 
Worker:
 
```
2026/12/02 20:58:03 [WORKER] start id=b1d71618-47b2-48de-ad49-861b50013550 file=video_5.mp4
2026/12/02 20:58:03 [WORKER] done id=b1d71618-47b2-48de-ad49-861b50013550
2026/12/02 20:58:03 [WORKER] start id=80442ac5-99d4-496e-bb8b-c989da9300f4 file=video_6.mp4
2026/12/02 20:58:03 [WORKER] done id=80442ac5-99d4-496e-bb8b-c989da9300f4
```
 
Відповідь сервера на `curl.exe -I http://localhost:8080/hls/playlist.m3u8`:
 
```
HTTP/1.1 200 OK
Accept-Ranges: bytes
Access-Control-Allow-Origin: *
Cache-Control: no-cache
Content-Length: 187
Content-Type: application/vnd.apple.mpegurl
```
 
Вміст `hls/playlist.m3u8`:
 
```
#EXTM3U
#EXT-X-VERSION:3
#EXT-X-TARGETDURATION:8
#EXT-X-MEDIA-SEQUENCE:0
#EXTINF:8.333333,
segment_000.ts
#EXTINF:8.333333,
segment_001.ts
#EXTINF:1.433333,
segment_002.ts
#EXT-X-ENDLIST
```
 
Приклад повідомлення завдання (JSON):
 
```json
{"id":"b1d71618-47b2-48de-ad49-861b50013550","filename":"video_5.mp4","resolution":"720p","created_at":"2026-12-02T20:58:03+02:00"}
```
 
# Висновки
 
Під час роботи розроблено конвеєр відеообробки, який поєднує асинхронну чергу завдань і роздачу потокового відео. Брокер RabbitMQ розгорнуто в Docker Compose, а Producer і Worker розділено на незалежні сервіси: виробник публікує стійкі (persistent) повідомлення в durable-чергу `video_tasks` і не чекає на результат обробки, тому вебзапит не блокується важкою операцією. Worker працює з ручним підтвердженням (`autoAck = false`), що дає гарантію доставки At-Least-Once: повідомлення видаляється з черги лише після `Ack`. Обмеження `Qos(3, 0, false)` і пул із трьох горутин забезпечують контрольоване горизонтальне масштабування споживача, а Graceful Shutdown через `os.Interrupt`/`SIGTERM`, `ch.Cancel` та `sync.WaitGroup` дозволяє завершити активні завдання без втрати даних. Для медіа вихідне відео розбито FFmpeg на плейлист `.m3u8` і сегменти `.ts`, а HTTP-сервер на Go віддає їх з обов'язковими заголовками: `application/vnd.apple.mpegurl` та `no-cache` для маніфесту, `video/MP2T` та `max-age=3600` для сегментів, `Access-Control-Allow-Origin: *` для сторонніх плеєрів. Роботу перевірено через вивід Producer і Worker, `curl -I` та відтворення відео. Рівень 3 (Dead Letter Exchange і сторінка на hls.js) у цій версії не доопрацьовано.
 
