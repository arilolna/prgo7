# Media Processing Service (gRPC)

Практична робота № 7 — «Реалізація міжсервісної взаємодії за протоколом gRPC».

Внутрішній мікросервіс обробки медіафайлів на Go. Взаємодія відбувається
виключно за gRPC. Мережа, серіалізація Protobuf та інтерцептори працюють
по-справжньому, а сама обробка файлу **імітується** покроковою зміною стану за таймером.

## Реалізовано

| Рівень | Що зроблено |
|--------|-------------|
| 1 | Контракт `proto/media.proto`, кодогенерація, сервер на `:50051`, `SubmitJob` та `GetJobStatus`, сховище в пам'яті з `sync.RWMutex`, `codes.NotFound` |
| 2 | Server Streaming `TrackProgress` (25/50/75/100%), відстеження `stream.Context().Done()`, консольний клієнт |
| 3 | Unary-інтерцептор: автентифікація за `x-api-key` + логування й хронометраж; клієнт з metadata та обробкою `codes.Unauthenticated` |

Додатково: валідація запиту (`codes.InvalidArgument`), stream-інтерцептор
(щоб `TrackProgress` не був доступний без ключа), порівняння ключа за сталий час
(`subtle.ConstantTimeCompare`), коректне завершення сервера (`GracefulStop`).

## Структура

```
media-service/
├── proto/media.proto        # контракт (джерело істини)
├── proto/media.pb.go        # генерується
├── proto/media_grpc.pb.go   # генерується
├── cmd/server/main.go
├── cmd/client/main.go
├── docs/ANSWERS.md          # відповіді на контрольні питання
└── Makefile
```

## Встановлення інструментів

1. Go 1.22+ — <https://go.dev/dl/>
2. `protoc`:
   - macOS: `brew install protobuf`
   - Ubuntu/Debian: `sudo apt install -y protobuf-compiler`
   - Windows: `winget install protobuf` або реліз з <https://github.com/protocolbuffers/protobuf/releases>
3. Плагіни Go:
   ```bash
   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
   ```
   Переконайтесь, що `$(go env GOPATH)/bin` є в `PATH`.

## Запуск

```bash
# 1. Ініціалізація модуля (якщо ще не виконано)
go mod init media-service

# 2. Кодогенерація
make proto
# або вручну:
protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
       proto/media.proto

# 3. Залежності
go mod tidy

# 4. Термінал 1 — сервер
go run ./cmd/server

# 5. Термінал 2 — клієнт
go run ./cmd/client
```

Ключ автентифікації за замовчуванням — `secret-media-token`.
Змінити його можна так: `MEDIA_API_KEY=my-key go run ./cmd/server`,
а для клієнта — `go run ./cmd/client -key my-key`.

## Тестування через grpcurl

```bash
# Без ключа — очікується Unauthenticated
grpcurl -plaintext -import-path . -proto proto/media.proto \
  -d '{"client_id":"c1","filename":"a.mov","target_format":"MEDIA_FORMAT_MP4","quality_level":80}' \
  localhost:50051 media.MediaService/SubmitJob

# З ключем
grpcurl -plaintext -import-path . -proto proto/media.proto \
  -H "x-api-key: secret-media-token" \
  -d '{"client_id":"c1","filename":"a.mov","target_format":"MEDIA_FORMAT_MP4","quality_level":80}' \
  localhost:50051 media.MediaService/SubmitJob

# Статус (підставте job_id з попередньої відповіді)
grpcurl -plaintext -import-path . -proto proto/media.proto \
  -H "x-api-key: secret-media-token" \
  -d '{"job_id":"<JOB_ID>"}' \
  localhost:50051 media.MediaService/GetJobStatus

# Потік прогресу
grpcurl -plaintext -import-path . -proto proto/media.proto \
  -H "x-api-key: secret-media-token" \
  -d '{"job_id":"<JOB_ID>"}' \
  localhost:50051 media.MediaService/TrackProgress
```

У Postman: New → gRPC, імпортуйте `proto/media.proto`, адреса `localhost:50051`,
у вкладці Metadata додайте `x-api-key: secret-media-token`.

## Скриншоти

> Додайте сюди власні скриншоти після запуску:
>
> 1. Лог сервера (запуск, відхилений і прийнятий виклик, стрім).
> 2. Вивід клієнта (усі кроки без помилок, окрім навмисного негативного сценарію).
> 3. Запит у Postman або grpcurl.
>
> `![Сервер](docs/server.png)`
> `![Клієнт](docs/client.png)`
> `![grpcurl](docs/grpcurl.png)`

## Коди статусів

| Ситуація | Код |
|----------|-----|
| Немає або неправильний `x-api-key` | `Unauthenticated` |
| Невідомий `job_id` | `NotFound` |
| Некоректні поля запиту | `InvalidArgument` |
| Клієнт перервав потік | `Canceled` |
