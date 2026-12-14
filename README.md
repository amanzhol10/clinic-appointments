# Clinic Appointments: data-intensive application

## Запуск
1. Установи и открой Docker Desktop (WSL 2 backend). Выдели ему минимум 4 ГБ памяти.
2. Открой папку проекта в VS Code, открой терминал.
3. `docker compose up --build` и подожди, пока в логах появится `Uvicorn running`.
4. Открой http://localhost:8000/docs

## Демонстрация
| Что показать | Как |
|---|---|
| Запись на приём | POST /appointments с любым Idempotency-Key, повтор с тем же ключом вернёт ту же запись |
| Гонка за слот | `python race.py`: один ответ 200, остальные 409 (если слот 7 свободен) |
| События | `docker compose logs -f relay consumer`, затем GET /stats/1 |
| Репликация | GET /admin/replication |
| Партиции БД | GET /admin/partitions |
| Падение одного брокера | `docker compose stop kafka3`: всё работает |
| Потеря кворума | `docker compose stop kafka2 kafka3`: записи проходят, события копятся в outbox; после `docker compose start kafka2 kafka3` доставляются |
| Падение реплики | `docker compose stop replica`: чтение переключается на лидера |

Сброс всех данных: `docker compose down -v`

## Шпаргалка к защите
- **Модель данных:** реляционная (связи, ограничения) плюс JSONB для гибких атрибутов врача.
- **Хранение и поиск:** B-tree для ключей, GIN для JSONB, частичный индекс только по неотправленным строкам outbox.
- **Кодирование:** JSON в HTTP, Avro в Kafka. Версия схемы лежит в заголовке. В v2 добавлено поле `currency` с default, поэтому новый читатель понимает старые сообщения.
- **Репликация:** single-leader, асинхронная. Плюс: быстрая запись. Минус: реплика может отставать, и при падении лидера часть данных теряется. Failover ручной: `docker compose exec replica pg_ctl promote -D /var/lib/postgresql/data`, после чего приложение нужно переключить на новый лидер.
- **Партиционирование:** `appointments` делится по hash(doctor_id) на 4 части в одном сервере (это не шардинг). Kafka делит по ключу doctor_id, порядок гарантирован внутри партиции. Популярный врач может стать hot spot.
- **Транзакции:** Read Committed. `UPDATE ... WHERE status='free'` блокирует строку, второй запрос после ожидания перепроверяет условие и не проходит. Частичный unique index служит второй защитой.
- **Outbox:** нельзя атомарно записать и в БД, и в Kafka, поэтому событие сначала пишется в БД той же транзакцией.
- **Доставка:** at-least-once. Дубликаты отсекает таблица `processed_messages`.
- **Консенсус:** Kafka KRaft использует Raft. Для кворума нужно 2 из 3 узлов. RF=3, min.insync.replicas=2, acks=all.
- **CAP и согласованность:** запись на приём строго согласована на лидере; список слотов и статистика eventual consistent.
- **Что улучшить:** автоматический failover (Patroni), dead letter queue, шардинг, аутентификация.
