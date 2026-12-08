# Módulo 11 · Hands-on: Mensajería con Spring Boot (Apache Kafka + RabbitMQ)

Una API de pedidos que, por cada pedido, publica **dos mensajes distintos** para comparar los modelos:

| Mensaje | Broker | Modelo | Consumidores |
|---|---|---|---|
| `OrderCreated` (evento: *ya ocurrió*) | **Apache Kafka**, topic `orders.created` (3 particiones) | log duradero, publicación/suscripción | grupos `notifications` y `analytics` (cada uno recibe **todos** los eventos) |
| "enviar correo" (tarea: *haz esto*) | **RabbitMQ**, exchange `notifications` → cola `emails.send` | cola de trabajo | `EmailWorker` (si hay varios, cada tarea la toma **uno**) |

```
POST /api/orders ─► OrderService ─┬─► Kafka  orders.created ─┬─► grupo notifications
                                  │           (key = cliente) └─► grupo analytics
                                  └─► RabbitMQ notifications ─► emails.send ─► EmailWorker
                                                   fallos ─► orders.created-dlt / emails.dead
```

> **Aviso:** el proyecto se preparó sin poder compilarlo ni ejecutarlo contra los brokers. Ejecuta `mvn verify` antes de la clase y revisa las versiones de las imágenes Docker y de Spring Boot.

## Requisitos
JDK 25 · Maven 3.9+ · Docker con Compose v2.

## 1. Levantar la infraestructura
```bash
docker compose up -d
```
- Kafka (KRaft, sin ZooKeeper): `localhost:9092`
- Kafka UI: http://localhost:8085
- RabbitMQ: http://localhost:15672 (usuario/contraseña `guest`/`guest`)

*(Si lo prefieres, `spring-boot-docker-compose` levanta `compose.yaml` solo al ejecutar la app; para RabbitMQ también inyecta la conexión. Kafka no se autodetecta: por eso `spring.kafka.bootstrap-servers` está en `application.yml`.)*

## 2. Pruebas y ejecución
```bash
mvn verify
mvn spring-boot:run
```

## 3. Enviar pedidos
```bash
curl -X POST localhost:8080/api/orders -H 'Content-Type: application/json' \
  -d '{"customer":"ana","item":"café","quantity":2}'
```
En los logs verás `[notifications]` y `[analytics]` recibiendo el **mismo** evento (pub/sub) y `[email-worker]` procesando la tarea (cola).

## 4. Explorar Kafka (pub/sub sobre un log)
```bash
# Particiones y offsets del topic
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders.created
# Lag por grupo de consumidores
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group notifications
```
- **Misma clave → misma partición:** envía varios pedidos de `ana` y comprueba en los logs que caen en la misma partición.
- **Escalar un grupo:** en otra terminal `mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081`. Kafka reparte las particiones entre las dos instancias (*rebalance*).
- **Replay (el log no se borra al leer):** detén las apps y reinicia los offsets de un grupo:
  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --group analytics --topic orders.created --reset-offsets --to-earliest --execute
  ```
  Al arrancar de nuevo, `analytics` vuelve a leer todo el historial.
- **Grupo nuevo = historial completo:** cambia `groupId = "analytics"` por otro nombre y reinicia.

## 5. Errores: reintentos y Dead Letter
Envía un pedido "envenenado":
```bash
curl -X POST localhost:8080/api/orders -H 'Content-Type: application/json' -d '{"customer":"luis","item":"poison","quantity":1}'
```
- **Kafka:** `notifications` falla, se reintenta 2 veces (1 s) y el mensaje se publica en `orders.created-dlt` (sufijo por defecto de Spring Kafka 4) y lo lee `[DLT]`. Míralo en Kafka UI (Topics → `orders.created-dlt` → Messages; la pestaña *Headers* trae la excepción) o por consola:
  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic orders.created-dlt --from-beginning --property print.headers=true
  ```
- **RabbitMQ:** `EmailWorker` falla, 4 intentos (1 + 3 reintentos, 1 s) y el mensaje termina en la cola `emails.dead`, donde lo lee `[emails.dead]`. Como el listener lo consume (ack), la cola queda vacía en la consola de RabbitMQ; si quieres verlo ahí, comenta el `@RabbitListener` de `EmailDeadLetterListener`.

## 6. Limpieza
```bash
docker compose down -v
```

## Ideas para practicar
1. Añade un tercer grupo `audit` y comprueba que recibe todos los eventos sin tocar los demás.
2. Pasa `EmailWorker` a dos instancias y observa el reparto de tareas.
3. Escribe un test de integración con Testcontainers (módulo 9) contra Kafka y RabbitMQ reales.
4. Haz idempotente al consumidor: ignora un `orderId` ya procesado (la entrega es *al menos una vez*).
5. Mira las trazas de envío y consumo en el módulo 12 (`observation-enabled`).
