# coderstuff-consumer

Delivers the messages the notification service decides on. Contract: `events/README.md` and
`events/delivery.v1.schema.json` in coderstuff-docs.

| Channel |                                                                                                               |
| ------- | ------------------------------------------------------------------------------------------------------------- |
| email   | SMTP (`SMTP_URL`)                                                                                             |
| sms     | HTTP gateway taking `POST {"to","message"}` with a bearer token; recorded as skipped while `SMS_URL` is empty |
| push    | recorded as skipped: no devices are registered before the mobile app                                          |

What became of each message is in `consumer.deliveries` in the company's database. No address or text is stored there.

## Run locally

Needs the stack in coderstuff-infra: `docker compose up -d --build`. Mail appears at http://mail.localhost:8088.

## Test

```sh
sh tests/services.sh   # throwaway PostgreSQL, RabbitMQ and Mailpit in Docker
npm test
```

## When something fails

A failed send is tried five times over about two hours (`HOLD_MS`), then recorded as `failed` and the message kept in
the queue `consumer.dead`. It holds addresses and text. A `failed` message is not sent again when moved back: delete
its row first.
